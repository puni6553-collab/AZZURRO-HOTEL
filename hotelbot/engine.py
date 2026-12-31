"""The hotel-running engine: reads events, decides, acts."""
from __future__ import annotations

import asyncio
import re
import time
from typing import Any

if __package__:
    from . import config, llm, rules
    from .api import AuthError, DayFinished, HotelAPI
    from .state import Booking, Message, Notice, Room, State, hotel_minutes, room_type_norm
else:                       # python engine.py
    import config, llm, rules
    from api import AuthError, DayFinished, HotelAPI
    from state import Booking, Message, Notice, Room, State, hotel_minutes, room_type_norm


def _as_list(payload: Any, *keys: str) -> list:
    if isinstance(payload, list):
        return payload
    if isinstance(payload, dict):
        for k in keys:
            if isinstance(payload.get(k), list):
                return payload[k]
    return []


class Engine:
    def __init__(self, api: HotelAPI, state: State | None = None):
        self.api = api
        self.state = state or State()
        self._stop = asyncio.Event()
        self._task: asyncio.Task | None = None
        self._llm_sem = asyncio.Semaphore(3)
        self._last_rooms_sync = 0.0
        self._last_bookings_sync = 0.0
        self._last_status_poll = 0.0
        self._tick_count = 0
        self._seen_events: set[int] = set()
        self._assign_backoff: dict[str, float] = {}
        self._clean_backoff: dict[str, float] = {}
        self._repair_backoff: dict[str, float] = {}
        self._clean_retry_after: int | None = None
        self._repair_retry_after: int | None = None
        self._notice_seq = 0

    # ------------------------------------------------------------------ #
    # lifecycle
    # ------------------------------------------------------------------ #
    def start(self) -> None:
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self.run(), name="hotel-engine")
            asyncio.create_task(self._warm_llm(), name="llm-warmup")

    async def _warm_llm(self) -> None:
        """Prime the AI client so the first guest message is not the slow one."""
        try:
            await llm._ask('Return ONLY the JSON {"ok": true}', timeout=15)
        except Exception:
            pass

    async def stop(self) -> None:
        self._stop.set()
        if self._task:
            try:
                await asyncio.wait_for(self._task, timeout=6)
            except Exception:
                self._task.cancel()

    async def run(self) -> None:
        st = self.state
        st.add_log("system", "engine starting - waiting for the hotel day")
        while not self._stop.is_set():
            try:
                status = await self.api.status()
            except AuthError as exc:
                st.last_error = str(exc)
                st.add_log("error", f"auth failed: {exc}")
                return
            except Exception as exc:
                st.last_error = str(exc)
                await asyncio.sleep(3)
                continue
            self._capture_time(status)
            if not status.get("finished", True):
                break
            if st.started:
                st.add_log("system", "hotel day finished")
                st.finished = True
                return
            if not getattr(self, "_waiting_logged", False):
                self._waiting_logged = True
                st.add_log("system", "no hotel day running yet - waiting")
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=5)
            except asyncio.TimeoutError:
                pass

        st.started = True
        self._waiting_logged = False
        # a fresh day must not inherit the previous day's clock / cursor
        st.now_min = config.DAY_START_MIN
        st.hotel_time = "06:00"
        st.events_after = 0
        self._capture_time(status)
        st.add_log("system", f"hotel day detected - taking over (hotel time "
                   f"{st.hotel_time})")
        # ground truth first, so the backlog of events is applied to real state
        try:
            await self._sync_rooms()
            await self._sync_bookings()
        except Exception as exc:
            st.add_log("warn", f"initial sync failed: {exc}")
        try:
            await self._drain_events()
        except Exception as exc:
            st.last_error = f"{type(exc).__name__}: {exc}"
            st.add_log("error", f"initial event fetch failed: {exc}")

        while not self._stop.is_set() and not st.finished:
            if st.paused:
                await asyncio.sleep(0.5)
                continue
            tick_started = time.monotonic()
            try:
                await self.tick()
            except DayFinished:
                st.finished = True
                st.add_log("system", "hotel day finished")
                break
            except Exception as exc:
                st.last_error = f"{type(exc).__name__}: {exc}"
                st.add_log("error", st.last_error)
                await asyncio.sleep(1.0)
                continue
            took = time.monotonic() - tick_started
            if took > 8.0:
                st.add_log("warn", f"tick blocked for {took:.1f}s at hotel time "
                           f"{self._fmt(st.now_min)}")
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=config.POLL_EVENTS_SEC)
            except asyncio.TimeoutError:
                pass

        st.add_log("system", "engine stopped")

    # ------------------------------------------------------------------ #
    # tick
    # ------------------------------------------------------------------ #
    async def tick(self) -> None:
        st = self.state
        self._tick_count += 1
        await self._drain_events()

        now = time.monotonic()
        if now - self._last_rooms_sync >= config.POLL_ROOMS_SEC:
            self._last_rooms_sync = now
            await self._sync_rooms()
        if now - self._last_bookings_sync >= config.POLL_BOOKINGS_SEC:
            self._last_bookings_sync = now
            await self._sync_bookings()
        if now - self._last_status_poll >= config.POLL_STATUS_SEC:
            self._last_status_poll = now
            status = await self.api.status()
            self._capture_time(status)
            if status.get("finished"):
                st.finished = True
                return

        self._replan()
        await self._push_assignments()
        self._check_arrivals()
        await self._push_assignments()
        await self._plan_cleaning()
        await self._plan_repairs()
        self._check_notices()
        self._check_message_deadlines()

    # ------------------------------------------------------------------ #
    # time / payload helpers
    # ------------------------------------------------------------------ #
    def _capture_time(self, payload: Any) -> None:
        if isinstance(payload, dict) and payload.get("hotel_time"):
            m = hotel_minutes(payload.get("hotel_time"))
            # the clock only moves forward: backlog events must not rewind it
            if m is not None and m >= self.state.now_min:
                self.state.now_min = m
                self.state.hotel_time = str(payload["hotel_time"])[:5]

    @staticmethod
    def _event_time(ev: dict) -> int | None:
        return hotel_minutes(ev.get("occurred_at"))

    @staticmethod
    def _fmt(m: int | None) -> str:
        if m is None:
            return "?"
        return f"{int(m) // 60:02d}:{int(m) % 60:02d}"

    # ------------------------------------------------------------------ #
    # events
    # ------------------------------------------------------------------ #
    async def _drain_events(self) -> None:
        st = self.state
        for _ in range(20):                       # max 20 pages per pass
            payload = await self.api.events(st.events_after)
            self._capture_time(payload)
            events = _as_list(payload, "events", "items", "data")
            if not events:
                return
            for ev in events:
                try:
                    eid = int(ev.get("event_id", -1))
                except (TypeError, ValueError):
                    eid = -1
                if eid != -1:
                    if eid in self._seen_events:
                        continue
                    self._seen_events.add(eid)
                    if len(self._seen_events) > 8000:
                        self._seen_events = set(list(self._seen_events)[-4000:])
                self._handle_event(ev)
                st.stats["events"] += 1

            nxt = payload.get("next")
            if nxt is None:
                nxt = payload.get("after", payload.get("next_after", payload.get("cursor")))
            try:
                nxt = int(nxt) if nxt is not None else int(events[-1].get("event_id", st.events_after))
            except (TypeError, ValueError):
                nxt = st.events_after
            if nxt <= st.events_after:
                nxt = st.events_after + 1
            st.events_after = nxt
            if len(events) < 50:
                return
            await asyncio.sleep(0.05)

    def _handle_event(self, ev: dict[str, Any]) -> None:
        st = self.state
        etype = str(ev.get("type", ""))
        data = ev.get("data") or {}
        if not isinstance(data, dict):
            data = {"value": data}
        occurred = self._event_time(ev)
        if occurred is not None and occurred >= st.now_min:
            st.now_min = occurred
            stamp = str(ev.get("occurred_at") or "")
            if "T" in stamp:
                stamp = stamp.split("T", 1)[1]
            st.hotel_time = stamp[:5] or st.hotel_time

        if etype in ("booking.created", "booking.changed"):
            self._merge_booking(data, created=(etype == "booking.created"))
        elif etype == "booking.cancelled":
            bid = str(data.get("booking_id") or data.get("id") or "")
            b = st.bookings.get(bid)
            if b and not b.cancelled:
                b.cancelled = True
                b.needs_room = False
                st.add_log("booking", f"{bid} cancelled ({b.guest})")
                self._release_room(bid)
                for r in st.rooms.values():
                    if r.reserved_for == bid:
                        r.reserved_for = None
                        r.reserved_arrival = None
        elif etype == "guest.arrived":
            self._on_arrival(str(data.get("booking_id") or ""), occurred)
        elif etype == "guest.checked_out":
            self._on_checkout(str(data.get("booking_id") or ""), data, occurred)
        elif etype == "message.received":
            self._on_message(data, occurred)
        elif etype == "cleaning.finished":
            room_id = str(data.get("room") or "")
            r = st.rooms.get(room_id)
            if r:
                r.clean = True
                r.cleaner_inside = False
                r.dirty_since = None
            st.pending_cleans.pop(room_id, None)
            st.stats["cleaned"] += 1
            st.add_log("cleaning", f"room {room_id} is clean")
        elif etype == "repair.finished":
            room_id = str(data.get("room") or "")
            if st.repair_room == room_id:
                st.repair_room = None
                st.repair_busy_until = None
            st.repair_completed.add(room_id)
            st.stats["repairs"] += 1
            st.add_log("repair", f"repair finished in room {room_id}")
        elif etype == "notice":
            self._on_notice(data, occurred)

    # ---- bookings ---------------------------------------------------- #
    def _merge_booking(self, data: dict[str, Any], created: bool = False) -> None:
        st = self.state
        if isinstance(data.get("booking"), dict):
            data = data["booking"]
        bid = str(data.get("booking_id") or data.get("id") or "")
        if not bid:
            return
        b = st.bookings.get(bid)
        if b is None:
            b = Booking(booking_id=bid)
            st.bookings[bid] = b
            if created:
                st.add_log("booking", f"new booking {bid} for {data.get('guest', '?')} "
                           f"arriving {data.get('arrival_time', '?')}")
        mapping = {
            "guest": "guest", "name": "guest", "room_type": "room_type", "type": "room_type",
            "children": "children", "kids": "children", "step_free": "step_free",
            "accessible": "step_free", "nights": "nights", "status": "status",
            "room": "room", "comment": "comment", "arrival_time": "arrival_time",
            "checkout_due": "checkout_due",
        }
        old_comment = b.comment
        for src, dst in mapping.items():
            if src in data and data[src] is not None:
                setattr(b, dst, data[src])
        b.room_type = room_type_norm(b.room_type)
        try:
            b.children = int(b.children or 0)
        except (TypeError, ValueError):
            b.children = 0
        b.step_free = bool(b.step_free)
        status = str(b.status or "").lower()
        if status in ("cancelled", "canceled", "expired"):
            if not b.cancelled:
                b.cancelled = True
                self._release_room(bid)
                st.add_log("booking", f"{bid} cancelled (status)")
        if status in ("checked_out", "checked-out", "checkedout", "completed",
                      "finished", "done", "no_show"):
            if not b.completed:
                b.completed = True
                b.last_room = b.assigned_room or b.room or b.last_room
                b.assigned_room = None
                b.desired_room = None
                b.posted_room = None
                st.add_log("booking", f"{bid} stay finished")
        if b.completed or b.cancelled:
            return
        if b.room and not b.assigned_room:
            b.assigned_room = str(b.room)
            if b.posted_room is None:
                b.posted_room = str(b.room)
            b.desired_room = str(b.room)
        if b.comment and b.comment != old_comment:
            cons = rules.constraints_for(b)
            if any(cons.get(k) for k in ("required_floor", "prefer_floor", "quiet", "needs_space", "step_free")):
                st.stats["comment_rules_followed"] += 1
                st.add_log("comment", f"{bid}: '{b.comment[:70]}' -> {self._cons_brief(cons)}")

    @staticmethod
    def _cons_brief(cons: dict[str, Any]) -> str:
        bits = []
        if cons.get("required_floor"):
            bits.append(f"floor {cons['required_floor']}")
        if cons.get("prefer_floor"):
            bits.append(f"prefer {cons['prefer_floor']}")
        if cons.get("quiet"):
            bits.append("quiet")
        if cons.get("needs_space"):
            bits.append("bigger room")
        if cons.get("step_free"):
            bits.append("step-free -> floor 1")
        return ", ".join(bits) or "none"

    def _release_room(self, booking_id: str) -> None:
        for r in self.state.rooms.values():
            if r.reserved_for == booking_id:
                r.reserved_for = None
                r.reserved_arrival = None
        b = self.state.bookings.get(booking_id)
        if b:
            b.desired_room = None

    # ---- arrivals / departures --------------------------------------- #
    def _on_arrival(self, booking_id: str, occurred: int | None) -> None:
        st = self.state
        b = st.bookings.get(booking_id)
        if b is None:
            b = Booking(booking_id=booking_id)
            st.bookings[booking_id] = b
        b.arrived = True
        b.arrived_at = occurred if occurred is not None else st.now_min
        b.waiting_deadline = (b.arrived_at + config.GRACE_ARRIVAL_MIN) if b.arrived_at is not None else None
        room = b.assigned_room or b.room
        st.add_log("arrival", f"{booking_id} ({b.guest}) arrived"
                   + (f" -> room {room}" if room else " with NO room - must seat by "
                      f"{self._fmt(b.waiting_deadline)}"))

    def _on_checkout(self, booking_id: str, data: dict, occurred: int | None) -> None:
        st = self.state
        room_id = str(data.get("room") or "")
        b = st.bookings.get(booking_id)
        if b:
            b.arrived = False
            b.needs_room = False
            b.completed = True
            b.last_room = b.assigned_room or b.room or b.last_room or room_id or None
            b.assigned_room = None
            b.desired_room = None
            b.posted_room = None
            b.room = None
        if room_id:
            r = st.rooms.get(room_id)
            if r:
                r.occupied_by = None
                r.clean = False
                r.dirty_since = occurred if occurred is not None else st.now_min
                r.reserved_for = None
                r.reserved_arrival = None
                st.add_log("checkout", f"{booking_id} left room {room_id} - now dirty, "
                           f"clean by {self._fmt((r.dirty_since or st.now_min) + config.CLEAN_DEADLINE_MIN)}")
            else:
                st.add_log("checkout", f"{booking_id} left room {room_id} (not tracked)")

    @staticmethod
    def _room_of(b: Booking | None) -> str | None:
        """Best known room for a booking, even after they checked out."""
        if b is None:
            return None
        return b.assigned_room or b.room or b.last_room

    # ---- messages ----------------------------------------------------- #
    def _on_message(self, data: dict, occurred: int | None) -> None:
        st = self.state
        mid = str(data.get("message_id") or "")
        if not mid or mid in st.messages:
            return
        text = str(data.get("text") or "")
        bid = str(data.get("booking_id") or "")
        cls = rules.classify_text(text)
        recv = occurred if occurred is not None else st.now_min
        deadline_min = config.SAFETY_DEADLINE_MIN if cls["safety"] else config.MESSAGE_DEADLINE_MIN
        booking = st.bookings.get(bid)
        msg = Message(
            message_id=mid, booking_id=bid, text=text, received_at=recv,
            deadline=recv + deadline_min, safety=cls["safety"], refund=cls["refund"],
            topics=cls["topics"], escalate=cls["escalate"],
            room=self._room_of(booking),
        )
        st.messages[mid] = msg
        st.add_log("message", f"{mid} from {booking.guest if booking else bid}: {text[:90]}"
                   + (" [SAFETY]" if msg.safety else "") + (" [REFUND]" if msg.refund else "")
                   + f" (reply by {self._fmt(msg.deadline)})")
        self._spawn_message(msg)

    def _spawn_message(self, msg: Message) -> None:
        if msg.handled:
            return
        msg.handled = True
        asyncio.create_task(self._handle_message(msg), name=f"msg-{msg.message_id}")

    async def _handle_message(self, msg: Message) -> None:
        st = self.state
        booking = st.bookings.get(msg.booking_id)
        cls = rules.classify_text(msg.text)

        ai: dict[str, Any] | None = None
        async with self._llm_sem:
            ai = await llm.analyze_message(
                msg.text,
                booking.guest if booking else "",
                msg.room or self._room_of(booking),
                timeout=4.5 if cls["safety"] else 12.0,
            )

        if cls["matched"]:
            topics = list(cls["topics"])
        else:
            ai_topics = [t for t in ((ai or {}).get("topics") or [])
                         if t in config.ALLOWED_TOPICS]
            topics = ai_topics or ["question"]
        safety = cls["safety"] or bool((ai or {}).get("safety"))
        refund = cls["refund"] or bool((ai or {}).get("refund"))
        # escalate is true ONLY for refund requests or safety issues
        escalate = safety or refund
        needs_repair = cls["needs_repair"] or bool((ai or {}).get("needs_repair"))

        msg.topics = topics
        msg.safety = safety
        msg.refund = refund
        msg.escalate = escalate
        if safety and msg.deadline and msg.deadline - (msg.received_at or 0) > config.SAFETY_DEADLINE_MIN:
            msg.deadline = (msg.received_at or st.now_min) + config.SAFETY_DEADLINE_MIN

        if needs_repair:
            room_id = msg.room or self._room_of(booking)
            if room_id:
                self._queue_repair(room_id, reason=f"message {msg.message_id}")

        text = (ai or {}).get("reply") or rules.template_reply(msg.text, booking, cls)
        msg.reply_text = text

        try:
            await self.api.reply(msg.message_id, text, topics, escalate)
        except Exception as exc:
            if "already has a reply" in str(exc):
                self._mark_replied(msg, note="already answered elsewhere",
                                   count=False)
                return
            st.add_log("error", f"reply {msg.message_id} failed: {exc}")
            st.last_error = str(exc)
            await asyncio.sleep(1.5)
            try:
                await self.api.reply(msg.message_id, text, topics, escalate)
            except Exception as exc2:
                if "already has a reply" in str(exc2):
                    self._mark_replied(msg, note="already answered elsewhere",
                                       count=False)
                    return
                msg.attempts += 1
                st.add_log("error", f"reply {msg.message_id} failed again "
                           f"({msg.attempts}/3): {exc2}")
                if msg.attempts < 3:
                    msg.handled = False          # let the deadline check respawn it
                else:
                    st.add_log("warn", f"giving up on reply {msg.message_id} "
                               f"after 3 attempts")
                return

        self._mark_replied(msg)

    def _mark_replied(self, msg: Message, *, note: str = "", count: bool = True) -> None:
        st = self.state
        msg.replied = True
        msg.replied_at = st.now_min
        msg.handled = True
        if not count:
            st.add_log("info", f"{msg.message_id} {note or 'already replied'}")
            return
        st.stats["replies"] += 1
        if msg.safety:
            st.stats["safety_replies"] += 1
        if msg.deadline is not None and st.now_min > msg.deadline:
            st.stats["late_replies"] += 1
            st.add_log("late", f"reply to {msg.message_id} late "
                       f"({self._fmt(st.now_min)} > {self._fmt(msg.deadline)})")
        else:
            st.add_log("reply", f"replied to {msg.message_id} topics={msg.topics} "
                       f"escalate={msg.escalate}")

    def _check_message_deadlines(self) -> None:
        st = self.state
        for m in st.messages.values():
            if m.replied or m.deadline is None or m.handled:
                continue
            left = m.deadline - st.now_min
            if left <= 15:
                st.add_log("warn", f"message {m.message_id} due in {max(left, 0)} hotel min - sending now")
                self._spawn_message(m)

    # ---- notices ------------------------------------------------------- #
    def _on_notice(self, data: dict, occurred: int | None) -> None:
        st = self.state
        text = str(data.get("text") or data.get("notice") or data.get("message")
                   or data.get("value") or "")
        if not text and len(data) == 1:
            text = str(next(iter(data.values())))
        if not text:
            text = str(data)
        self._notice_seq += 1
        recv = occurred if occurred is not None else st.now_min
        n = Notice(notice_id=f"notice-{self._notice_seq}", text=text, received_at=recv)
        n.deadline = self._parse_deadline(text, recv)
        dl = data.get("deadline") or data.get("by")
        if n.deadline is None and dl is not None:
            n.deadline = hotel_minutes(str(dl))
        st.notices.append(n)
        st.stats["notices"] += 1
        st.add_log("NOTICE", f"{text[:400]} | deadline {self._fmt(n.deadline)}")
        asyncio.create_task(self._handle_notice(n), name=n.notice_id)

    @staticmethod
    def _parse_deadline(text: str, now: int | None) -> int | None:
        if now is None:
            return None
        m = re.search(r"\b(?:by|before|until|deadline(?:\s+is)?|respond\s+by)\s+(\d{1,2}):(\d{2})\b", text, re.I)
        if m:
            return int(m.group(1)) * 60 + int(m.group(2))
        m = re.search(r"\b(?:by|before)\s+(\d{1,2})\s*(am|pm)\b", text, re.I)
        if m:
            h = int(m.group(1)) % 12
            if m.group(2).lower() == "pm":
                h += 12
            return h * 60
        m = re.search(r"\bwithin\s+(\d+)\s*(minute|minutes|min)\b", text, re.I)
        if m:
            return min(config.DAY_END_MIN, now + int(m.group(1)))
        m = re.search(r"\bwithin\s+(\d+)\s*(hour|hours|hr)\b", text, re.I)
        if m:
            return min(config.DAY_END_MIN, now + int(m.group(1)) * 60)
        return None

    async def _handle_notice(self, n: Notice) -> None:
        st = self.state
        if n.executing:
            return
        n.executing = True
        try:
            # ---- phase 1: instant rule-based pass (no waiting on the AI) ----
            fb_plan = self._fallback_notice_plan(n.text)
            n.raw_plan = {"ai": None, "rules": fb_plan}
            n.tasks = self._dedupe_tasks(list(fb_plan.get("tasks") or []))
            self._merge_priorities(n, fb_plan)
            self._expand_notice_tasks(n)
            n.planned = True
            st.add_log("notice", f"{len(n.tasks)} task(s) from rules, "
                       f"deadline {self._fmt(n.deadline)}")
            await self._execute_notice(n)

            # ---- phase 2: AI interpretation, merged on top ----
            bookings_brief = "\n".join(
                f"{b.booking_id} | {b.guest} | room {b.assigned_room or b.room or '-'} | "
                f"{'IN HOUSE' if b.arrived else 'arrives ' + str(b.arrival_time)} | "
                f"{b.room_type} | children {b.children} | step_free {b.step_free} | {b.comment[:60]}"
                for b in list(st.bookings.values())[:40]
            ) or "(none)"
            rooms_brief = ", ".join(
                f"{r.room}({'dirty' if not r.clean else 'clean'}"
                f"{',occupied' if r.occupied else ''})"
                for r in sorted(st.rooms.values(), key=lambda x: x.room)
            ) or "(unknown)"

            ai_plan: dict[str, Any] | None = None
            async with self._llm_sem:
                ai_plan = await llm.interpret_notice(
                    n.text, st.hotel_time, bookings_brief, rooms_brief)
            if ai_plan:
                n.raw_plan["ai"] = ai_plan
                before = len(n.tasks)
                n.tasks = self._dedupe_tasks(
                    n.tasks + list(ai_plan.get("tasks") or []))
                self._merge_priorities(n, ai_plan)
                if n.deadline is None:
                    n.deadline = hotel_minutes(str(ai_plan.get("deadline") or ""))
                self._expand_notice_tasks(n)
                st.add_log("notice", f"AI added {len(n.tasks) - before} task(s) "
                           f"({len(n.tasks)} total) - {str(ai_plan.get('summary', ''))[:120]}")
                await self._execute_notice(n)
        except Exception as exc:
            st.add_log("error", f"notice handling failed: {exc}")
            n.error = str(exc)
            n.planned = True
        finally:
            n.executing = False

    @staticmethod
    def _merge_priorities(n: Notice, plan: dict[str, Any]) -> None:
        for r in (plan.get("priority_rooms") or []):
            if str(r) not in n.priority_rooms:
                n.priority_rooms.append(str(r))
        for f in (plan.get("priority_floors") or []):
            try:
                fi = int(f)
            except (TypeError, ValueError):
                continue
            if fi not in n.priority_floors:
                n.priority_floors.append(fi)
        if n.deadline is None:
            n.deadline = hotel_minutes(str(plan.get("deadline") or ""))

    @staticmethod
    def _dedupe_tasks(tasks: list[dict[str, Any]]) -> list[dict[str, Any]]:
        seen: set[tuple] = set()
        out: list[dict[str, Any]] = []
        for t in tasks:
            if not isinstance(t, dict):
                continue
            key = (str(t.get("type", "")).lower(), str(t.get("room", "")),
                   str(t.get("booking_id", "")), str(t.get("guest", "")).lower())
            if key in seen:
                continue
            seen.add(key)
            out.append(t)
        return out

    def _fallback_notice_plan(self, text: str) -> dict[str, Any]:
        """Rule-based parse used when the AI service is unavailable."""
        tasks: list[dict[str, Any]] = []
        rooms = [r for r in dict.fromkeys(re.findall(r"\b([1-4]\d{2})\b", text)) if r in self.state.rooms]
        low = text.lower()
        for room in rooms:
            if re.search(rf"(?:clean|housekeep|dirty|maid|inspect)[^.]{{0,50}}{room}"
                         rf"|{room}[^.]{{0,50}}(?:clean|housekeep|dirty|maid|inspect)", low):
                tasks.append({"type": "clean", "room": room, "reason": "notice"})
            if re.search(rf"(?:repair|fix|maintenance|broken|leak|not\s+working)[^.]{{0,50}}{room}"
                         rf"|{room}[^.]{{0,50}}(?:repair|fix|maintenance|broken|leak)", low):
                tasks.append({"type": "repair", "room": room, "reason": "notice"})
            if re.search(rf"(?:move|relocate|transfer|swap|upgrade)[^.]{{0,70}}{room}", low):
                m = re.search(r"(?:guest|for|to)\s+([A-Z][\w']+(?:\s+[A-Z][\w']+)?)", text)
                tasks.append({"type": "move", "guest": m.group(1) if m else None,
                              "room": room, "reason": "notice"})
        if re.search(r"\b(reply|respond|message|contact|answer|write\s+to)\b", low):
            m = re.search(r"(?:reply|respond|message|contact|answer|write\s+to)\s+(?:to\s+)?"
                          r"([A-Z][\w']+(?:\s+[A-Z][\w']+)?)", text)
            tasks.append({"type": "reply", "guest": m.group(1) if m else None,
                          "text": "", "topics": ["question"], "escalate": False,
                          "reason": "notice"})
        floors: list[int] = []
        for f in re.findall(r"\b(?:floor|storey|story)\s*([1-4])\b", low):
            floors.append(int(f))
        for f in re.findall(r"\b([1-4])(?:st|nd|rd|th)\s+floor\b", low):
            floors.append(int(f))
        return {"deadline": None, "tasks": tasks,
                "priority_rooms": rooms, "priority_floors": list(dict.fromkeys(floors)),
                "summary": "rule-based parse (AI unavailable)"}

    def _expand_notice_tasks(self, n: Notice) -> None:
        """Turn 'every room on floor 2 must be clean by 14:00' into real clean tasks."""
        st = self.state
        low = n.text.lower()
        floors: set[int] = set()
        for m in re.finditer(r"(?:all|every)\s+rooms?\s+on\s+(?:the\s+)?floor\s+([1-4])", low):
            floors.add(int(m.group(1)))
        for m in re.finditer(
                r"floor\s+([1-4])[^.]{0,80}\b(?:must\s+be|should\s+be|has\s+to\s+be|"
                r"needs?\s+to\s+be|to\s+be|be)\s+(?:clean|spotless|ready|tidied|fresh)", low):
            floors.add(int(m.group(1)))
        if not floors:
            return
        have = {(str(t.get("type")).lower(), str(t.get("room"))) for t in n.tasks}
        for floor in sorted(floors):
            if floor not in n.priority_floors:
                n.priority_floors.append(floor)
            for r in st.rooms.values():
                if r.floor != floor:
                    continue
                if ("clean", r.room) in have:
                    continue
                n.tasks.append({"type": "clean", "room": r.room,
                                "reason": f"notice: floor {floor} must be clean"})
                have.add(("clean", r.room))
        st.add_log("notice", f"{n.notice_id}: expanded to {len(n.tasks)} task(s) "
                   f"(floors {sorted(floors)})")

    def _stamp_notice_flags(self, n: Notice) -> None:
        """Mark clean tasks that also require the room to be EMPTY.

        Without this a room that still holds a guest counted as "done" and the
        notice closed long before the inspection actually passed.
        """
        st = self.state
        low = n.text.lower()
        must_be_empty = bool(re.search(
            r"\bempty\b|\bvacate\b|\bvacant\b|no guests|must be free|"
            r"guests?[^.]{0,60}\b(?:need(?:s)?\s+to\s+be|must\s+be|to\s+be)\s+moved|"
            r"move\s+(?:out|the\s+guests)|guests?[^.]{0,40}\bmoved\b", low))
        if not must_be_empty:
            return
        for t in n.tasks:
            if str(t.get("type") or "").lower() in ("clean", "housekeeping"):
                t["must_be_empty"] = True
        # a move task that names the room the guest is standing in means
        # "get out of this room", not "put them back in it"
        for t in n.tasks:
            if str(t.get("type") or "").lower() not in (
                    "assign", "move", "relocate", "upgrade"):
                continue
            b = self._find_booking(t)
            room = str(t.get("room") or "")
            if b is not None and room and (b.assigned_room or b.room) == room:
                t["vacate"] = True
        # make sure somebody actually vacates those rooms, even with no AI plan
        have_move = {
            (str(t.get("booking_id") or ""), str(t.get("guest") or "").lower())
            for t in n.tasks
            if str(t.get("type") or "").lower() in
            ("assign", "move", "relocate", "upgrade")
        }
        added = 0
        for t in list(n.tasks):
            if str(t.get("type") or "").lower() not in ("clean", "housekeeping"):
                continue
            if not t.get("must_be_empty"):
                continue
            r = st.rooms.get(str(t.get("room") or ""))
            if r is None or not r.occupied:
                continue
            occupant = None
            for b in st.bookings.values():
                if b.cancelled or b.completed or not b.arrived:
                    continue
                if self._matches(r.occupied_by, b):
                    occupant = b
                    break
            if occupant is None:
                continue
            key = (occupant.booking_id, (occupant.guest or "").lower())
            if key in have_move:
                continue
            have_move.add(key)
            n.tasks.append({"type": "move", "booking_id": occupant.booking_id,
                            "guest": occupant.guest, "room": r.room,
                            "vacate": True, "reason": "notice: room must be empty"})
            added += 1
        if added:
            st.add_log("notice", f"{n.notice_id}: added {added} move task(s) "
                       f"(rooms must be empty)")

    async def _execute_notice(self, n: Notice) -> None:
        st = self.state
        n.last_attempt = st.now_min
        self._stamp_notice_flags(n)
        for task in n.tasks:
            if self._notice_task_done(task):
                continue
            ttype = str(task.get("type") or "").lower()
            if ttype in ("assign", "move", "relocate", "upgrade"):
                tries = int(task.get("_tries") or 0)
                if tries >= 5:
                    if not task.get("_gave_up"):
                        task["_gave_up"] = True
                        st.add_log("warn", f"notice: gave up moving "
                                   f"{task.get('guest') or task.get('booking_id')} "
                                   f"after {tries} attempts")
                    continue
                task["_tries"] = tries + 1
            try:
                await self._run_notice_task(n, task)
            except Exception as exc:
                st.add_log("error", f"notice task failed: {exc}")
                n.error = str(exc)

    async def _run_notice_task(self, n: Notice, task: dict[str, Any]) -> None:
        st = self.state
        ttype = str(task.get("type") or "").lower()
        room_id = str(task.get("room") or "").strip()

        if ttype in ("clean", "housekeeping"):
            r = st.rooms.get(room_id)
            if r and not r.occupied and not r.clean and not r.cleaner_inside:
                if room_id not in st.pending_cleans:
                    busy = len(st.pending_cleans) + sum(
                        1 for x in st.rooms.values() if x.cleaner_inside)
                    if busy >= config.NUM_CLEANERS:
                        return          # the normal cleaning pass will pick it up
                    await self.api.clean(room_id)
                    st.pending_cleans[room_id] = st.now_min
                    st.add_log("notice", f"cleaner sent to room {room_id} (notice)")
            return

        if ttype in ("repair", "maintenance", "fix"):
            if room_id:
                self._queue_repair(room_id, reason="notice")
                await self._plan_repairs()
            return

        if ttype in ("assign", "move", "relocate", "upgrade"):
            b = self._find_booking(task)
            if b is None:
                st.add_log("notice", f"no booking matched for '{ttype}' task")
                return
            target = self._choose_notice_room(room_id, b,
                                              self._banned_floors_now())
            if not target:
                st.add_log("notice", f"no suitable room found for {b.booking_id}")
                return
            if task.get("vacate") and target == room_id:
                return          # room to leave is already free - nothing to do
            task["_executed"] = target
            old = b.assigned_room or b.room
            if b.arrived and old and old != target:
                st.add_log("notice", f"moving {b.guest} from {old} to {target} (notice reason)")
            await self.api.assign(b.booking_id, target)
            b.assigned_room = target
            b.desired_room = target
            b.posted_room = target
            b.room = target
            # keep the planner from bouncing the guest straight back
            b.pinned_room = target
            b.pinned_until = st.now_min + 120
            if not b.arrived:
                r = st.rooms.get(target)
                if r:
                    r.reserved_for = b.booking_id
                    r.reserved_arrival = self._arrival_min(b)
            st.stats["assigned"] += 1
            st.add_log("notice", f"{ttype}: {b.booking_id} ({b.guest}) -> room {target}")
            return

        if ttype == "reply":
            b = self._find_booking(task)
            text = str(task.get("text") or "")
            if b is None:
                st.add_log("notice", "reply task: no matching booking")
                return
            msg = st.message_for_booking(b.booking_id)
            if msg is None:
                st.add_log("notice", f"reply task: no open message from {b.guest}")
                task["_executed"] = "no-message"
                return
            if msg.replied:
                task["_executed"] = msg.message_id
                return
            topics = [t for t in (task.get("topics") or ["question"]) if t in config.ALLOWED_TOPICS]
            if not topics:
                topics = ["question"]
            escalate = bool(task.get("escalate")) or msg.refund or msg.safety
            body = text or rules.template_reply(msg.text, b, {"topics": topics,
                                                             "safety": msg.safety,
                                                             "refund": msg.refund})
            await self.api.reply(msg.message_id, body, topics, escalate)
            msg.replied = True
            msg.replied_at = st.now_min
            msg.topics = topics
            msg.escalate = escalate
            msg.reply_text = body
            st.stats["replies"] += 1
            task["_executed"] = msg.message_id
            st.add_log("notice", f"replied to message {msg.message_id} (notice)")
            return

    def _find_booking(self, task: dict[str, Any]) -> Booking | None:
        st = self.state
        bid = task.get("booking_id")
        if bid and str(bid) in st.bookings:
            return st.bookings[str(bid)]
        guest = str(task.get("guest") or "").strip().lower()
        if guest:
            exact: Booking | None = None
            loose: Booking | None = None
            for b in st.bookings.values():
                if b.cancelled or b.completed:
                    continue
                g = (b.guest or "").strip().lower()
                if not g:
                    continue
                if g == guest:
                    exact = b
                    break
                if loose is None and (guest in g or g in guest):
                    loose = b
            if exact is not None:
                return exact
            if loose is not None:
                return loose
        room_id = str(task.get("room_from") or task.get("room") or "").strip()
        if room_id:
            for b in st.bookings.values():
                if not b.cancelled and not b.completed and (
                        b.assigned_room == room_id or b.room == room_id):
                    return b
        return None

    @staticmethod
    def _banned_floors(text: str) -> set[int]:
        """Floors a notice forbids guests from staying on.

        'The fire door on floor 3 is stuck ... nobody can stay above that floor'
        -> floor 4 is banned.
        """
        low = text.lower()
        banned: set[int] = set()
        m = re.search(r"floor\s*([1-4])", low)
        if m and re.search(
                r"above\s+(?:that|this|the)\s+floor|"
                r"nobody\s+can\s+stay\s+above|no\s+(?:one|guests?)\s+[^.]{0,30}above|"
                r"stay\s+above\s+(?:that|this|the)\s+floor", low):
            f = int(m.group(1))
            banned |= set(range(f + 1, 5))
        for mm in re.finditer(r"floors?\s*([1-4])\s*(?:and|&)\s*above", low):
            banned |= set(range(int(mm.group(1)), 5))
        for mm in re.finditer(
                r"(?:nobody|no\s+guests?|do\s+not|don't|cannot|can't)\s+[^.]{0,40}"
                r"floors?\s*([1-4])\b", low):
            banned.add(int(mm.group(1)))
        return banned

    def _banned_floors_now(self) -> set[int]:
        """Union of every floor ban a notice has declared today."""
        out: set[int] = set()
        for n in self.state.notices:
            out |= self._banned_floors(n.text)
        return out

    def _choose_notice_room(self, wanted: str, b: Booking,
                            banned: set[int] | None = None) -> str | None:
        st = self.state
        cons = rules.constraints_for(b)
        banned = banned or set()
        current = b.assigned_room or b.room
        if wanted and wanted in st.rooms:
            r = st.rooms[wanted]
            # a dirty room is rejected by the hotel with 409, so never pick one
            if (not r.occupied and r.clean and r.floor not in banned
                    and rules.room_suitable(r, b, cons)):
                return wanted
        if current and current in st.rooms:
            r = st.rooms[current]
            if (not r.occupied and rules.room_suitable(r, b, cons)
                    and r.clean and r.floor not in banned
                    and (not wanted or wanted == current)):
                return current
        cands = [r for r in st.rooms.values()
                 if not r.occupied and r.clean and r.floor not in banned
                 and rules.room_suitable(r, b, cons)]
        cands.sort(key=lambda r: rules.room_score(r, b, cons))
        if cands:
            return cands[0].room
        cands = [r for r in st.rooms.values()
                 if not r.occupied and r.floor not in banned
                 and rules.room_suitable(r, b, cons)]
        cands.sort(key=lambda r: rules.room_score(r, b, cons))
        return cands[0].room if cands else None

    def _check_notices(self) -> None:
        st = self.state
        for n in st.notices:
            if not n.planned or n.executing or n.done:
                continue
            if not n.tasks:
                n.done = True
                st.stats["notices_done"] += 1
                ai = (n.raw_plan or {}).get("ai") or {}
                st.add_log("notice", f"{n.notice_id} recorded: "
                           f"{str(ai.get('summary') or n.text)[:140]}")
                continue
            pending = [t for t in n.tasks if not self._notice_task_done(t)]
            if not pending:
                n.done = True
                st.stats["notices_done"] += 1
                st.add_log("notice", f"{n.notice_id} completed before deadline "
                           f"{self._fmt(n.deadline)}")
                continue
            if n.gave_up:
                if not n.done and n.deadline is not None and st.now_min > n.deadline:
                    n.done = True
                    st.add_log("warn", f"{n.notice_id} closed with {len(pending)} task(s) "
                               f"open (deadline {self._fmt(n.deadline)} passed)")
                continue
            overdue = n.deadline is not None and st.now_min >= n.deadline
            soon = n.deadline is not None and st.now_min >= n.deadline - 10
            last = n.last_attempt
            if overdue:
                n.gave_up = True
                st.add_log("warn", f"{n.notice_id}: {len(pending)} task(s) still open at "
                           f"deadline {self._fmt(n.deadline)} - last attempt")
                asyncio.create_task(self._handle_notice_retry(n))
            elif soon and (last is None or st.now_min - last >= 5):
                st.add_log("warn", f"{n.notice_id}: {len(pending)} task(s) open, deadline "
                           f"{self._fmt(n.deadline)} in "
                           f"{n.deadline - st.now_min} min - retrying")
                asyncio.create_task(self._handle_notice_retry(n))

    async def _handle_notice_retry(self, n: Notice) -> None:
        if n.executing:
            return
        n.executing = True
        try:
            await self._execute_notice(n)
        finally:
            n.executing = False

    def _notice_task_done(self, task: dict[str, Any]) -> bool:
        st = self.state
        ttype = str(task.get("type") or "").lower()
        room_id = str(task.get("room") or "").strip()
        if ttype in ("clean", "housekeeping"):
            r = st.rooms.get(room_id)
            if r is None:
                return True
            if task.get("must_be_empty"):
                return r.clean and not r.occupied
            return r.clean or r.occupied
        if ttype in ("repair", "maintenance", "fix"):
            return room_id in st.repair_completed
        if ttype in ("assign", "move", "relocate", "upgrade"):
            executed = task.get("_executed")
            b = self._find_booking(task)
            if b is None:
                return True
            current = b.assigned_room or b.room
            if executed:
                return current == executed
            if task.get("vacate"):
                # done once they are no longer standing in that room
                return bool(current) and current != room_id
            if not room_id:
                return bool(current)
            return current == room_id
        if ttype == "reply":
            if task.get("_executed"):
                return True
            b = self._find_booking(task)
            if b is None:
                return True
            msgs = [m for m in st.messages.values() if m.booking_id == b.booking_id]
            if not msgs:
                return False
            return all(m.replied for m in msgs)
        return True

    # ---- planning: rooms ---------------------------------------------- #
    @staticmethod
    def _arrival_min(b: Booking) -> int:
        m = hotel_minutes(b.arrival_time)
        return m if m is not None else 10 ** 6

    @staticmethod
    def _match_score(occupied_by: str | None, b: Booking) -> int:
        """0 = no match, 1 = exact guest-name match, 2 = booking-id match.

        No substring matching: two guests sharing a first name (or a name
        contained in another) used to bind a booking to the wrong room and
        made the planner move guests back and forth.
        """
        if not occupied_by:
            return 0
        o = str(occupied_by).strip().lower()
        bid = (b.booking_id or "").strip().lower()
        if bid and (o == bid or bid in o):
            return 2
        g = (b.guest or "").strip().lower()
        if g and o == g:
            return 1
        return 0

    @classmethod
    def _matches(cls, occupied_by: str | None, b: Booking) -> bool:
        return cls._match_score(occupied_by, b) > 0

    def _room_final_for(self, b: Booking) -> str | None:
        """Where this (already arrived) guest actually is, if we know."""
        st = self.state
        by_name: str | None = None
        for r in st.rooms.values():
            if not r.occupied:
                continue
            score = self._match_score(r.occupied_by, b)
            if score == 2:
                return r.room           # an id match beats any name match
            if score == 1 and by_name is None:
                by_name = r.room
        if by_name:
            return by_name
        if b.posted_room:
            return b.posted_room
        if b.room and b.room in st.rooms:
            return b.room
        return None

    def _replan(self) -> None:
        """Decide the target room for every booking that still needs one."""
        st = self.state
        banned = self._banned_floors_now()
        needing: list[tuple[int, int, Booking]] = []
        taken: set[str] = {r.room for r in st.rooms.values() if r.occupied}

        for b in st.bookings.values():
            if b.cancelled or b.completed:
                continue
            if not b.arrived:
                needing.append((1, self._arrival_min(b), b))
                continue
            final = self._room_final_for(b)
            if (b.pinned_room and st.now_min < b.pinned_until
                    and b.pinned_room in st.rooms):
                pr = st.rooms[b.pinned_room]
                if not pr.occupied or self._matches(pr.occupied_by, b):
                    final = b.pinned_room
            if final:
                fr = st.rooms.get(final)
                if fr is not None and fr.floor in banned:
                    final = None            # notice forbids that floor
            if final:
                taken.add(final)
                cons = rules.constraints_for(b)
                pending = b.desired_room
                keep_pending = False
                if pending and pending != final:
                    pr = st.rooms.get(pending)
                    if (pr is not None and not pr.occupied and pr.floor not in banned
                            and rules.room_suitable(pr, b, cons)):
                        keep_pending = True
                        taken.add(pending)
                if not keep_pending:
                    b.desired_room = final
                    b.assigned_room = final
                    if b.posted_room is None:
                        b.posted_room = final       # system already has this room
                continue
            needing.append((0, b.arrived_at or st.now_min, b))

        needing.sort(key=lambda x: (x[0], x[1], x[2].booking_id))
        for r in st.rooms.values():
            r.reserved_for = None
            r.reserved_arrival = None

        for _, _, b in needing:
            cons = rules.constraints_for(b)
            arrival = self._arrival_min(b)
            soon = (not b.arrived) and arrival - st.now_min <= 45
            pick: Room | None = None

            current_id = b.assigned_room or b.posted_room
            if current_id and current_id not in taken:
                cur = st.rooms.get(current_id)
                if cur and cur.floor not in banned and rules.room_suitable(cur, b, cons):
                    clean_ok = cur.clean or cur.cleaner_inside
                    if b.arrived or not soon or clean_ok:
                        pick = cur

            if pick is None:
                cands = [r for r in st.rooms.values()
                         if r.room not in taken and r.floor not in banned
                         and rules.room_suitable(r, b, cons)]
                if soon:
                    clean_cands = [r for r in cands if r.clean or r.cleaner_inside]
                    if clean_cands:
                        cands = clean_cands
                cands.sort(key=lambda r: rules.room_score(r, b, cons))
                pick = cands[0] if cands else None

            if pick is None:
                if b.arrived:
                    st.add_log("urgent", f"NO free suitable room for arrived guest "
                               f"{b.booking_id} ({b.guest})")
                continue

            taken.add(pick.room)
            if not b.arrived:
                pick.reserved_for = b.booking_id
                pick.reserved_arrival = arrival
            if b.desired_room != pick.room:
                b.desired_room = pick.room
                if b.arrived:
                    st.add_log("urgent", f"{b.booking_id} ({b.guest}) has no room yet - "
                               f"assigning {pick.room} (leaves at "
                               f"{self._fmt(b.waiting_deadline)})")

    async def _push_assignments(self) -> None:
        st = self.state
        now_mono = time.monotonic()
        order = sorted(
            [b for b in st.bookings.values()
             if not b.cancelled and not b.completed and b.desired_room
             and b.desired_room != b.posted_room
             and b.move_posts < 4
             and self._assign_backoff.get(b.booking_id, 0) <= now_mono],
            key=lambda b: (0 if b.arrived else 1, b.arrived_at or 0,
                           self._arrival_min(b), b.booking_id),
        )
        for b in order:
            target = b.desired_room
            if not target:
                continue
            tr = st.rooms.get(target)
            if tr is not None:
                if tr.floor in self._banned_floors_now():
                    b.pinned_room = None
                    b.desired_room = None
                    continue
                if tr.occupied and not self._matches(tr.occupied_by, b):
                    self._assign_backoff[b.booking_id] = now_mono + 30
                    continue
                if not tr.clean and not tr.cleaner_inside:
                    # the hotel answers 409 for a move into a dirty room
                    self._assign_backoff[b.booking_id] = now_mono + 30
                    st.pending_cleans.setdefault(target, st.now_min)
                    continue
            suffix = " (guest waiting)" if b.arrived else ""
            try:
                await self.api.assign(b.booking_id, target)
            except Exception as exc:
                st.stats["assign_failures"] += 1
                st.add_log("error", f"assign {b.booking_id} -> {target} failed: {exc}")
                st.last_error = str(exc)
                delay = 60 if "could not move into that room" in str(exc) else 5
                self._assign_backoff[b.booking_id] = now_mono + delay
                continue
            old = b.posted_room
            b.posted_room = target
            b.assigned_room = target
            b.room = target
            self._assign_backoff.pop(b.booking_id, None)
            st.stats["assigned"] += 1
            if b.arrived and old and old != target:
                b.move_posts += 1
                if b.move_posts >= 4:
                    st.add_log("warn", f"{b.booking_id}: {b.move_posts} moves with no "
                               f"confirmation from the hotel - stopping moves")
                st.add_log("move", f"moved {b.guest} from {old} to {target}{suffix}")
            else:
                st.add_log("assign", f"{b.booking_id} ({b.guest}) -> room {target}{suffix}")

    def _check_arrivals(self) -> None:
        """Justified moves only: stolen room, unsuitable room, or a dirty room at
        arrival when a clean suitable alternative exists."""
        st = self.state
        banned = self._banned_floors_now()
        for b in st.bookings.values():
            if b.cancelled or not b.arrived:
                continue
            room_id = b.assigned_room or b.posted_room or b.room
            if not room_id:
                continue
            r = st.rooms.get(room_id)
            if r is None:
                continue
            cons = rules.constraints_for(b)
            problem = None
            if r.occupied and not self._matches(r.occupied_by, b):
                problem = "room taken by another guest"
            elif r.floor in banned:
                problem = "floor closed by notice"
            elif not rules.room_suitable(r, b, cons):
                problem = "room not suitable"
            elif not r.clean and not r.cleaner_inside:
                problem = "room dirty at arrival"
            if not problem:
                continue

            alts = [x for x in st.rooms.values()
                    if x.room != room_id and not x.occupied and x.clean
                    and x.floor not in banned
                    and rules.room_suitable(x, b, cons)]
            alts.sort(key=lambda x: (0 if x.reserved_for is None else 1,
                                     rules.room_score(x, b, cons)))
            if alts:
                if b.desired_room != alts[0].room:
                    b.desired_room = alts[0].room
                    st.add_log("urgent", f"{b.booking_id}: {problem} - switching to {alts[0].room}")
            elif problem == "room dirty at arrival":
                if room_id not in st.pending_cleans and not r.cleaner_inside and not r.clean:
                    self._clean_backoff.pop(room_id, None)
                st.add_log("warn", f"{b.booking_id} in dirty room {room_id}, no clean "
                           f"alternative - cleaning is the priority")

    # ---- planning: cleaning -------------------------------------------- #
    @staticmethod
    def _busy_until(text: str) -> int | None:
        """Pull 'until HH:MM' out of a 409 so we stop hammering the API."""
        m = re.search(r"until\s+(\d{1,2}):(\d{2})", str(text))
        if not m:
            return None
        return int(m.group(1)) * 60 + int(m.group(2))

    async def _plan_cleaning(self) -> None:
        st = self.state
        if not st.rooms:
            return
        now_mono = time.monotonic()
        if self._clean_retry_after is not None:
            if st.now_min < self._clean_retry_after:
                return
            self._clean_retry_after = None

        for room_id in list(st.pending_cleans.keys()):
            r = st.rooms.get(room_id)
            if r is None or r.clean:
                st.pending_cleans.pop(room_id, None)
            elif (not r.cleaner_inside
                  and st.now_min - st.pending_cleans[room_id] > 2 * config.CLEAN_DURATION_MIN):
                st.pending_cleans.pop(room_id, None)   # system never started it

        busy: set[str] = set(st.pending_cleans.keys())
        for r in st.rooms.values():
            if r.cleaner_inside:
                busy.add(r.room)

        while len(busy) < config.NUM_CLEANERS:
            target = None
            for room_id in self._dirty_room_candidates():
                if self._clean_backoff.get(room_id, 0) > now_mono:
                    continue
                target = room_id
                break
            if target is None:
                break
            try:
                await self.api.clean(target)
            except Exception as exc:
                err = str(exc)
                free_at = self._busy_until(err)
                if free_at is not None:
                    self._clean_retry_after = free_at
                    st.add_log("info", f"both cleaners busy until "
                               f"{self._fmt(free_at)} - holding off")
                    break
                if "already in that room" in err:
                    st.pending_cleans[target] = st.now_min
                    busy.add(target)
                    st.add_log("cleaning", f"room {target} already being cleaned "
                               "by the system")
                    continue
                st.add_log("error", f"clean {target} failed: {err}")
                self._clean_backoff[target] = now_mono + 10
                break
            st.pending_cleans[target] = st.now_min
            busy.add(target)
            st.add_log("cleaning", f"cleaner sent to room {target}")

    def _dirty_room_candidates(self) -> list[str]:
        st = self.state
        dirty = [r for r in st.rooms.values()
                 if not r.clean and not r.occupied and not r.cleaner_inside
                 and r.room not in st.pending_cleans]
        if not dirty:
            return []
        notice_rooms: set[str] = set()
        notice_floors: set[int] = set()
        for n in st.notices:
            if n.done:
                continue
            notice_rooms.update(str(x) for x in n.priority_rooms)
            notice_floors.update(int(x) for x in n.priority_floors)

        def key(r: Room):
            reserv = r.reserved_for is not None
            arrival = r.reserved_arrival if r.reserved_arrival is not None else 10 ** 6
            imminent = reserv and arrival - st.now_min <= 120
            notice_hit = r.room in notice_rooms or r.floor in notice_floors
            dirty_deadline = (r.dirty_since + config.CLEAN_DEADLINE_MIN
                              if r.dirty_since is not None else 10 ** 6)
            return (0 if imminent else (1 if notice_hit else (2 if reserv else 3)),
                    dirty_deadline,
                    r.dirty_since if r.dirty_since is not None else 0,
                    r.room)

        dirty.sort(key=key)
        return [r.room for r in dirty]

    # ---- planning: repairs --------------------------------------------- #
    def _queue_repair(self, room_id: str, reason: str = "") -> None:
        st = self.state
        if not room_id or room_id not in st.rooms:
            return
        if room_id in st.repair_queue or st.repair_room == room_id:
            return
        st.repair_queue.append(room_id)
        st.add_log("repair", f"repair queued for room {room_id}"
                   + (f" ({reason})" if reason else ""))

    async def _plan_repairs(self) -> None:
        st = self.state
        now_mono = time.monotonic()
        if self._repair_retry_after is not None:
            if st.now_min < self._repair_retry_after:
                return
            self._repair_retry_after = None
        if st.repair_room is not None:
            if st.repair_busy_until is not None and st.now_min >= st.repair_busy_until:
                st.add_log("warn", f"repair in room {st.repair_room} overdue - assuming done")
                st.repair_room = None
                st.repair_busy_until = None
            else:
                return

        while st.repair_queue:
            # prefer rooms with a guest in them, but never drop a queued job
            idx = 0
            for i, rid in enumerate(st.repair_queue):
                r = st.rooms.get(rid)
                if r is not None and r.occupied:
                    idx = i
                    break
            room_id = st.repair_queue[idx]
            if self._repair_backoff.get(room_id, 0) > now_mono:
                return
            r = st.rooms.get(room_id)
            if r is None:
                st.repair_queue.pop(idx)
                st.add_log("repair", f"dropping repair for unknown room {room_id}")
                continue
            if not r.occupied and any((st.rooms.get(x) and st.rooms[x].occupied)
                                      for x in st.repair_queue):
                return   # an occupied room is waiting - come back to this one later
            try:
                await self.api.repair(room_id)
            except Exception as exc:
                err = str(exc)
                free_at = self._busy_until(err)
                if free_at is not None:
                    self._repair_retry_after = free_at
                    st.add_log("info", f"repair person busy until "
                               f"{self._fmt(free_at)} - queue holds {room_id}")
                    return
                st.add_log("error", f"repair {room_id} failed: {err}")
                self._repair_backoff[room_id] = now_mono + 10
                return
            st.repair_queue.pop(idx)
            st.repair_room = room_id
            st.repair_busy_until = st.now_min + config.REPAIR_DURATION_MIN
            st.add_log("repair", f"repair person sent to room {room_id} "
                       f"(back by {self._fmt(st.repair_busy_until)})")
            return

    # ---- syncing -------------------------------------------------------- #
    async def _sync_rooms(self) -> None:
        st = self.state
        payload = await self.api.rooms()
        self._capture_time(payload)
        for item in _as_list(payload, "rooms", "items", "data"):
            if not isinstance(item, dict):
                continue
            rid = str(item.get("room") or "")
            if not rid:
                continue
            r = st.rooms.get(rid)
            if r is None:
                r = Room(room=rid)
                st.rooms[rid] = r
            try:
                r.floor = int(item.get("floor") or rid[0])
            except (TypeError, ValueError):
                r.floor = int(rid[0]) if rid[:1].isdigit() else 0
            r.type = room_type_norm(item.get("type"))
            r.occupied_by = item.get("occupied_by") or None
            was_clean = r.clean
            r.clean = bool(item.get("clean", True))
            r.cleaner_inside = bool(item.get("cleaner_inside", False))
            if r.occupied:
                r.reserved_for = None
                r.reserved_arrival = None
            if was_clean and not r.clean and r.dirty_since is None:
                r.dirty_since = st.now_min
            if r.clean:
                r.dirty_since = None
                st.pending_cleans.pop(r.room, None)
            if r.cleaner_inside:
                st.pending_cleans.setdefault(r.room, st.now_min)

        for r in st.rooms.values():
            if not r.occupied:
                continue
            for b in st.bookings.values():
                if b.cancelled or b.completed or not self._matches(r.occupied_by, b):
                    continue
                if not b.arrived:
                    b.arrived = True
                    b.arrived_at = b.arrived_at or st.now_min
                    b.waiting_deadline = b.arrived_at + config.GRACE_ARRIVAL_MIN
                    st.add_log("arrival", f"{b.booking_id} ({b.guest}) found in room {r.room}")
                if b.move_posts:
                    b.move_posts = 0      # the hotel confirms where they really are
                if b.assigned_room != r.room:
                    if b.assigned_room:
                        st.add_log("reconcile", f"{b.booking_id} is in {r.room}, planner "
                                   f"had {b.assigned_room}")
                    b.assigned_room = r.room
                    b.desired_room = r.room
                    b.posted_room = r.room
                    b.room = r.room
                break

    async def _sync_bookings(self) -> None:
        st = self.state
        payload = await self.api.bookings()
        self._capture_time(payload)
        items = _as_list(payload, "bookings", "items", "data")
        for item in items:
            if not isinstance(item, dict):
                continue
            bid = str(item.get("booking_id") or item.get("id") or "")
            if not bid:
                continue
            known = bid in st.bookings
            self._merge_booking(item, created=not known)
            b = st.bookings.get(bid)
            status = str(item.get("status") or "").lower()
            if b and status in ("cancelled", "canceled", "expired") and not b.cancelled:
                b.cancelled = True
                self._release_room(bid)
                st.add_log("booking", f"{bid} cancelled (report)")
