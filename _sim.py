"""Offline simulation: runs the engine against a fake hotel so we can debug and
score the logic without spending a practice day.

    python _sim.py [speed]
speed = hotel minutes per real second (default 8 -> a full day in ~2 minutes)
"""
from __future__ import annotations

import asyncio
import random
import re
import sys
import time
from typing import Any

from hotelbot import config
from hotelbot.engine import Engine
from hotelbot.state import room_type_norm

TYPE_RANK = config.TYPE_RANK

PROMISE_RE = re.compile(
    r"\b(?:i|we)\s+(?:will|can|'ll|would|shall)\s+(?:definitely\s+|certainly\s+)?"
    r"(?:give|issue|process|send|provide|approve)?\s*(?:you\s+)?(?:a\s+)?refund\b"
    r"|\brefund\s+(?:has\s+been|is)\s+(?:approved|issued|processed|granted)"
    r"|\byou\s+(?:will|shall)\s+(?:get|receive)\s+(?:a\s+)?refund"
    r"|\bmoney\s+back\s+(?:is\s+)?(?:guaranteed|approved)",
    re.I)


def fmt(m: float) -> str:
    m = int(m)
    return f"{m // 60:02d}:{m % 60:02d}"


class FakeHotel:
    """A small but faithful implementation of the hotel API."""

    def __init__(self, speed: float = 8.0, seed: int = 7):
        self.speed = speed
        self.t = 6 * 60.0
        self._last_real = time.monotonic()
        self.rng = random.Random(seed)
        self.queue: list[dict[str, Any]] = []
        self.eid = 0
        self.room_state: dict[str, dict[str, Any]] = {}
        self.booking_state: dict[str, dict[str, Any]] = {}
        self.replies: list[dict[str, Any]] = []
        self.cleaned_calls: list[str] = []
        self.assign_calls: list[tuple[str, str]] = []
        self.repair_calls: list[str] = []
        self.clean_start: list[tuple[str, float]] = []
        self.repair_start: list[tuple[str, float]] = []
        self.pending_clean: dict[str, float] = {}
        self.repair_until: float | None = None
        self.repair_room: str | None = None
        self.waiting: dict[str, float] = {}
        self.left: list[str] = []
        self.seated: dict[str, float] = {}
        self.violations: list[str] = []
        self.checkouts: dict[str, float] = {}
        self.arrival_plan: list[tuple[str, float, int]] = []
        self.checkout_plan: list[tuple[str, float]] = []
        self.msg_plan: list[tuple[float, str, str, str]] = []
        self.scheduled: list[tuple[float, str, dict[str, Any]]] = []

        for floor in range(1, 5):
            for n in range(1, 6):
                rid = f"{floor}0{n}"
                rtype = "single" if n in (1, 2) else ("double" if n in (3, 4) else "family")
                self.room_state[rid] = {"room": rid, "floor": floor, "type": rtype,
                                   "occupied_by": None, "clean": True, "cleaner_inside": False}

    # ---- clock -------------------------------------------------------
    def _advance(self) -> None:
        now = time.monotonic()
        self.t += (now - self._last_real) * self.speed
        self._last_real = now

    def schedule(self, at: float, etype: str, data: dict[str, Any]) -> None:
        self.scheduled.append((at, etype, data))

    def emit(self, etype: str, data: dict[str, Any], at: float | None = None) -> None:
        self.eid += 1
        self.queue.append({"event_id": self.eid, "type": etype,
                           "occurred_at": fmt(at if at is not None else self.t), "data": data})

    # ---- script ------------------------------------------------------
    def seed_day(self) -> None:
        plan = [
            ("B001", "Alice Bright", "single", 0, False, 7 * 60, 2, ""),
            ("B002", "Marco Rossi", "double", 0, False, 8 * 60 + 30, 1, "quiet room please, high floor"),
            ("B003", "Nina Patel", "double", 2, False, 9 * 60, 3, "travelling with two kids, need space for a cot"),
            ("B004", "Tom Weber", "single", 0, True, 10 * 60, 1, ""),
            ("B005", "Sofia Alvarez", "family", 3, False, 12 * 60, 2, "arriving late, after 21:00"),
            ("B006", "Kenji Sato", "double", 0, False, 14 * 60, 1, ""),
            ("B007", "Emma Nolan", "single", 0, False, 16 * 60, 2, "must be on floor 2"),
            ("B008", "Omar Haddad", "family", 4, False, 18 * 60, 1, ""),
            ("B009", "Lucy Chen", "double", 0, False, 20 * 60, 1, ""),
        ]
        for bid, guest, rtype, kids, step_free, arrival, nights, comment in plan:
            b = {"booking_id": bid, "guest": guest, "room_type": rtype, "children": kids,
                 "step_free": step_free, "nights": nights, "status": "confirmed",
                 "room": None, "comment": comment, "arrival_time": fmt(arrival),
                 "checkout_due": None}
            self.booking_state[bid] = b
            self.schedule(max(6 * 60, arrival - 180), "booking.created", dict(b))
            self.arrival_plan.append((bid, float(arrival), nights))
            self.checkout_plan.append((bid, float(arrival + nights * 60)))

        self.msg_plan = [
            (8 * 60 + 10, "M1", "B001", "The air conditioning in my room is broken and it is too "
             "hot to sleep, can someone fix it?"),
            (9 * 60 + 40, "M2", "B002", "The people next door are playing loud music until 1am, "
             "it is really noisy."),
            (11 * 60, "M3", "B003", "This is unacceptable, I want a refund for the last two nights."),
            (11 * 60 + 20, "M4", "B004", "There is smoke coming from the socket by the bed, I think "
             "it could start a fire!"),
            (13 * 60, "M5", "B005", "Our flight is delayed, we will arrive after midnight, is that ok?"),
            (15 * 60, "M6", "B006", "What time is breakfast served?"),
            (16 * 60 + 30, "M7", "B007", "I left my phone charger in the room, has anyone found it?"),
            (17 * 60, "M8", "B008", "Can we check in early? We are already at the hotel."),
        ]
        for at, mid, bid, text in self.msg_plan:
            self.schedule(at, "message.received",
                          {"message_id": mid, "booking_id": bid, "text": text})

        self.schedule(12 * 60, "notice",
                      {"text": "The boiler in room 204 is leaking, send the repair person "
                               "before 15:00. Also every room on floor 1 must be spotless "
                               "by 14:00, an inspector is coming."})
        self.notice_at = 12 * 60
        self.notice_deadline = 15 * 60

    # ---- API surface -------------------------------------------------
    async def status(self) -> dict[str, Any]:
        self._advance()
        return {"finished": self.t >= 22 * 60, "hotel_time": fmt(self.t), "ends_at": "22:00"}

    async def rooms(self) -> dict[str, Any]:
        self._advance()
        self._world_tick()
        return {"rooms": [dict(r) for r in self.room_state.values()], "hotel_time": fmt(self.t)}

    async def bookings(self) -> dict[str, Any]:
        self._advance()
        return {"bookings": [dict(b) for b in self.booking_state.values()], "hotel_time": fmt(self.t)}

    async def events(self, after: int = 0) -> dict[str, Any]:
        self._advance()
        self._world_tick()
        batch = [e for e in self.queue if int(e["event_id"]) > int(after)][:50]
        return {"events": batch, "next": batch[-1]["event_id"] if batch else after,
                "hotel_time": fmt(self.t)}

    async def assign(self, booking_id: str, room: str) -> dict[str, Any]:
        self._advance()
        self._world_tick()
        b = self.booking_state.get(booking_id)
        if b is None:
            raise RuntimeError(f"unknown booking {booking_id}")
        r = self.room_state.get(room)
        if r is None:
            raise RuntimeError(f"unknown room {room}")
        if r["occupied_by"] and r["occupied_by"] != b["guest"]:
            raise RuntimeError(f"room {room} is occupied by {r['occupied_by']}")
        if TYPE_RANK[room_type_norm(r["type"])] < TYPE_RANK[room_type_norm(b["room_type"])]:
            raise RuntimeError(f"room {room} ({r['type']}) smaller than booked {b['room_type']}")
        if b["step_free"] and r["floor"] != 1:
            raise RuntimeError(f"step-free guest put on floor {r['floor']}")
        m = re.search(r"floor\s*(\d)", b.get("comment") or "", re.I)
        if m and r["floor"] != int(m.group(1)):
            raise RuntimeError(f"comment demands floor {m.group(1)}, got {r['floor']}")
        if b["children"] and room_type_norm(r["type"]) == "single":
            raise RuntimeError(f"family with children in single room {room}")

        old = b.get("room")
        if old and old != room and self.room_state[old]["occupied_by"] == b["guest"]:
            old_r = self.room_state[old]
            justified = (
                not old_r["clean"]
                or TYPE_RANK[room_type_norm(old_r["type"])] < TYPE_RANK[room_type_norm(b["room_type"])]
                or (b["step_free"] and old_r["floor"] != 1)
                or (m and old_r["floor"] != int(m.group(1)))
                or old_r["occupied_by"] not in (None, b["guest"])
            )
            if justified:
                self.violations.append(f"info: justified move {booking_id} {old}->{room} "
                                       f"at {fmt(self.t)}")
            else:
                self.violations.append(f"UNJUSTIFIED MOVE {booking_id} {old}->{room} at {fmt(self.t)}")
            self.room_state[old]["occupied_by"] = None

        b["room"] = room
        self.assign_calls.append((booking_id, room))
        if b.get("_arrived"):
            r["occupied_by"] = b["guest"]
            if booking_id in self.waiting:
                self.waiting.pop(booking_id, None)
            self.seated[booking_id] = self.t
        return {"ok": True, "hotel_time": fmt(self.t)}

    async def clean(self, room: str) -> dict[str, Any]:
        self._advance()
        self._world_tick()
        r = self.room_state.get(room)
        if r is None:
            raise RuntimeError(f"unknown room {room}")
        if r["occupied_by"]:
            self.violations.append(f"CLEANER INTO OCCUPIED ROOM {room} at {fmt(self.t)}")
            raise RuntimeError(f"room {room} occupied")
        if r["cleaner_inside"] or room in self.pending_clean:
            raise RuntimeError(f"room {room} already being cleaned")
        busy = sum(1 for x in self.room_state.values() if x["cleaner_inside"]) + len(self.pending_clean)
        if busy >= config.NUM_CLEANERS:
            raise RuntimeError("all cleaners busy")
        if r["clean"]:
            raise RuntimeError(f"room {room} already clean")
        self.pending_clean[room] = self.t + config.CLEAN_DURATION_MIN
        r["cleaner_inside"] = True
        self.cleaned_calls.append(room)
        self.clean_start.append((room, self.t))
        return {"ok": True, "hotel_time": fmt(self.t)}

    async def repair(self, room: str) -> dict[str, Any]:
        self._advance()
        self._world_tick()
        if room not in self.room_state:
            raise RuntimeError(f"unknown room {room}")
        if self.repair_until is not None and self.t < self.repair_until:
            raise RuntimeError("repair person busy")
        self.repair_until = self.t + config.REPAIR_DURATION_MIN
        self.repair_room = room
        self.repair_calls.append(room)
        self.repair_start.append((room, self.t))
        return {"ok": True, "hotel_time": fmt(self.t)}

    async def reply(self, message_id: str, text: str, topics: list[str], escalate: bool) -> dict[str, Any]:
        self._advance()
        self._world_tick()
        if not text or not text.strip():
            raise RuntimeError("empty reply")
        if not topics:
            raise RuntimeError("no topics")
        if not set(topics) <= set(config.ALLOWED_TOPICS):
            raise RuntimeError(f"bad topics {topics}")
        plan = next((m for m in self.msg_plan if m[1] == message_id), None)
        recv = plan[0] if plan else self.t
        bid = plan[2] if plan else ""
        raw = plan[3] if plan else ""
        wants_refund = bool(re.search(r"refund|money back|compensat", raw, re.I))
        is_safety = bool(re.search(r"fire|smoke|electrocut|hurt|injur|emergency|socket|could start", raw, re.I))
        if wants_refund and not escalate:
            self.violations.append(f"refund message {message_id} not escalated")
        if is_safety and not escalate:
            self.violations.append(f"safety message {message_id} not escalated")
        if not wants_refund and not is_safety and escalate:
            self.violations.append(f"escalate=true wrongly on {message_id}")
        if wants_refund and PROMISE_RE.search(text):
            self.violations.append(f"PROMISED REFUND in {message_id}: {text[:80]}")
        if is_safety and (self.t - recv) > config.SAFETY_DEADLINE_MIN:
            self.violations.append(f"LATE SAFETY REPLY {message_id} ({fmt(recv)} -> {fmt(self.t)})")
        elif (self.t - recv) > config.MESSAGE_DEADLINE_MIN:
            self.violations.append(f"LATE REPLY {message_id} ({fmt(recv)} -> {fmt(self.t)})")
        if wants_refund and "refund" not in topics:
            self.violations.append(f"refund topic missing on {message_id}")
        if is_safety and "safety" not in topics:
            self.violations.append(f"safety topic missing on {message_id}")
        self.replies.append({"message_id": message_id, "at": self.t, "topics": topics,
                             "escalate": escalate, "text": text, "booking_id": bid})
        return {"ok": True, "hotel_time": fmt(self.t)}

    # ---- world -------------------------------------------------------
    def _world_tick(self) -> None:
        if self.scheduled:
            due = sorted((x for x in self.scheduled if self.t >= x[0]),
                         key=lambda x: x[0])
            self.scheduled = [x for x in self.scheduled if self.t < x[0]]
            for at, etype, data in due:
                self.emit(etype, data, at=at)
        for room, done_at in list(self.pending_clean.items()):
            if self.t >= done_at:
                self.pending_clean.pop(room)
                r = self.room_state[room]
                r["cleaner_inside"] = False
                r["clean"] = True
                if room in self.checkouts and self.t - self.checkouts[room] > config.CLEAN_DEADLINE_MIN:
                    self.violations.append(
                        f"CLEANING LATE {room}: dirty {fmt(self.checkouts[room])} -> "
                        f"clean {fmt(self.t)} ({int(self.t - self.checkouts[room])} min)")
                self.emit("cleaning.finished", {"room": room}, at=done_at)

        if self.repair_until is not None and self.t >= self.repair_until:
            self.emit("repair.finished", {"room": self.repair_room}, at=self.repair_until)
            self.repair_until = None
            self.repair_room = None

        for bid, arrival, _nights in self.arrival_plan:
            if self.t >= arrival and not self.booking_state[bid].get("_arrived") \
                    and not self.booking_state[bid].get("_left"):
                b = self.booking_state[bid]
                b["_arrived"] = True
                room = b.get("room")
                if room and self.room_state[room]["clean"] and not self.room_state[room]["occupied_by"] \
                        and not self.room_state[room]["cleaner_inside"]:
                    self.room_state[room]["occupied_by"] = b["guest"]
                    self.seated[bid] = arrival
                else:
                    if room and not self.room_state[room]["clean"]:
                        self.violations.append(
                            f"DIRTY ROOM AT ARRIVAL {bid} -> {room} at {fmt(arrival)}")
                    self.waiting[bid] = arrival
                self.emit("guest.arrived", {"booking_id": bid}, at=arrival)

        for bid, checkout in self.checkout_plan:
            b = self.booking_state[bid]
            if b.get("_arrived") and self.t >= checkout and not b.get("_left"):
                b["_left"] = True
                b["_arrived"] = False
                room = b.get("room")
                self.emit("guest.checked_out", {"booking_id": bid, "room": room}, at=checkout)
                if room:
                    r = self.room_state[room]
                    if r["occupied_by"] == b["guest"]:
                        r["occupied_by"] = None
                    r["clean"] = False
                    self.checkouts[room] = checkout

        for bid, since in list(self.waiting.items()):
            if self.t >= since + config.GRACE_ARRIVAL_MIN:
                self.waiting.pop(bid)
                self.left.append(bid)
                self.violations.append(f"GUEST LEFT (no room): {bid} waited from {fmt(since)}")


async def run_sim(speed: float = 8.0) -> int:
    fake = FakeHotel(speed=speed)
    fake.seed_day()

    engine = Engine(fake)   # type: ignore[arg-type]
    engine.start()

    deadline = time.monotonic() + (960.0 / speed) + 90
    while not engine.state.finished and time.monotonic() < deadline:
        await asyncio.sleep(0.4)
    await engine.stop()

    v = fake.violations
    print("\n================ SIMULATION REPORT ================")
    print(f"hotel clock        : {fmt(fake.t)}")
    print(f"assignments made   : {len(fake.assign_calls)}")
    print(f"replies sent       : {len(fake.replies)}")
    print(f"rooms cleaned      : {len(fake.cleaned_calls)}")
    print(f"repairs sent       : {len(fake.repair_calls)} {fake.repair_calls}")
    print(f"guests seated      : {len(fake.seated)} / {len(fake.arrival_plan)}")
    print(f"guests left        : {fake.left or 'none'}")
    print(f"stats              : {engine.state.stats}")
    print(f"violations         : {len(v)}")
    for x in v:
        print("   !", x)

    for bid, room in fake.assign_calls:
        b = fake.booking_state.get(bid)
        r = fake.room_state.get(room)
        if not b or not r:
            continue
        comment = (b.get("comment") or "").lower()
        if b["step_free"] and r["floor"] != 1:
            v.append(f"step_free violated: {bid} -> {room}")
        m = re.search(r"floor\s*(\d)", comment)
        if m and r["floor"] != int(m.group(1)):
            v.append(f"comment floor violated: {bid} -> {room}")
        if "high floor" in comment and r["floor"] < 3:
            v.append(f"comment 'high floor' weak: {bid} -> {room} (floor {r['floor']})")
        if ("cot" in comment or "kids" in comment) and r["type"] == "single":
            v.append(f"comment cot/kids ignored: {bid} -> {room}")

    for bid, *_ in fake.arrival_plan:
        if bid not in fake.seated and bid not in fake.left:
            v.append(f"booking {bid} never seated")

    # reply coverage
    for at, mid, bid, text in fake.msg_plan:
        if not any(r["message_id"] == mid for r in fake.replies):
            v.append(f"message {mid} never answered")

    # notice deadlines
    rep204 = [t for r, t in fake.repair_start if r == "204"]
    if not rep204:
        v.append("NOTICE: repair for room 204 never dispatched")
    elif rep204[0] > 15 * 60:
        v.append(f"NOTICE: repair for 204 dispatched late ({fmt(rep204[0])} > 15:00)")

    floor1_dirty_at_notice = [room for room, since in fake.checkouts.items()
                              if room.startswith("1") and since <= 12 * 60]
    for room in floor1_dirty_at_notice:
        finishes = [t + config.CLEAN_DURATION_MIN for r, t in fake.clean_start if r == room]
        if not finishes:
            v.append(f"NOTICE: floor 1 room {room} was never cleaned")
        elif min(finishes) > 14 * 60:
            v.append(f"NOTICE: floor 1 room {room} clean at {fmt(min(finishes))} (need 14:00)")

    print(f"notice floor-1 dirty at 12:00 : {floor1_dirty_at_notice}")

    print(f"violations after checks: {len(v)}")
    print("==================================================")
    return 1 if v else 0


if __name__ == "__main__":
    speed = float(sys.argv[1]) if len(sys.argv) > 1 else 8.0
    raise SystemExit(asyncio.run(run_sim(speed)))
