"""In-memory state of the hotel day."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


def hotel_minutes(clock: str | None) -> int | None:
    """Parse 'HH:MM' / 'HH:MM:SS' / ISO time into minutes since midnight."""
    if not clock:
        return None
    clock = str(clock).strip()
    if "T" in clock:
        clock = clock.split("T", 1)[1]
    clock = clock.replace("Z", "")
    parts = clock.split(":")
    try:
        h = int(parts[0])
        m = int(parts[1]) if len(parts) > 1 else 0
    except (ValueError, IndexError):
        return None
    return h * 60 + m


def room_type_norm(value: str | None) -> str:
    from .config import TYPE_ALIASES
    if not value:
        return "single"
    v = str(value).strip().lower()
    return TYPE_ALIASES.get(v, TYPE_ALIASES.get(v.rstrip("s"), v))


@dataclass
class Room:
    room: str
    floor: int = 0
    type: str = "single"
    occupied_by: str | None = None
    clean: bool = True
    cleaner_inside: bool = False
    dirty_since: int | None = None      # hotel minutes
    reserved_for: str | None = None     # booking_id with an upcoming arrival
    reserved_arrival: int | None = None

    @property
    def occupied(self) -> bool:
        return bool(self.occupied_by)


@dataclass
class Booking:
    booking_id: str
    guest: str = ""
    room_type: str = "single"
    children: int = 0
    step_free: bool = False
    nights: int = 1
    status: str = ""
    room: str | None = None
    comment: str = ""
    arrival_time: str | None = None
    checkout_due: str | None = None
    # local tracking
    arrived: bool = False
    arrived_at: int | None = None       # hotel minutes
    cancelled: bool = False
    completed: bool = False             # already checked out
    assigned_room: str | None = None    # room we gave them
    last_room: str | None = None        # remembered after checkout (for late messages)
    desired_room: str | None = None     # room the planner wants right now
    posted_room: str | None = None      # last room we successfully POSTed
    pinned_room: str | None = None      # notice forced a move here
    pinned_until: int = 0               # hotel minutes until the pin expires
    move_posts: int = 0                 # consecutive unconfirmed room moves
    waiting_deadline: int | None = None
    needs_room: bool = True

    @property
    def active(self) -> bool:
        return not self.cancelled


@dataclass
class Message:
    message_id: str
    booking_id: str
    text: str
    room: str | None = None             # room the guest was in when they wrote
    attempts: int = 0                   # reply attempts made so far
    received_at: int | None = None
    deadline: int | None = None
    safety: bool = False
    refund: bool = False
    topics: list[str] = field(default_factory=list)
    escalate: bool = False
    replied: bool = False
    replied_at: int | None = None
    handled: bool = False               # task in flight / done
    repair_queued: bool = False
    reply_text: str = ""


@dataclass
class Notice:
    notice_id: str
    text: str
    received_at: int | None = None
    deadline: int | None = None
    tasks: list[dict[str, Any]] = field(default_factory=list)
    priority_rooms: list[str] = field(default_factory=list)
    priority_floors: list[int] = field(default_factory=list)
    done: bool = False
    planned: bool = False
    executing: bool = False
    gave_up: bool = False
    last_attempt: int | None = None
    raw_plan: dict[str, Any] = field(default_factory=dict)
    error: str = ""


@dataclass
class LogEntry:
    at: str
    kind: str
    text: str


class State:
    def __init__(self) -> None:
        self.started = False
        self.finished = False
        self.hotel_time = "06:00"
        self.now_min = 6 * 60
        self.rooms: dict[str, Room] = {}
        self.bookings: dict[str, Booking] = {}
        self.messages: dict[str, Message] = {}
        self.notices: list[Notice] = []
        self.repair_queue: list[str] = []          # rooms waiting for the repair person
        self.repair_busy_until: int | None = None  # hotel minutes
        self.repair_room: str | None = None
        self.repair_completed: set[str] = set()    # rooms whose repair has finished
        self.pending_cleans: dict[str, int] = {}   # room -> hotel min we asked for a cleaner
        self.events_after = 0
        self.log: list[LogEntry] = []
        self.stats = {
            "assigned": 0, "assign_failures": 0, "replies": 0, "late_replies": 0,
            "safety_replies": 0, "cleaned": 0, "repairs": 0, "notices": 0,
            "notices_done": 0, "events": 0, "comment_rules_followed": 0,
        }
        self.paused = False
        self.day_started_at: str | None = None
        self.last_error: str = ""

    # ---- helpers -----------------------------------------------------
    def add_log(self, kind: str, text: str) -> None:
        self.log.append(LogEntry(at=self.hotel_time, kind=kind, text=text))
        if len(self.log) > 500:
            del self.log[: len(self.log) - 500]
        print(f"[{self.hotel_time}] {kind}: {text}", flush=True)

    def room(self, room_id: str) -> Room | None:
        return self.rooms.get(room_id)

    def booking_of_room(self, room_id: str) -> Booking | None:
        for b in self.bookings.values():
            if b.active and b.assigned_room == room_id:
                return b
        return None

    def occupant_booking(self, room_id: str) -> Booking | None:
        for b in self.bookings.values():
            if b.active and b.arrived and (b.room == room_id or b.assigned_room == room_id):
                return b
        return None

    def message_for_booking(self, booking_id: str) -> Message | None:
        for m in self.messages.values():
            if m.booking_id == booking_id and not m.replied:
                return m
        return None

    def snapshot(self) -> dict[str, Any]:
        return {
            "hotel_time": self.hotel_time,
            "started": self.started,
            "finished": self.finished,
            "paused": self.paused,
            "stats": self.stats,
            "last_error": self.last_error,
            "rooms": [
                {
                    "room": r.room, "floor": r.floor, "type": r.type,
                    "occupied_by": r.occupied_by, "clean": r.clean,
                    "cleaner_inside": r.cleaner_inside, "reserved_for": r.reserved_for,
                    "dirty_since": r.dirty_since,
                }
                for r in sorted(self.rooms.values(), key=lambda x: x.room)
            ],
            "bookings": [
                {
                    "booking_id": b.booking_id, "guest": b.guest, "type": b.room_type,
                    "children": b.children, "step_free": b.step_free, "status": b.status,
                    "room": b.assigned_room or b.room, "comment": b.comment,
                    "arrival_time": b.arrival_time, "arrived": b.arrived,
                    "cancelled": b.cancelled, "waiting_deadline": b.waiting_deadline,
                }
                for b in sorted(self.bookings.values(), key=lambda x: (x.arrival_time or "", x.booking_id))
            ],
            "messages": [
                {
                    "message_id": m.message_id, "booking_id": m.booking_id,
                    "guest": (self.bookings.get(m.booking_id).guest if m.booking_id in self.bookings else ""),
                    "text": m.text, "deadline": m.deadline, "topics": m.topics,
                    "escalate": m.escalate, "replied": m.replied, "safety": m.safety,
                    "refund": m.refund,
                }
                for m in sorted(self.messages.values(), key=lambda x: x.received_at or 0)
            ],
            "notices": [
                {
                    "notice_id": n.notice_id, "text": n.text, "deadline": n.deadline,
                    "tasks": n.tasks, "done": n.done, "error": n.error,
                }
                for n in self.notices
            ],
            "repair_queue": list(self.repair_queue),
            "repair_busy_until": self.repair_busy_until,
            "pending_cleans": sorted(self.pending_cleans.keys()),
            "log": [{"at": e.at, "kind": e.kind, "text": e.text} for e in self.log[-120:]],
            "events_after": self.events_after,
        }
