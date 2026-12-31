"""Domain rules: room suitability, guest comments, message classification, replies."""
from __future__ import annotations

import re
from typing import Any

if __package__:
    from .config import ALLOWED_TOPICS, TYPE_RANK
    from .state import Booking, Room, room_type_norm
else:                       # python rules.py
    from config import ALLOWED_TOPICS, TYPE_RANK
    from state import Booking, Room, room_type_norm

FLOOR_RE = re.compile(r"\b(?:floor|storey|story)\s*(\d)\b", re.I)
ORD_FLOOR_RE = re.compile(r"\b(\d)(?:st|nd|rd|th)\s+floor\b", re.I)
GROUND_RE = re.compile(r"\bground\s+floor\b", re.I)
TOP_FLOOR_RE = re.compile(r"\b(?:top|highest|upper)\s+floor\b", re.I)
HIGH_RE = re.compile(r"\bhigh(?:er)?\s+floor\b", re.I)
QUIET_RE = re.compile(r"\bquiet\b", re.I)
NOISE_AVERSE_RE = re.compile(r"\bsensitive\s+to\s+noise\b|\bno\s+noise\b", re.I)
LIFT_RE = re.compile(r"\b(?:near|close\s+to|by)\s+(?:the\s+)?(?:lift|elevator|stairs|staircase)\b", re.I)
AWAY_LIFT_RE = re.compile(r"\b(?:away\s+from|not\s+near|far\s+from)\s+(?:the\s+)?(?:lift|elevator|stairs)\b", re.I)
SPACE_RE = re.compile(r"\b(cot|crib|pram|pushchair|buggy|baby|infant|toddler|extra\s+(?:bed|mattress)|space\s+for)\b", re.I)
LATE_RE = re.compile(r"\b(late|after\s*\d{1,2}[:.]\d{2}|midnight|night\s+arrival|delayed)\b", re.I)
FAMILY_RE = re.compile(r"\b(family|children|kids|we\s+are\s+\d)\b", re.I)
ACCESS_RE = re.compile(r"\b(wheelchair|step[- ]free|accessible|mobility|walking\s+aid)\b", re.I)

# ---------------------------------------------------------------------------
# Guest comments -> room constraints
# ---------------------------------------------------------------------------

def parse_comment(comment: str) -> dict[str, Any]:
    """Extract room-selection constraints from a booking comment."""
    c = comment or ""
    out: dict[str, Any] = {
        "raw": c,
        "required_floor": None,
        "prefer_floor": None,     # "high" | "low" | None
        "quiet": False,
        "near_lift": None,        # True / False / None
        "needs_space": False,
        "late_arrival": False,
        "step_free": False,
        "notes": [],
    }
    if not c.strip():
        return out

    m = FLOOR_RE.search(c) or ORD_FLOOR_RE.search(c)
    if m:
        out["required_floor"] = int(m.group(1))
    elif GROUND_RE.search(c):
        out["required_floor"] = 1
    elif TOP_FLOOR_RE.search(c):
        out["prefer_floor"] = "high"
    elif HIGH_RE.search(c):
        out["prefer_floor"] = "high"

    if QUIET_RE.search(c) or NOISE_AVERSE_RE.search(c):
        out["quiet"] = True
        if not out["prefer_floor"]:
            out["prefer_floor"] = "high"   # higher floors are quieter in this hotel

    if LIFT_RE.search(c):
        out["near_lift"] = True
    if AWAY_LIFT_RE.search(c):
        out["near_lift"] = False

    if SPACE_RE.search(c):
        out["needs_space"] = True
    if LATE_RE.search(c):
        out["late_arrival"] = True
    if ACCESS_RE.search(c):
        out["step_free"] = True

    out["notes"] = [s.strip() for s in re.split(r"[.;\n]", c) if s.strip()]
    return out


def constraints_for(booking: Booking) -> dict[str, Any]:
    cons = parse_comment(booking.comment)
    if booking.step_free:
        cons["step_free"] = True
        cons["required_floor"] = 1
    # Travelling with children: never put a family in a single room.
    if booking.children and booking.children > 0:
        cons["needs_space"] = True
    return cons


def required_type_rank(booking: Booking, cons: dict[str, Any]) -> int:
    rank = TYPE_RANK.get(room_type_norm(booking.room_type), 0)
    if cons.get("needs_space") and rank < TYPE_RANK["double"]:
        rank = TYPE_RANK["double"]
    return rank


def room_suitable(room: Room, booking: Booking, cons: dict[str, Any]) -> bool:
    if room.occupied and room.occupied_by not in (booking.guest, booking.booking_id):
        return False
    if required_type_rank(booking, cons) > TYPE_RANK.get(room.type, 0):
        return False
    if (cons.get("step_free") or booking.step_free) and room.floor != 1:
        return False
    if cons.get("required_floor") and room.floor != cons["required_floor"]:
        return False
    return True


def room_score(room: Room, booking: Booking, cons: dict[str, Any]) -> tuple:
    """Lower is better. Prefer the smallest suitable room (keep big rooms free),
    clean rooms, preferred floor, quiet placement."""
    rank = TYPE_RANK.get(room.type, 0)
    need = required_type_rank(booking, cons)
    waste = rank - need                       # 0 = perfect fit
    clean = 0 if room.clean else 1
    floor_pen = 0
    if cons.get("prefer_floor") == "high":
        floor_pen = -room.floor               # higher is better
    elif cons.get("prefer_floor") == "low":
        floor_pen = room.floor
    if cons.get("quiet"):
        floor_pen -= room.floor               # prefer top floors when quiet is requested
    being_cleaned = 1 if room.cleaner_inside else 0
    return (waste, clean, floor_pen, being_cleaned, room.room)


# ---------------------------------------------------------------------------
# Message classification
# ---------------------------------------------------------------------------

SAFETY_RE = re.compile(
    r"\b(fire|smoke|gas\s+leak|carbon\s+monoxide|electrocut|shock|hurt|injur|"
    r"chest\s+pain|medical\s+emergency|emergency|bleeding|faint|unconscious|"
    r"dangerous|unsafe|hazard|fallen|collapsed|can'?t\s+breathe|breathing|"
    r"burning|sparking|broken\s+glass|lock(?:ed)?\s+out\s+of|trapped|"
    r"child\s+at\s+risk|water\s+on\s+the\s+floor\s+electr|sick)\b", re.I)
REFUND_RE = re.compile(
    r"\b(refund|money\s+back|return\s+my\s+money|compensat|reimburse|"
    r"charge\s+back|cancel(?:lation)?\s+fee|discount|reduce\s+the\s+price|"
    r"pay\s+back|overcharg)\b", re.I)
ROOM_PROBLEM_RE = re.compile(
    r"\b(broken|not\s+working|doesn'?t\s+work|does\s+not\s+work|repair|fix|"
    r"leak|leaking|dripping|blocked|clogged|no\s+(?:hot\s+)?water|no\s+heating|"
    r"air\s+con(?:ditioning)?|ac\b|thermostat|fridge|kettle|tv\b|wi-?fi|"
    r"shower|toilet|door\s+lock|key\s+card|window|curtain|lamp|light\s+(?:is\s+)?out|"
    r"mould|mold|cockroach|bug|pest|bed\s+bugs|stained|dirty\s+(?:room|towel|sheet)|"
    r"smells?|airing|knob|handle|socket|plug|heater|radiator|boiler|noise\s+from\s+(?:the\s+)?(?:ac|unit))\b", re.I)
NOISE_RE = re.compile(
    r"\b(noise|noisy|loud|shout|party|music|construction|drilling|"
    r"arguing|screaming|corridor\s+noise|next\s+door|wall\s+noise|too\s+loud)\b", re.I)
LATE_ARRIVAL_RE = re.compile(
    r"\b(late\s*(?:arrival|check[- ]?in|checkin)|arriving\s+late|"
    r"after\s+\d{1,2}[:.]\d{2}|midnight|delayed\s+flight|"
    r"land(?:ing)?\s+at|will\s+arrive\s+(?:at|after)|not\s+until\s+\d{1,2})\b", re.I)
EARLY_CHECKIN_RE = re.compile(
    r"\b(early\s+check[- ]?in|check\s*in\s+early|arriving\s+early|"
    r"can\s+we\s+come\s+before|before\s+\d{1,2}[:.]\d{2}|right\s+now\s+check|"
    r"arrive\s+(?:at|before)\s+\d{1,2}[:.]\d{2})\b", re.I)
LOST_PROPERTY_RE = re.compile(
    r"\b(lost|left\s+(?:my|our|behind|a)|forgot(?:ten)?|missing|"
    r"belongings|wallet|phone|passport|laptop|bag|charger|jewellery|jewelry)\b", re.I)
QUESTION_RE = re.compile(
    r"(\?|\b(?:what|when|where|how|why|who)\s|\bcan\s+i\s|\bcan\s+we\s|\bdo\s+you\s"
    r"|\bis\s+there\b|\bcould\s+you\b|\bwould\s+you\b|\bplease\s+tell\b"
    r"|\binfo(?:rmation)?\b|\bwifi\s+password\b|\bbreakfast\b|\bcheck\s*out\s+time\b"
    r"|\bparking\b|\btowels?\b|\bhas\s+anyone\b|\bany\s+chance\b)", re.I)

BROKEN_RE = re.compile(
    r"\b(broken|not\s+working|doesn'?t\s+work|does\s+not\s+work|leak|leaking|"
    r"blocked|clogged|no\s+(?:hot\s+)?water|no\s+heating|faulty|smoke(?:d)?\s+from|"
    r"sparking|cracked|smashed|won'?t\s+(?:open|close|lock|start)|stuck)\b", re.I)

# physical faults that need a repair visit even when BROKEN_RE does not fire
REPAIR_HINT_RE = re.compile(
    r"(\bsmoke\b[^.!?]{0,40}\b(?:from|coming|coming\s+out)"
    r"|\b(?:burning|melting|sparking|sparks|short\s+circuit|electroc)\w*"
    r"|\bflood(?:ed|ing)?\b|\bwater\s+(?:damage|leak|on\s+the\s+floor)"
    r"|\bno\s+power\b|\bpower\s+out(?:age)?\b|\bsocket\s+(?:is\s+)?(?:hot|burning))",
    re.I)


def classify_text(text: str) -> dict[str, Any]:
    """Fast, dependency-free classification of a guest message.

    `matched` is False when nothing was recognised - the caller can then fall
    back to the AI classifier instead of guessing.
    """
    t = text or ""
    topics: set[str] = set()
    safety = bool(SAFETY_RE.search(t))
    refund = bool(REFUND_RE.search(t))
    room_problem = bool(ROOM_PROBLEM_RE.search(t))
    broken = bool(BROKEN_RE.search(t))
    hint = bool(REPAIR_HINT_RE.search(t))

    if room_problem or broken or hint:
        topics.add("room_problem")
    if NOISE_RE.search(t):
        topics.add("noise")
    if LATE_ARRIVAL_RE.search(t):
        topics.add("late_arrival")
    if EARLY_CHECKIN_RE.search(t):
        topics.add("early_checkin")
    if refund:
        topics.add("refund")
    if LOST_PROPERTY_RE.search(t):
        topics.add("lost_property")
    if safety:
        topics.add("safety")
    if QUESTION_RE.search(t):
        topics.add("question")

    matched = bool(topics)
    if not matched:
        topics.add("question")

    return {
        "topics": sorted(topics),
        "matched": matched,
        "safety": safety,
        "refund": refund,
        "needs_repair": bool(broken or hint),
        "escalate": safety or refund,
    }


def merge_topics(a: list[str] | set[str], b: list[str] | set[str]) -> list[str]:
    merged = {t for t in list(a) + list(b) if t in ALLOWED_TOPICS}
    return sorted(merged)


# ---------------------------------------------------------------------------
# Reply templates (used when the LLM is unavailable)
# ---------------------------------------------------------------------------

def _guest_name(booking: Booking | None) -> str:
    if not booking or not booking.guest:
        return "guest"
    parts = str(booking.guest).split()
    return parts[0] if parts else "guest"


def template_reply(msg_text: str, booking: Booking | None, cls: dict[str, Any]) -> str:
    name = _guest_name(booking)
    topics = cls.get("topics", [])
    safety = cls.get("safety")
    refund = cls.get("refund")
    room = (booking.assigned_room or booking.room) if booking else None

    if safety:
        base = (f"Hello {name}, your safety is our top priority. I am sending for help right now "
                f"and a member of staff is on the way to you")
        base += f" in room {room}." if room else "."
        return base + " Please stay where you are if it is safe to do so and tell me immediately if anything changes."
    if refund:
        return (f"Hello {name}, I am sorry for the trouble. I have passed your request to our manager "
                f"for review, and they will contact you about it as soon as possible. "
                f"In the meantime I am looking into the problem itself and will keep you updated.")
    if "room_problem" in topics:
        return (f"Hello {name}, I am sorry about this. I have logged the problem"
                + (f" in room {room}" if room else "")
                + " and our maintenance person is being sent to you as soon as possible. "
                  "I will let you know when they are on the way.")
    if "noise" in topics:
        return (f"Hello {name}, I am sorry for the noise. I will ask the team to speak to the "
                f"people making it and I will check back with you shortly.")
    if "late_arrival" in topics:
        return (f"Hello {name}, thank you for letting me know. Your booking is noted for a late arrival "
                f"and we will be here whenever you land. Just reply here if your plans change.")
    if "early_checkin" in topics:
        return (f"Hello {name}, thanks for the message. I will do my best to have a room ready for you "
                f"as early as possible and I will let you know the moment it is.")
    if "lost_property" in topics:
        return (f"Hello {name}, I am sorry you have lost something. I have logged it and will check "
                f"with housekeeping and lost property now, then come back to you shortly.")
    return (f"Hello {name}, thank you for your message. I am looking into this now and "
            f"will come back to you shortly with an answer.")




if __name__ == "__main__":
    import json

    for sample in (
        "The air conditioning in my room is broken, can someone fix it?",
        "There is smoke coming from the socket by the bed!",
        "I want a refund for the last two nights, this is unacceptable.",
        "What time is breakfast served?",
    ):
        print(sample)
        print("   ", json.dumps(classify_text(sample), ensure_ascii=False))
