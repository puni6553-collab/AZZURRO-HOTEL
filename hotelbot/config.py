"""Configuration and .env loading."""
from __future__ import annotations

import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
ENV_PATH = BASE_DIR / ".env"

BASE_URL = os.environ.get("HOTEL_BASE_URL", "https://ai-interview.azzurrohotels.com/api/hotel/v1")

# Hotel day boundaries (hotel clock)
DAY_START_MIN = 6 * 60   # 06:00
DAY_END_MIN = 22 * 60    # 22:00

# Rules / deadlines (hotel minutes)
GRACE_ARRIVAL_MIN = 30       # guest without a room waits 30 hotel minutes
CLEAN_DEADLINE_MIN = 240     # dirty room must be cleaned within 4 hotel hours
MESSAGE_DEADLINE_MIN = 120   # reply within 2 hotel hours
SAFETY_DEADLINE_MIN = 30     # reply within 30 hotel minutes if someone could get hurt
REPAIR_DEADLINE_MIN = 120    # repair person within 2 hotel hours

NUM_CLEANERS = 2
CLEAN_DURATION_MIN = 30
NUM_REPAIRERS = 1
REPAIR_DURATION_MIN = 45

# Rate limiting: the API allows up to 5 requests/second
API_RATE_PER_SEC = 4.5
API_BURST = 5

# Polling (seconds of real time)
POLL_EVENTS_SEC = 0.5
POLL_STATUS_SEC = 3.0
POLL_ROOMS_SEC = 3.0
POLL_BOOKINGS_SEC = 30.0

FLOORS = 4
ROOMS_PER_FLOOR = 5

# Room types, from smallest to largest. A guest may be upgraded, never downgraded.
TYPE_RANK = {"single": 0, "double": 1, "family": 2}
TYPE_ALIASES = {
    "single": "single", "1": "single", "s": "single", "std": "single",
    "double": "double", "2": "double", "d": "double", "twin": "double", "queen": "double",
    "family": "family", "3": "family", "f": "family", "quad": "family", "suite": "family",
}

ALLOWED_TOPICS = {
    "room_problem", "noise", "late_arrival", "early_checkin",
    "refund", "lost_property", "safety", "question",
}


def load_env(path: Path = ENV_PATH) -> None:
    """Tiny .env loader (handles inline comments, no external dependency)."""
    if not path.exists():
        return
    for raw in path.read_text(encoding="utf-8", errors="ignore").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        value = value.split(" #", 1)[0].strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


load_env()

HOTEL_API_KEY = os.environ.get("HOTEL_API_KEY", "").strip()
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "").strip()
LLM_MODEL = os.environ.get("LLM_MODEL", "gemini-3.5-flash-lite").strip() or "gemini-3.5-flash-lite"
LLM_PROVIDER = os.environ.get("LLM_PROVIDER", "gemini").strip().lower()
