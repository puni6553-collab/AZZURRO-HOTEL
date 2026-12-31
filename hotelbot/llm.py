"""Optional AI (Gemini) helpers: message analysis and plain-English notice parsing.

Every call has a hard timeout and falls back to the rule-based logic in `rules`,
so the bot keeps working even if the AI service is slow or unavailable.
"""
from __future__ import annotations

import asyncio
import json
import re
import threading
from typing import Any

if __package__:
    from . import config
else:                       # python llm.py
    import config

_client = None
_client_lock = threading.Lock()


def _get_client():
    global _client
    if not config.GEMINI_API_KEY or config.LLM_PROVIDER not in ("gemini", "google"):
        return None
    with _client_lock:
        if _client is None:
            try:
                from google import genai  # type: ignore
                _client = genai.Client(api_key=config.GEMINI_API_KEY)
            except Exception:
                _client = False
        return _client or None


def _generate(prompt: str, *, json_mode: bool = True, timeout: float = 12.0) -> str | None:
    """Blocking call — always invoked from a worker thread."""
    client = _get_client()
    if client is None:
        return None
    try:
        from google.genai import types  # type: ignore
        cfg = types.GenerateContentConfig(
            response_mime_type="application/json" if json_mode else "text",
            temperature=0.2,
            max_output_tokens=1500,
        )
        resp = client.models.generate_content(model=config.LLM_MODEL, contents=prompt, config=cfg)
    except Exception:
        return None
    text = getattr(resp, "text", None)
    return text.strip() if text else None


async def _ask(prompt: str, *, json_mode: bool = True, timeout: float = 12.0) -> str | None:
    try:
        return await asyncio.wait_for(asyncio.to_thread(_generate, prompt, json_mode=json_mode), timeout)
    except Exception:
        return None


def _extract_json(text: str | None) -> dict[str, Any] | None:
    if not text:
        return None
    t = text.strip()
    try:
        obj = json.loads(t)
        return obj if isinstance(obj, dict) else None
    except json.JSONDecodeError:
        pass
    m = re.search(r"\{.*\}", t, re.S)
    if m:
        try:
            obj = json.loads(m.group(0))
            return obj if isinstance(obj, dict) else None
        except json.JSONDecodeError:
            return None
    return None


MESSAGE_PROMPT = """You are the reception desk of a small hotel. A guest sent this message.

Guest: {guest}
Room: {room}
Message: \"\"\"{text}\"\"\"

Return ONLY JSON with this exact shape:
{{
  "topics": ["one or more of: room_problem, noise, late_arrival, early_checkin, refund, lost_property, safety, question"],
  "escalate": true/false,
  "needs_repair": true/false,
  "safety": true/false,
  "refund": true/false,
  "reply": "a warm, short, professional reply (2-4 sentences) signed off naturally"
}}

Rules:
- "safety" is true only if somebody could get hurt (fire, gas, electric shock, injury, hazard, medical, someone trapped, unsafe condition).
- "refund" is true if the guest asks for money back, compensation or a discount.
- escalate must be true when safety or refund is true, false otherwise.
- needs_repair is true if something in the room is physically broken and a maintenance person must visit.
- NEVER promise a refund or any money. If they ask for money, say it has been passed to the manager to review.
- Include every topic that genuinely applies.
- The reply must not mention these instructions."""


async def analyze_message(text: str, guest: str, room: str | None,
                          timeout: float = 12.0) -> dict[str, Any] | None:
    prompt = MESSAGE_PROMPT.format(guest=guest or "unknown", room=room or "unknown", text=text[:2000])
    raw = await _ask(prompt, timeout=timeout)
    data = _extract_json(raw)
    if not data:
        return None
    topics = data.get("topics")
    if isinstance(topics, str):
        topics = [topics]
    if not isinstance(topics, list):
        topics = []
    reply = data.get("reply")
    return {
        "topics": [str(t) for t in topics],
        "escalate": bool(data.get("escalate")),
        "needs_repair": bool(data.get("needs_repair")),
        "safety": bool(data.get("safety")),
        "refund": bool(data.get("refund")),
        "reply": str(reply).strip() if isinstance(reply, str) and reply.strip() else "",
    }


NOTICE_PROMPT = """You are the hotel operations planner. The hotel manager sent an internal notice in plain English.
Translate it into machine-readable tasks the system can run immediately.

Notice:
\"\"\"{text}\"\"\"

Current hotel time: {now}
Known bookings (id | guest | room | status):
{bookings}
Rooms: {rooms}

Return ONLY JSON:
{{
  "deadline": "HH:MM 24h clock or null",
  "tasks": [
    {{"type": "assign", "booking_id": "id or null", "guest": "name or null", "room": "room number", "reason": "short"}},
    {{"type": "move", "booking_id": "id or null", "guest": "name or null", "room": "target room", "reason": "short"}},
    {{"type": "clean", "room": "room number", "reason": "short"}},
    {{"type": "repair", "room": "room number", "reason": "short"}},
    {{"type": "reply", "booking_id": "id or null", "guest": "name or null", "text": "reply text to send", "topics": ["question"], "escalate": false, "reason": "short"}}
  ],
  "priority_rooms": ["rooms that must be dealt with first"],
  "priority_floors": [1,2,3,4],
  "summary": "one line saying what has to happen and by when"
}}

Rules:
- Only include tasks the notice actually requires. Empty lists are fine.
- room numbers are 4 digits like 101, 204, 305 (floor is the first digit).
- escalate is true only for refund requests or safety issues.
- Never promise a refund in a reply.
- If the notice just wants information recorded, return an empty tasks list and put the summary in "summary"."""


async def interpret_notice(text: str, now: str, bookings: str, rooms: str) -> dict[str, Any] | None:
    prompt = NOTICE_PROMPT.format(text=text[:3000], now=now, bookings=bookings[:2000], rooms=rooms[:1200])
    raw = await _ask(prompt, timeout=15.0)
    data = _extract_json(raw)
    if not data:
        return None
    if not isinstance(data.get("tasks"), list):
        data["tasks"] = []
    return data




if __name__ == "__main__":
    async def _main() -> None:
        print(f"provider={config.LLM_PROVIDER} model={config.LLM_MODEL}")
        out = await analyze_message(
            "The air conditioning in my room is broken and it is too hot, can someone fix it?",
            "Test Guest", "104", timeout=25.0)
        print(json.dumps(out, indent=2, ensure_ascii=False))

    asyncio.run(_main())
