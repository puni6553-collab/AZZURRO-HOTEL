"""Async hotel API client with a polite rate limiter (max 5 requests/second)."""
from __future__ import annotations

import asyncio
import json
import time
from typing import Any

import httpx

if __package__:
    from . import config
else:                       # python api.py
    import config


class DayFinished(Exception):
    """The hotel day is over (HTTP 410)."""


class DayNotStarted(Exception):
    """No hotel day is running yet."""


class AuthError(Exception):
    """Bad or missing API key (HTTP 401)."""


class RateLimiter:
    """Token bucket: allows up to `rate` requests/second with a small burst."""

    def __init__(self, rate: float = config.API_RATE_PER_SEC, capacity: int = config.API_BURST):
        self.rate = rate
        self.capacity = float(capacity)
        self.tokens = float(capacity)
        self.updated = time.monotonic()
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        while True:
            async with self._lock:
                now = time.monotonic()
                self.tokens = min(self.capacity, self.tokens + (now - self.updated) * self.rate)
                self.updated = now
                if self.tokens >= 1:
                    self.tokens -= 1
                    return
                wait = (1 - self.tokens) / self.rate
            await asyncio.sleep(wait)


class HotelAPI:
    def __init__(self, base_url: str = config.BASE_URL, key: str = config.HOTEL_API_KEY):
        self.base_url = base_url.rstrip("/")
        self.key = key
        self.limiter = RateLimiter()
        self.client = httpx.AsyncClient(
            base_url=self.base_url,
            headers={"Authorization": f"Bearer {self.key}", "Content-Type": "application/json"},
            timeout=httpx.Timeout(20.0, connect=10.0),
        )
        self.requests_made = 0

    async def close(self) -> None:
        await self.client.aclose()

    async def _request(self, method: str, path: str, *, json_body: dict | None = None,
                       retries: int = 4) -> dict[str, Any]:
        last_err: Exception | None = None
        for attempt in range(retries):
            await self.limiter.acquire()
            try:
                resp = await self.client.request(method, path, json=json_body)
            except httpx.HTTPError as exc:
                last_err = exc
                await asyncio.sleep(0.4 * (attempt + 1))
                continue

            self.requests_made += 1
            body = resp.text

            if resp.status_code == 401:
                raise AuthError("Hotel API key is missing or wrong")
            if resp.status_code == 410:
                try:
                    msg = json.loads(body).get("error", "")
                except Exception:
                    msg = body
                if "over" in msg.lower():
                    raise DayFinished(msg)
                raise DayNotStarted(msg)
            if resp.status_code == 429:
                await asyncio.sleep(min(2.0, 0.5 * (attempt + 1)))
                continue
            if resp.status_code >= 500:
                last_err = RuntimeError(f"{resp.status_code}: {body[:200]}")
                await asyncio.sleep(0.5 * (attempt + 1))
                continue
            if resp.status_code >= 400:
                raise RuntimeError(f"{method} {path} -> {resp.status_code}: {body[:300]}")

            try:
                return json.loads(body) if body else {}
            except json.JSONDecodeError:
                return {"raw": body}

        raise last_err or RuntimeError("request failed")

    # ---- reads -------------------------------------------------------
    async def status(self) -> dict[str, Any]:
        return await self._request("GET", "/status")

    async def rooms(self) -> dict[str, Any]:
        return await self._request("GET", "/rooms")

    async def bookings(self) -> dict[str, Any]:
        return await self._request("GET", "/bookings")

    async def events(self, after: int = 0) -> dict[str, Any]:
        return await self._request("GET", f"/events?after={int(after)}")

    # ---- writes ------------------------------------------------------
    async def assign(self, booking_id: str, room: str) -> dict[str, Any]:
        return await self._request("POST", "/assign", json_body={"booking_id": booking_id, "room": room})

    async def clean(self, room: str) -> dict[str, Any]:
        return await self._request("POST", "/clean", json_body={"room": room})

    async def repair(self, room: str) -> dict[str, Any]:
        return await self._request("POST", "/repair", json_body={"room": room})

    async def reply(self, message_id: str, text: str, topics: list[str], escalate: bool) -> dict[str, Any]:
        return await self._request(
            "POST", "/reply",
            json_body={"message_id": message_id, "text": text, "topics": topics, "escalate": bool(escalate)},
        )




if __name__ == "__main__":
    async def _main() -> None:
        api = HotelAPI()
        try:
            print(json.dumps(await api.status(), indent=2, ensure_ascii=False))
        finally:
            await api.close()

    asyncio.run(_main())
