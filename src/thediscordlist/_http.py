"""The one HTTP client every publisher shares.

There is a single client-side suspension rather than one per endpoint, because
the server counts stats and commands against one per-bot budget. Heartbeats have
a limiter of their own, so their 429 leaves it alone, and they bypass it: a
dropped stats post is a stale number, a dropped heartbeat is a false "down" on
the user's public status page.
"""

from __future__ import annotations

import asyncio
import json
import logging
import random
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Literal

import aiohttp

log = logging.getLogger("thediscordlist")

DEFAULT_BASE_URL = "https://thediscordlist.com/api"
TIMEOUT_SECONDS = 10.0
MAX_ATTEMPTS = 3
#: However far out Retry-After or X-RateLimit-Reset points, never go quiet for longer.
MAX_RATE_LIMIT_WAIT = 3600.0
#: When a 429 carries no usable Retry-After.
RATE_LIMIT_DEFAULT = 60.0
RATE_LIMIT_JITTER = 2.0

OutcomeKind = Literal[
    "ok",  # 2xx
    "payload",  # any other 4xx -- the request is wrong; the next tick may carry valid data
    "auth",  # 401 -- fatal, disable everything
    "plan",  # 403 -- Gold gate; reprobe, never disable
    "config",  # 404/409 -- fatal for this publisher
    "throttled",  # 429
    "transient",  # 408, 425, 5xx, connection errors
    "dropped",  # never sent: client-side suspension
]


@dataclass(frozen=True, slots=True)
class Outcome:
    kind: OutcomeKind
    status: int | None = None
    body: Any = None
    retry_after: float = 0.0
    error: BaseException | None = None


def backoff(attempt: int, rand: Callable[[], float] = random.random) -> float:
    """Exponential with full jitter in the upper half, capped at 30s."""
    return min(2.0**attempt, 30.0) * (0.5 + rand() * 0.5)


def _classify(status: int, body: Any, retry_after: float) -> Outcome:
    """Server-side precedence is 404 -> 429 -> 401 -> 422 -> 403/409 -> 200.

    Gates fire *after* validation, so plan state is only inferable from a clean
    payload: a malformed body on a free-tier bot returns 422, not 403.
    """
    if 200 <= status < 300:
        return Outcome("ok", status, body)
    if status == 401:
        return Outcome("auth", 401)
    if status == 403:
        return Outcome("plan", 403)
    # 404 is "unknown id, or the id belongs to a server listing" -- deliberately
    # never "bad token", so probing cannot enumerate. Do not report it as auth.
    if status in (404, 409):
        return Outcome("config", status)
    if status == 429:
        return Outcome("throttled", 429, retry_after=retry_after)
    # Retrying the same request cannot turn any other 4xx into a success.
    if 400 <= status < 500 and status not in (408, 425):
        return Outcome("payload", status, body)
    return Outcome("transient", status, error=RuntimeError(f"TheDiscordList responded {status}."))


def _seconds(value: str | None) -> float:
    try:
        parsed = float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return 0.0
    return parsed if parsed > 0 else 0.0


def _retry_after(headers: Mapping[str, str]) -> float:
    # The reset is an absolute unix time, which a slow host clock would stretch.
    until_reset = _seconds(headers.get("x-ratelimit-reset")) - time.time()
    return _seconds(headers.get("retry-after")) or max(until_reset, 0.0) or RATE_LIMIT_DEFAULT


class ApiClient:
    """Posts JSON to TheDiscordList. Never raises; every failure is an `Outcome`."""

    def __init__(self, token: str, base_url: str, user_agent: str) -> None:
        self._base_url = base_url.rstrip("/")
        self._headers = {"authorization": f"Bearer {token}", "user-agent": user_agent}
        self._session: aiohttp.ClientSession | None = None
        self.closed = False
        # Instance state, never module state: two Autoposters in one process must
        # not share a budget.
        self._rate_limited_until = 0.0
        self._heartbeat_limited_until = 0.0

    async def post(
        self,
        path: str,
        body: Any,
        *,
        heartbeat: bool = False,
        next_tick: float | None = None,
    ) -> Outcome:
        """One request, retrying transient failures and, once the window lifts, a 429.

        `next_tick` is the time until this publisher runs again. If a wait
        would outlast it the attempt is dropped: the next tick carries fresher
        data, and a failed request still burns rate-limit budget.
        """
        outcome = Outcome("dropped")
        for attempt in range(MAX_ATTEMPTS):
            # A request that just waited out the window goes through it, even
            # if the loop wakes a clock tick early.
            outcome = await self._once(
                path, body, heartbeat, ignore_limit=heartbeat or outcome.kind == "throttled"
            )
            if outcome.kind == "transient":
                delay = backoff(attempt)
            elif outcome.kind == "throttled":
                limited_until = (
                    self._heartbeat_limited_until if heartbeat else self._rate_limited_until
                )
                delay = limited_until - time.monotonic()
            else:
                break
            if attempt == MAX_ATTEMPTS - 1 or (next_tick is not None and delay >= next_tick):
                break
            await asyncio.sleep(delay)
        return outcome

    async def _once(self, path: str, body: Any, heartbeat: bool, *, ignore_limit: bool) -> Outcome:
        if self.closed or (not ignore_limit and time.monotonic() < self._rate_limited_until):
            return Outcome("dropped")

        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=TIMEOUT_SECONDS),
                headers=self._headers,
            )

        try:
            async with self._session.post(
                f"{self._base_url}{path}", json=body, allow_redirects=False
            ) as response:
                # Always read the body inside the context manager, or the
                # connection is returned to the pool unread.
                # A proxy's error page need not be UTF-8, and this client never raises.
                text = await response.text(errors="replace")
                status, headers = response.status, response.headers
        except (aiohttp.ClientError, asyncio.TimeoutError, OSError, ValueError) as error:
            return Outcome("transient", error=error)

        try:
            parsed: Any = json.loads(text) if text else None
        except ValueError:
            parsed = text

        outcome = _classify(status, parsed, _retry_after(headers))
        if outcome.kind == "throttled":
            limited_until = (
                time.monotonic()
                + min(outcome.retry_after, MAX_RATE_LIMIT_WAIT)
                + random.uniform(0.0, RATE_LIMIT_JITTER)
            )
            if heartbeat:
                self._heartbeat_limited_until = limited_until
            else:
                self._rate_limited_until = limited_until
        return outcome

    async def close(self) -> None:
        self.closed = True
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None
