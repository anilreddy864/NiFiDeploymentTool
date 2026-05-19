"""Shared HTTP client plumbing for the NiFi + NiFi Registry async clients.

Both clients need exactly the same ``httpx.AsyncClient`` setup (timeouts,
connection limits, TLS verification driven by the target environment) plus a
small retry shim around idempotent reads. Keeping that in one place avoids
drift between the two callers.
"""
from __future__ import annotations

import asyncio
from typing import Awaitable, Callable, TypeVar

import httpx

from app.config import get_settings
from app.models.environment import Environment

T = TypeVar("T")


def build_async_client(env: Environment) -> httpx.AsyncClient:
    """Return an :class:`httpx.AsyncClient` tuned per the global settings.

    * Per-stage timeouts (``connect`` / ``read``) plus an overall budget.
    * Bounded connection pool so a runaway deployment can't exhaust sockets.
    * TLS verification follows the per-environment flag, not the global one —
      different envs may use self-signed certs.
    """
    s = get_settings()
    timeout = httpx.Timeout(
        s.http_timeout,
        connect=s.http_connect_timeout,
        read=s.http_read_timeout,
    )
    limits = httpx.Limits(
        max_connections=s.http_max_connections,
        max_keepalive_connections=s.http_max_keepalive_connections,
    )
    return httpx.AsyncClient(
        timeout=timeout,
        verify=env.verify_ssl,
        limits=limits,
        follow_redirects=True,
    )


# These httpx exceptions indicate a transient network problem worth retrying.
# We deliberately exclude ``HTTPStatusError`` — a 4xx/5xx is the server saying
# "no", not a transport hiccup.
_RETRYABLE_EXCS: tuple[type[BaseException], ...] = (
    httpx.ConnectError,
    httpx.ReadTimeout,
    httpx.ConnectTimeout,
    httpx.RemoteProtocolError,
)


async def call_with_retry(fn: Callable[[], Awaitable[T]]) -> T:
    """Call ``fn`` with exponential backoff on transient network failures.

    Only invoke this for **idempotent** operations (GET / HEAD). Writes must
    never be retried automatically — a half-completed POST could create
    duplicate registry versions or runaway update requests.

    The retry count and base backoff are sourced from :class:`Settings`.
    """
    s = get_settings()
    last_exc: BaseException | None = None
    for attempt in range(1, max(1, s.retry_max_attempts) + 1):
        try:
            return await fn()
        except _RETRYABLE_EXCS as exc:
            last_exc = exc
            if attempt >= s.retry_max_attempts:
                break
            await asyncio.sleep(s.retry_backoff_seconds * (2 ** (attempt - 1)))
    assert last_exc is not None  # only reachable after at least one failure
    raise last_exc


def coerce_int(value: object, default: int = 0) -> int:
    """Best-effort ``int(value)`` that never raises.

    NiFi and NiFi Registry are inconsistent about whether numeric fields come
    back as JSON numbers or strings (varies by version + endpoint). This
    helper normalises both into a plain ``int`` so callers can safely do
    ``<``, ``>``, ``max(...)`` etc.
    """
    try:
        return int(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return default
