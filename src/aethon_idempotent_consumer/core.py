"""Consume-side idempotency gate: dedup -> guard -> snapshot.

The gate function enforces a strict sequence that no handler can skip:
1. VALIDATE — isinstance checks on trace_id and story_id
2. DEDUP — SETNX with story-scoped key, 7-day TTL
3. GUARD — injected guard_fn callable (state pre-condition)
4. SNAPSHOT — hgetall frozen via MappingProxyType

On failure: atomic Lua script cleans dedup key + increments retry counter.

See: HANDOFF-02, ADR-059.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from types import MappingProxyType
from typing import Any

MAX_RETRIES = 3

_DEDUP_TTL = 7 * 24 * 3600  # 7 days in seconds

# Atomic Lua: DEL dedup key + INCR retry counter + set EXPIRE on retry key.
# Keys: [1] = dedup key, [2] = retry key
# Args: [1] = TTL for retry key
_CLEANUP_LUA = """
redis.call('DEL', KEYS[1])
local count = redis.call('INCR', KEYS[2])
redis.call('EXPIRE', KEYS[2], ARGV[1])
return count
"""


class DLQRequired(Exception):
    """Raised when a message must be routed to the dead-letter queue.

    Distinct from returning False (skip/retry). DLQRequired means the
    cleanup itself failed — retrying won't help.
    """


def _dedup_key(story_id: str, trace_id: str) -> str:
    """Story-scoped dedup key with hash tag for cluster slot."""
    return f"session:seen:{{{story_id}}}:{trace_id}"


def _retry_key(story_id: str, trace_id: str) -> str:
    """Story-scoped retry counter with hash tag for cluster slot."""
    return f"session:retry:{{{story_id}}}:{trace_id}"


def check_retry_budget(
    redis: Any,
    story_id: str,
    trace_id: str,
) -> bool:
    """Return True if retry budget remains (count < MAX_RETRIES).

    Args:
        redis: Redis client (decode_responses=True).
        story_id: story identifier.
        trace_id: message trace identifier.

    Returns:
        True if retries remain, False if budget exhausted.
    """
    key = _retry_key(story_id, trace_id)
    count = redis.get(key)
    if count is None:
        return True
    return int(count) < MAX_RETRIES


def cleanup_and_increment(
    redis: Any,
    story_id: str,
    trace_id: str,
) -> int:
    """Atomically delete dedup key and increment retry counter.

    Returns the new retry count. Raises DLQRequired if Lua eval fails.
    """
    dk = _dedup_key(story_id, trace_id)
    rk = _retry_key(story_id, trace_id)
    try:
        return redis.eval(_CLEANUP_LUA, 2, dk, rk, _DEDUP_TTL)
    except Exception as exc:
        raise DLQRequired(
            f"Lua cleanup failed for {story_id}/{trace_id}: {exc}"
        ) from exc


def idempotent_consumer(
    redis: Any,
    story_id: str,
    trace_id: str,
    guard_fn: Callable[[str], bool],
    hash_key: str,
) -> tuple[bool, MappingProxyType | None]:
    """Execute the dedup -> guard -> snapshot gate.

    Args:
        redis: Redis client (decode_responses=True required).
        story_id: story identifier (non-empty string).
        trace_id: message trace identifier (non-empty string).
        guard_fn: callable returning truthy on success. Receives story_id.
        hash_key: Redis hash key to snapshot (e.g. "state:story:DEV-1").

    Returns:
        (True, snapshot) if all gates passed — handler should proceed.
        (False, None) if dedup or guard rejected — message already processed
            or state pre-condition not met.

    Raises:
        TypeError: if inputs fail isinstance checks.
        ValueError: if story_id or trace_id are empty.
    """
    # Step 0: VALIDATE
    if not isinstance(story_id, str):
        raise TypeError(f"story_id must be str, got {type(story_id).__name__}")
    if not isinstance(trace_id, str):
        raise TypeError(f"trace_id must be str, got {type(trace_id).__name__}")
    if not story_id:
        raise ValueError("story_id must not be empty")
    if not trace_id:
        raise ValueError("trace_id must not be empty")

    # Step 1: DEDUP — SETNX with TTL
    dk = _dedup_key(story_id, trace_id)
    if not redis.set(dk, "1", nx=True, ex=_DEDUP_TTL):
        return (False, None)  # Already processed

    # Step 2: GUARD — injected callable
    passed = guard_fn(story_id)
    if not passed:
        return (False, None)  # State pre-condition not met

    # Step 3: SNAPSHOT — frozen hash
    raw = redis.hgetall(hash_key)
    snapshot = MappingProxyType(raw if raw else {})

    return (True, snapshot)


# ── Async equivalents ──
# Additive: sync functions above are untouched. These use await for
# async Redis clients (e.g. redis.asyncio.Redis). guard_fn is
# Callable[[str], Awaitable[bool]] — always async.


async def async_check_retry_budget(
    redis: Any,
    story_id: str,
    trace_id: str,
) -> bool:
    """Return True if retry budget remains (count < MAX_RETRIES).

    Async equivalent of check_retry_budget. Uses ``await redis.get()``.

    Args:
        redis: Async Redis client (decode_responses=True).
        story_id: story identifier.
        trace_id: message trace identifier.

    Returns:
        True if retries remain, False if budget exhausted.
    """
    key = _retry_key(story_id, trace_id)
    count = await redis.get(key)
    if count is None:
        return True
    return int(count) < MAX_RETRIES


async def async_cleanup_and_increment(
    redis: Any,
    story_id: str,
    trace_id: str,
) -> int:
    """Atomically delete dedup key and increment retry counter.

    Async equivalent of cleanup_and_increment. Uses ``await redis.eval()``.
    Returns the new retry count. Raises DLQRequired if Lua eval fails.
    """
    dk = _dedup_key(story_id, trace_id)
    rk = _retry_key(story_id, trace_id)
    try:
        return await redis.eval(_CLEANUP_LUA, 2, dk, rk, _DEDUP_TTL)
    except Exception as exc:
        raise DLQRequired(
            f"Lua cleanup failed for {story_id}/{trace_id}: {exc}"
        ) from exc


async def async_idempotent_consumer(
    redis: Any,
    story_id: str,
    trace_id: str,
    guard_fn: Callable[[str], Awaitable[bool]],
    hash_key: str,
) -> tuple[bool, MappingProxyType | None]:
    """Execute the dedup -> guard -> snapshot gate (async).

    Async equivalent of idempotent_consumer. guard_fn must be an async
    callable returning bool.

    Args:
        redis: Async Redis client (decode_responses=True required).
        story_id: story identifier (non-empty string).
        trace_id: message trace identifier (non-empty string).
        guard_fn: async callable returning truthy on success. Receives story_id.
        hash_key: Redis hash key to snapshot (e.g. "state:story:DEV-1").

    Returns:
        (True, snapshot) if all gates passed.
        (False, None) if dedup or guard rejected.

    Raises:
        TypeError: if inputs fail isinstance checks.
        ValueError: if story_id or trace_id are empty.
    """
    # Step 0: VALIDATE
    if not isinstance(story_id, str):
        raise TypeError(f"story_id must be str, got {type(story_id).__name__}")
    if not isinstance(trace_id, str):
        raise TypeError(f"trace_id must be str, got {type(trace_id).__name__}")
    if not story_id:
        raise ValueError("story_id must not be empty")
    if not trace_id:
        raise ValueError("trace_id must not be empty")

    # Step 1: DEDUP — async SETNX with TTL
    dk = _dedup_key(story_id, trace_id)
    if not await redis.set(dk, "1", nx=True, ex=_DEDUP_TTL):
        return (False, None)  # Already processed

    # Step 2: GUARD — async injected callable
    passed = await guard_fn(story_id)
    if not passed:
        return (False, None)  # State pre-condition not met

    # Step 3: SNAPSHOT — frozen hash via async HGETALL
    raw = await redis.hgetall(hash_key)
    snapshot = MappingProxyType(raw if raw else {})

    return (True, snapshot)
