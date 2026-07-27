"""Async Redis Stream transport adapter -- AsyncStreamHandler ABC.

Architecturally distinct from AsyncMessageHandler (async_rmq.py):
- Uses native async Redis (transport is Redis Streams, already async)
- No OTel propagation, no message parsing
- Returns bool (not ACK/NACK)
- guard_fn is Callable[[str], Awaitable[bool]] (async callable)

Same safety envelope as sync StreamHandler but fully async:
retry budget -> dedup (SETNX) -> guard (await guard_fn) ->
snapshot (HGETALL) -> handle -> cleanup on failure.

See: EPIC-PSI-04, ADR-059.
"""

from __future__ import annotations

import abc
import logging
from collections.abc import Awaitable, Callable
from typing import Any

from aethon_idempotent_consumer.context import HandlerContext
from aethon_idempotent_consumer.core import (
    MAX_RETRIES,
    DLQRequired,
    async_check_retry_budget,
    async_cleanup_and_increment,
    async_idempotent_consumer,
)

logger = logging.getLogger(__name__)


class AsyncStreamHandler(abc.ABC):
    """ABC for async Redis Stream handlers with idempotency enforcement.

    Subclasses must implement:
    - expected_state: the state pre-condition for the guard
    - handle(ctx): async business logic receiving HandlerContext

    Constructor uses keyword-only args matching AsyncMessageHandler convention.
    guard_fn must be an async callable (Callable[[str], Awaitable[bool]]).
    """

    def __init__(
        self,
        *,
        redis: Any,
        guard_fn: Callable[[str], Awaitable[bool]],
    ) -> None:
        """Initialize with injected dependencies (keyword-only).

        Args:
            redis: Async Redis client (decode_responses=True required).
            guard_fn: async callable(story_id) -> bool. Single-arg --
                expected_state is baked in via partial application at
                the call site.

        Raises:
            ValueError: if redis is None or expected_state is empty.
            TypeError: if guard_fn is not callable.
        """
        if redis is None:
            raise ValueError("redis client must not be None")
        if not callable(guard_fn):
            raise TypeError(
                f"guard_fn must be callable, got {type(guard_fn).__name__}"
            )
        es = self.expected_state
        if not isinstance(es, str) or not es:
            raise ValueError(
                f"expected_state must be a non-empty string, got {es!r}"
            )
        self._redis = redis
        self._guard_fn = guard_fn

    @property
    @abc.abstractmethod
    def expected_state(self) -> str:
        """The state pre-condition this handler requires."""

    @abc.abstractmethod
    async def handle(self, ctx: HandlerContext) -> None:
        """Async business logic -- called only after all gates pass."""

    def on_failure(self, story_id: str, trace_id: str, error: Exception) -> None:
        """Hook for logging on failure. Cannot influence retry/DLQ decision."""
        logger.warning(
            "Handler failure for %s/%s: %s", story_id, trace_id, error
        )

    async def process_message(
        self,
        story_id: str,
        trace_id: str,
        hash_key: str,
        *,
        event: dict | None = None,
    ) -> bool:
        """Full async gate + handle cycle for Redis Streams.

        Args:
            story_id: story identifier from stream entry.
            trace_id: trace identifier from stream entry.
            hash_key: Redis hash key for state snapshot.
            event: optional stream event dict. When provided, passed as
                ctx.message so handlers can access event-specific fields.

        Returns:
            True if message was processed successfully.
            False if message was skipped (dedup or guard rejection).

        Raises:
            DLQRequired: if retry budget exhausted or cleanup failed.
                Caller must XACK + route to dead-letter stream.
        """
        # Retry budget check
        if not await async_check_retry_budget(self._redis, story_id, trace_id):
            raise DLQRequired(
                f"Retry budget exhausted for {story_id}/{trace_id}"
            )

        # Gate: dedup -> guard -> snapshot
        passed, snapshot = await async_idempotent_consumer(
            redis=self._redis,
            story_id=story_id,
            trace_id=trace_id,
            guard_fn=self._guard_fn,
            hash_key=hash_key,
        )

        if not passed:
            return False

        assert snapshot is not None  # narrowing: passed=True guarantees snapshot

        # Handler
        ctx = HandlerContext(
            story_id=story_id,
            trace_id=trace_id,
            snapshot=snapshot,
            redis=self._redis,
            message=event,
        )
        try:
            await self.handle(ctx)
            return True
        except Exception as exc:
            self.on_failure(story_id, trace_id, exc)
            try:
                count = await async_cleanup_and_increment(
                    self._redis, story_id, trace_id
                )
                if count >= MAX_RETRIES:
                    raise DLQRequired(
                        f"Max retries reached for {story_id}/{trace_id}"
                    ) from exc
            except DLQRequired:
                raise
            except Exception as cleanup_exc:
                raise DLQRequired(
                    f"Cleanup failed for {story_id}/{trace_id}: {cleanup_exc}"
                ) from exc
            raise
