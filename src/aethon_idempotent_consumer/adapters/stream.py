"""Redis Stream transport adapter — StreamHandler ABC.

Same gate as MessageHandler but for Redis Streams. Returns True/False
instead of ACK/NACK. Raises DLQRequired on cleanup failure so the
caller can XACK + route to a dead-letter stream.

See: HANDOFF-02, ADR-059.
"""

from __future__ import annotations

import abc
import logging
from collections.abc import Callable
from typing import Any

from aethon_idempotent_consumer.context import HandlerContext
from aethon_idempotent_consumer.core import (
    MAX_RETRIES,
    DLQRequired,
    check_retry_budget,
    cleanup_and_increment,
    idempotent_consumer,
)

logger = logging.getLogger(__name__)


class StreamHandler(abc.ABC):
    """ABC for Redis Stream handlers with idempotency enforcement.

    Subclasses must implement:
    - expected_state: the state pre-condition for the guard
    - handle(ctx): business logic receiving HandlerContext

    Constructor validates all injected dependencies.
    """

    def __init__(self, redis: Any, guard_fn: Callable[[str], bool]) -> None:
        """Initialize with injected dependencies.

        Args:
            redis: Redis client (decode_responses=True required).
            guard_fn: callable(story_id) -> truthy if state pre-condition met.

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
    def handle(self, ctx: HandlerContext) -> None:
        """Business logic — called only after all gates pass."""

    def on_failure(self, story_id: str, trace_id: str, error: Exception) -> None:
        """Hook for logging on failure. Cannot influence retry/DLQ decision."""
        logger.warning(
            "Handler failure for %s/%s: %s", story_id, trace_id, error
        )

    def process_message(
        self,
        story_id: str,
        trace_id: str,
        hash_key: str,
        *,
        event: dict | None = None,
    ) -> bool:
        """Full gate + handle cycle for Redis Streams.

        Args:
            story_id: story identifier from stream entry.
            trace_id: trace identifier from stream entry.
            hash_key: Redis hash key for state snapshot.
            event: optional stream event dict. When provided, passed as
                ctx.message so handlers can access event-specific fields
                (e.g. step, working_dir, sha for runner events).

        Returns:
            True if message was processed successfully.
            False if message was skipped (dedup or guard rejection).

        Raises:
            DLQRequired: if retry budget exhausted or cleanup failed.
                Caller must XACK + route to dead-letter stream.
        """
        # Retry budget check
        if not check_retry_budget(self._redis, story_id, trace_id):
            raise DLQRequired(
                f"Retry budget exhausted for {story_id}/{trace_id}"
            )

        # Gate: dedup -> guard -> snapshot
        passed, snapshot = idempotent_consumer(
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
            self.handle(ctx)
            return True
        except Exception as exc:
            self.on_failure(story_id, trace_id, exc)
            try:
                count = cleanup_and_increment(self._redis, story_id, trace_id)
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
