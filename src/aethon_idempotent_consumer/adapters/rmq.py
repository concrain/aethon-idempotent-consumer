"""RabbitMQ transport adapter — MessageHandler ABC.

Subclasses implement `handle(ctx)` with business logic. The ABC enforces
the full idempotency gate (retry budget -> dedup -> guard -> snapshot)
before any handler code runs.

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


class MessageHandler(abc.ABC):
    """ABC for RabbitMQ message handlers with idempotency enforcement.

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
        channel: Any,
        delivery_tag: int,
    ) -> None:
        """Full gate + handle + ack/nack cycle.

        Args:
            story_id: story identifier from message body.
            trace_id: trace identifier from message body.
            hash_key: Redis hash key for state snapshot.
            channel: RabbitMQ channel for ack/nack.
            delivery_tag: RabbitMQ delivery tag.

        On success: ACK.
        On gate rejection: ACK (already processed or wrong state).
        On retry budget exhausted: NACK without requeue (-> DLQ).
        On handler failure: cleanup + NACK with requeue + raise.
        On cleanup failure: NACK without requeue (-> DLQ) + raise.
        """
        # Retry budget check (before any gate)
        if not check_retry_budget(self._redis, story_id, trace_id):
            logger.warning(
                "Retry budget exhausted for %s/%s — routing to DLQ",
                story_id, trace_id,
            )
            channel.basic_nack(delivery_tag=delivery_tag, requeue=False)
            return

        # Gate: dedup -> guard -> snapshot
        passed, snapshot = idempotent_consumer(
            redis=self._redis,
            story_id=story_id,
            trace_id=trace_id,
            guard_fn=self._guard_fn,
            hash_key=hash_key,
        )

        if not passed:
            channel.basic_ack(delivery_tag=delivery_tag)
            return

        assert snapshot is not None  # narrowing: passed=True guarantees snapshot

        # Handler
        ctx = HandlerContext(
            story_id=story_id,
            trace_id=trace_id,
            snapshot=snapshot,
            redis=self._redis,
            message=None,
        )
        try:
            self.handle(ctx)
            channel.basic_ack(delivery_tag=delivery_tag)
        except Exception as exc:
            self.on_failure(story_id, trace_id, exc)
            try:
                count = cleanup_and_increment(self._redis, story_id, trace_id)
                if count >= MAX_RETRIES:
                    channel.basic_nack(
                        delivery_tag=delivery_tag, requeue=False
                    )
                else:
                    channel.basic_nack(
                        delivery_tag=delivery_tag, requeue=True
                    )
            except DLQRequired:
                channel.basic_nack(delivery_tag=delivery_tag, requeue=False)
            raise
