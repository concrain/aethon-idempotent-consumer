"""Async RabbitMQ transport adapter — AsyncMessageHandler ABC.

For aio_pika consumers. The sync MessageHandler in rmq.py is for pika —
it stays untouched. This is a NEW class in a NEW file (HANDOFF-02a, R4 Gap 25).

__call__ is async to match aio_pika's consumer loop. handle() is async
to support async with (WorkerHeartbeat) and await (downstream publish).

See: HANDOFF-02a, ADR-059.
"""

from __future__ import annotations

import abc
import json
import logging
from typing import TYPE_CHECKING, Any

from aethon_idempotent_consumer.context import HandlerContext
from aethon_idempotent_consumer.core import (
    MAX_RETRIES,
    check_retry_budget,
    cleanup_and_increment,
    idempotent_consumer,
)

if TYPE_CHECKING:
    from collections.abc import Callable

logger = logging.getLogger(__name__)

# Optional OTel imports — gracefully degrade when not installed.
# Module-level defaults so pyright doesn't report "possibly unbound".
otel_context: Any = None
otel_extract: Any = None
_HAS_OTEL = False

try:
    from opentelemetry import context as otel_context  # type: ignore[no-redef]
    from opentelemetry.propagate import extract as otel_extract  # type: ignore[no-redef]

    _HAS_OTEL = True
except ImportError:
    pass


class AsyncMessageHandler(abc.ABC):
    """ABC for aio_pika message handlers with idempotency enforcement.

    Subclasses must implement:
    - expected_state: the state pre-condition for the guard
    - handle(ctx): async business logic receiving HandlerContext

    The __call__ Template Method runs the full gate before handle().
    No handler can skip the guard.
    """

    def __init__(
        self,
        *,
        redis: Any,
        guard_fn: Callable[[str], bool],
    ) -> None:
        """Initialize with injected dependencies.

        Args:
            redis: Redis client (decode_responses=True required).
            guard_fn: callable(story_id) -> bool. Single-arg — expected_state
                is baked in via partial application at the call site.

        Raises:
            TypeError: if redis is None or guard_fn is not callable,
                or expected_state is empty.
        """
        if redis is None:
            raise TypeError(
                f"{type(self).__name__}: redis must not be None"
            )
        if not callable(guard_fn):
            raise TypeError(
                f"{type(self).__name__}: guard_fn must be callable, "
                f"got {type(guard_fn).__name__}"
            )
        es = self.expected_state
        if not isinstance(es, str) or not es.strip():
            raise TypeError(
                f"{type(self).__name__}.expected_state must return "
                f"non-empty string, got {es!r}"
            )
        self._redis = redis
        self._guard_fn = guard_fn

    @property
    @abc.abstractmethod
    def expected_state(self) -> str:
        """MUST return non-empty string — TypeError at instantiation."""

    @abc.abstractmethod
    async def handle(self, ctx: HandlerContext) -> None:
        """Async business logic — called only after all gates pass.

        Handlers may use async with (WorkerHeartbeat) and await
        (downstream publish). Sync Redis calls (execute_transition)
        are safe from async — sub-ms.
        """

    def on_failure(
        self, story_id: str, trace_id: str, error: Exception
    ) -> None:
        """Logging-only hook. Cannot influence retry/DLQ behavior.

        Uses raw strings (not HandlerContext) so it can fire even
        when ctx was never built (e.g. idempotent_consumer raised).
        """
        logger.warning(
            "Handler failure for %s/%s: %s", story_id, trace_id, error
        )

    async def __call__(self, message: Any) -> None:
        """Template Method — do not override.

        Async to match aio_pika consumer loop. Runs the full gate
        (parse -> trace_id check -> retry budget -> dedup -> guard ->
        snapshot) before calling handle().

        Args:
            message: aio_pika AbstractIncomingMessage.
        """
        # --- OTel context propagation ---
        _otel_token = None
        if _HAS_OTEL and hasattr(message, "headers") and message.headers:
            carrier = dict(message.headers)
            parent_ctx = otel_extract(carrier)
            _otel_token = otel_context.attach(parent_ctx)

        try:
            await self._process(message)
        finally:
            if _otel_token is not None:
                otel_context.detach(_otel_token)

    async def _process(self, message: Any) -> None:
        """Internal processing — separated for OTel cleanup."""
        # --- Parse body ---
        try:
            body = json.loads(message.body)
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            logger.error("Failed to parse message body: %s", e)
            await message.ack()
            return

        trace_id = body.get("trace_id", "")
        # Dual-path story_id extraction during migration (R3 Gap 19):
        # Phase 1 puts story_id at top level, existing messages nest
        # under payload.story_id.
        story_id = (
            body.get("story_id")
            or body.get("payload", {}).get("story_id", "")
        )

        # --- Empty trace_id rejection (R5 Gap 36 / DEV-406) ---
        # Without this check, empty trace_id skips retry budget but
        # idempotent_consumer() raises ValueError -> nack(requeue=True)
        # -> infinite requeue loop. MUST NOT regress.
        if not trace_id or trace_id == "no-trace-id":
            logger.error(
                "Missing or invalid trace_id — DLQ",
                extra={"story_id": story_id},
            )
            await message.nack(requeue=False)
            return

        # --- Retry budget check (sync Redis — sub-ms) ---
        if not check_retry_budget(self._redis, story_id, trace_id):
            logger.warning(
                "Retry budget exhausted for %s/%s — DLQ",
                story_id, trace_id,
            )
            await message.nack(requeue=False)
            return

        # --- Core gate (sync Redis) ---
        hash_key = f"state:story:{story_id}"
        passed, snapshot = idempotent_consumer(
            redis=self._redis,
            story_id=story_id,
            trace_id=trace_id,
            guard_fn=self._guard_fn,
            hash_key=hash_key,
        )

        if not passed:
            await message.ack()  # duplicate or guard failed — skip
            return

        assert snapshot is not None  # narrowing: passed=True guarantees snapshot

        ctx = HandlerContext(
            trace_id=trace_id,
            story_id=story_id,
            snapshot=snapshot,
            redis=self._redis,
            message=body,
        )

        try:
            await self.handle(ctx)
            await message.ack()
        except Exception as exc:
            self.on_failure(story_id, trace_id, exc)
            try:
                count = cleanup_and_increment(
                    self._redis, story_id, trace_id
                )
                if count >= MAX_RETRIES:
                    await message.nack(requeue=False)
                else:
                    await message.nack(requeue=True)
            except Exception:
                await message.nack(requeue=False)  # DLQ
            raise
