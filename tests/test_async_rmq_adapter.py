"""Unit tests for AsyncMessageHandler (aio_pika adapter)."""

from __future__ import annotations

import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from aethon_idempotent_consumer.adapters.async_rmq import AsyncMessageHandler
from aethon_idempotent_consumer.context import HandlerContext
from aethon_idempotent_consumer.core import MAX_RETRIES

# --- Concrete test subclasses ---


class ConcreteAsync(AsyncMessageHandler):
    @property
    def expected_state(self) -> str:
        return "in_progress"

    async def handle(self, ctx: HandlerContext) -> None:
        pass


class FailingAsync(AsyncMessageHandler):
    @property
    def expected_state(self) -> str:
        return "in_progress"

    async def handle(self, ctx: HandlerContext) -> None:
        raise RuntimeError("async boom")


class RecordingAsync(AsyncMessageHandler):
    """Records the ctx passed to handle for assertion."""

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.last_ctx: HandlerContext | None = None

    @property
    def expected_state(self) -> str:
        return "testing"

    async def handle(self, ctx: HandlerContext) -> None:
        self.last_ctx = ctx


# --- Helpers ---


def _make_message(
    body: dict,
    *,
    headers: dict | None = None,
) -> AsyncMock:
    """Build a mock aio_pika message."""
    msg = AsyncMock()
    msg.body = json.dumps(body).encode()
    msg.headers = headers or {}
    msg.ack = AsyncMock()
    msg.nack = AsyncMock()
    return msg


def _redis(*, setnx: bool = True, budget: bool = True) -> MagicMock:
    r = MagicMock()
    r.set.return_value = setnx
    r.get.return_value = None if budget else str(MAX_RETRIES)
    r.hgetall.return_value = {"state": "in_progress"}
    return r


def _body(
    story_id: str = "DEV-1",
    trace_id: str = "tid-abc",
    *,
    nested: bool = False,
) -> dict:
    if nested:
        return {
            "schema_version": "1",
            "event_type": "test",
            "trace_id": trace_id,
            "payload": {"story_id": story_id},
        }
    return {
        "schema_version": "1",
        "event_type": "test",
        "story_id": story_id,
        "trace_id": trace_id,
    }


# --- Constructor validation ---


class TestConstructorValidation:
    def test_rejects_none_redis(self) -> None:
        with pytest.raises(TypeError, match="redis must not be None"):
            ConcreteAsync(redis=None, guard_fn=lambda s: True)

    def test_rejects_non_callable_guard(self) -> None:
        with pytest.raises(TypeError, match="guard_fn must be callable"):
            ConcreteAsync(redis=MagicMock(), guard_fn=42)

    def test_rejects_empty_expected_state(self) -> None:
        class BadAsync(AsyncMessageHandler):
            @property
            def expected_state(self) -> str:
                return ""

            async def handle(self, ctx: HandlerContext) -> None:
                pass

        with pytest.raises(TypeError, match="expected_state"):
            BadAsync(redis=MagicMock(), guard_fn=lambda s: True)

    def test_valid_construction(self) -> None:
        h = ConcreteAsync(redis=MagicMock(), guard_fn=lambda s: True)
        assert h.expected_state == "in_progress"


# --- __call__ gate tests ---


class TestCallGate:
    @pytest.mark.asyncio
    async def test_success_acks(self) -> None:
        r = _redis()
        h = ConcreteAsync(redis=r, guard_fn=lambda s: True)
        msg = _make_message(_body())
        await h(msg)
        msg.ack.assert_awaited_once()
        msg.nack.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_malformed_json_acks(self) -> None:
        r = _redis()
        h = ConcreteAsync(redis=r, guard_fn=lambda s: True)
        msg = AsyncMock()
        msg.body = b"not json"
        msg.headers = {}
        msg.ack = AsyncMock()
        msg.nack = AsyncMock()
        await h(msg)
        msg.ack.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_empty_trace_id_nacks_no_requeue(self) -> None:
        r = _redis()
        h = ConcreteAsync(redis=r, guard_fn=lambda s: True)
        msg = _make_message(_body(trace_id=""))
        await h(msg)
        msg.nack.assert_awaited_once_with(requeue=False)

    @pytest.mark.asyncio
    async def test_no_trace_id_sentinel_nacks(self) -> None:
        r = _redis()
        h = ConcreteAsync(redis=r, guard_fn=lambda s: True)
        msg = _make_message(_body(trace_id="no-trace-id"))
        await h(msg)
        msg.nack.assert_awaited_once_with(requeue=False)

    @pytest.mark.asyncio
    async def test_budget_exhausted_nacks_no_requeue(self) -> None:
        r = _redis(budget=False)
        h = ConcreteAsync(redis=r, guard_fn=lambda s: True)
        msg = _make_message(_body())
        await h(msg)
        msg.nack.assert_awaited_once_with(requeue=False)

    @pytest.mark.asyncio
    async def test_dedup_rejection_acks(self) -> None:
        r = _redis(setnx=False)
        h = ConcreteAsync(redis=r, guard_fn=lambda s: True)
        msg = _make_message(_body())
        await h(msg)
        msg.ack.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_guard_rejection_acks(self) -> None:
        r = _redis()
        h = ConcreteAsync(redis=r, guard_fn=lambda s: False)
        msg = _make_message(_body())
        await h(msg)
        msg.ack.assert_awaited_once()


# --- story_id extraction ---


class TestStoryIdExtraction:
    @pytest.mark.asyncio
    async def test_top_level_story_id(self) -> None:
        r = _redis()
        h = RecordingAsync(redis=r, guard_fn=lambda s: True)
        msg = _make_message(_body("DEV-42"))
        await h(msg)
        assert h.last_ctx is not None
        assert h.last_ctx.story_id == "DEV-42"

    @pytest.mark.asyncio
    async def test_nested_story_id_fallback(self) -> None:
        r = _redis()
        h = RecordingAsync(redis=r, guard_fn=lambda s: True)
        msg = _make_message(_body("DEV-99", nested=True))
        await h(msg)
        assert h.last_ctx is not None
        assert h.last_ctx.story_id == "DEV-99"


# --- HandlerContext fields ---


class TestHandlerContext:
    @pytest.mark.asyncio
    async def test_ctx_has_redis(self) -> None:
        r = _redis()
        h = RecordingAsync(redis=r, guard_fn=lambda s: True)
        msg = _make_message(_body())
        await h(msg)
        assert h.last_ctx is not None
        assert h.last_ctx.redis is r

    @pytest.mark.asyncio
    async def test_ctx_has_message_body(self) -> None:
        r = _redis()
        h = RecordingAsync(redis=r, guard_fn=lambda s: True)
        body = _body("DEV-5", trace_id="t-123")
        msg = _make_message(body)
        await h(msg)
        assert h.last_ctx is not None
        assert h.last_ctx.message["story_id"] == "DEV-5"
        assert h.last_ctx.message["trace_id"] == "t-123"

    @pytest.mark.asyncio
    async def test_ctx_has_snapshot(self) -> None:
        r = _redis()
        r.hgetall.return_value = {"state": "testing", "mr_iid": "42"}
        h = RecordingAsync(redis=r, guard_fn=lambda s: True)
        msg = _make_message(_body())
        await h(msg)
        assert h.last_ctx is not None
        assert h.last_ctx.snapshot["state"] == "testing"
        assert h.last_ctx.snapshot["mr_iid"] == "42"


# --- Failure handling ---


class TestFailureHandling:
    @pytest.mark.asyncio
    async def test_handler_failure_nacks_with_requeue(self) -> None:
        r = _redis()
        r.eval.return_value = 1  # cleanup ok, under max
        h = FailingAsync(redis=r, guard_fn=lambda s: True)
        msg = _make_message(_body())
        with pytest.raises(RuntimeError, match="async boom"):
            await h(msg)
        msg.nack.assert_awaited_once_with(requeue=True)

    @pytest.mark.asyncio
    async def test_handler_failure_at_max_nacks_no_requeue(self) -> None:
        r = _redis()
        r.eval.return_value = MAX_RETRIES
        h = FailingAsync(redis=r, guard_fn=lambda s: True)
        msg = _make_message(_body())
        with pytest.raises(RuntimeError, match="async boom"):
            await h(msg)
        msg.nack.assert_awaited_once_with(requeue=False)

    @pytest.mark.asyncio
    async def test_cleanup_failure_nacks_no_requeue(self) -> None:
        r = _redis()
        r.eval.side_effect = RuntimeError("Lua broken")
        h = FailingAsync(redis=r, guard_fn=lambda s: True)
        msg = _make_message(_body())
        with pytest.raises(RuntimeError, match="async boom"):
            await h(msg)
        msg.nack.assert_awaited_once_with(requeue=False)

    @pytest.mark.asyncio
    async def test_on_failure_called(self) -> None:
        r = _redis()
        r.eval.return_value = 1
        h = FailingAsync(redis=r, guard_fn=lambda s: True)
        h.on_failure = MagicMock()
        msg = _make_message(_body())
        with pytest.raises(RuntimeError):
            await h(msg)
        args = h.on_failure.call_args[0]
        assert args[0] == "DEV-1"
        assert args[1] == "tid-abc"
        assert isinstance(args[2], RuntimeError)


# --- OTel propagation ---


class TestOtelPropagation:
    @pytest.mark.asyncio
    async def test_otel_attach_called_when_headers_present(self) -> None:
        r = _redis()
        h = ConcreteAsync(redis=r, guard_fn=lambda s: True)
        headers = {"traceparent": "00-abc-def-01"}
        msg = _make_message(_body(), headers=headers)
        with (
            patch(
                "aethon_idempotent_consumer.adapters.async_rmq._HAS_OTEL",
                True,
            ),
            patch(
                "aethon_idempotent_consumer.adapters.async_rmq.otel_extract",
                create=True,
            ) as mock_extract,
            patch(
                "aethon_idempotent_consumer.adapters.async_rmq.otel_context",
                create=True,
            ) as mock_ctx,
        ):
            mock_extract.return_value = "parent-ctx"
            mock_ctx.attach.return_value = "token-123"
            await h(msg)
            mock_extract.assert_called_once_with({"traceparent": "00-abc-def-01"})
            mock_ctx.attach.assert_called_once_with("parent-ctx")
            mock_ctx.detach.assert_called_once_with("token-123")

    @pytest.mark.asyncio
    async def test_otel_skipped_when_not_installed(self) -> None:
        r = _redis()
        h = ConcreteAsync(redis=r, guard_fn=lambda s: True)
        headers = {"traceparent": "00-abc-def-01"}
        msg = _make_message(_body(), headers=headers)
        with patch(
            "aethon_idempotent_consumer.adapters.async_rmq._HAS_OTEL",
            False,
        ):
            await h(msg)
            msg.ack.assert_awaited_once()
