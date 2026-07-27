"""Unit tests for async Redis Stream AsyncStreamHandler adapter."""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest

from aethon_idempotent_consumer.adapters.async_stream import AsyncStreamHandler
from aethon_idempotent_consumer.context import HandlerContext
from aethon_idempotent_consumer.core import MAX_RETRIES, DLQRequired


# --- Concrete test subclasses ---


class ConcreteAsyncStream(AsyncStreamHandler):
    @property
    def expected_state(self) -> str:
        return "in_progress"

    async def handle(self, ctx: HandlerContext) -> None:
        pass


class FailingAsyncStream(AsyncStreamHandler):
    @property
    def expected_state(self) -> str:
        return "in_progress"

    async def handle(self, ctx: HandlerContext) -> None:
        raise RuntimeError("async stream boom")


# --- Helpers ---


def _async_redis(*, setnx: bool = True, budget: bool = True) -> AsyncMock:
    """Build a mock async Redis client."""
    r = AsyncMock()
    r.set.return_value = setnx
    r.get.return_value = None if budget else str(MAX_RETRIES)
    r.hgetall.return_value = {"state": "in_progress"}
    return r


# --- Constructor validation ---


class TestConstructorValidation:
    def test_rejects_none_redis(self) -> None:
        with pytest.raises(ValueError, match="redis"):
            ConcreteAsyncStream(redis=None, guard_fn=AsyncMock(return_value=True))

    def test_rejects_non_callable_guard(self) -> None:
        with pytest.raises(TypeError, match="guard_fn"):
            ConcreteAsyncStream(redis=AsyncMock(), guard_fn=42)

    def test_rejects_empty_expected_state(self) -> None:
        class BadAsyncStream(AsyncStreamHandler):
            @property
            def expected_state(self) -> str:
                return ""

            async def handle(self, ctx: HandlerContext) -> None:
                pass

        with pytest.raises(ValueError, match="expected_state"):
            BadAsyncStream(redis=AsyncMock(), guard_fn=AsyncMock(return_value=True))

    def test_valid_construction(self) -> None:
        h = ConcreteAsyncStream(
            redis=AsyncMock(), guard_fn=AsyncMock(return_value=True)
        )
        assert h.expected_state == "in_progress"


# --- Process message tests ---


class TestProcessMessage:
    @pytest.mark.asyncio
    async def test_success_returns_true(self) -> None:
        r = _async_redis()
        h = ConcreteAsyncStream(redis=r, guard_fn=AsyncMock(return_value=True))
        result = await h.process_message("DEV-1", "tid", "state:story:DEV-1")
        assert result is True

    @pytest.mark.asyncio
    async def test_dedup_returns_false(self) -> None:
        r = _async_redis(setnx=False)
        h = ConcreteAsyncStream(redis=r, guard_fn=AsyncMock(return_value=True))
        result = await h.process_message("DEV-1", "tid", "state:story:DEV-1")
        assert result is False

    @pytest.mark.asyncio
    async def test_guard_rejection_returns_false(self) -> None:
        r = _async_redis()
        h = ConcreteAsyncStream(redis=r, guard_fn=AsyncMock(return_value=False))
        result = await h.process_message("DEV-1", "tid", "state:story:DEV-1")
        assert result is False

    @pytest.mark.asyncio
    async def test_budget_exhausted_raises_dlq(self) -> None:
        r = _async_redis(budget=False)
        h = ConcreteAsyncStream(redis=r, guard_fn=AsyncMock(return_value=True))
        with pytest.raises(DLQRequired, match="budget exhausted"):
            await h.process_message("DEV-1", "tid", "state:story:DEV-1")

    @pytest.mark.asyncio
    async def test_happy_path_correct_handler_context(self) -> None:
        r = _async_redis()
        r.hgetall.return_value = {"state": "in_progress", "mr_iid": "42"}

        class Recorder(AsyncStreamHandler):
            ctx: HandlerContext | None = None

            @property
            def expected_state(self) -> str:
                return "in_progress"

            async def handle(self, ctx: HandlerContext) -> None:
                Recorder.ctx = ctx

        h = Recorder(redis=r, guard_fn=AsyncMock(return_value=True))
        result = await h.process_message("DEV-1", "tid", "state:story:DEV-1")
        assert result is True
        assert Recorder.ctx is not None
        assert Recorder.ctx.story_id == "DEV-1"
        assert Recorder.ctx.trace_id == "tid"
        assert Recorder.ctx.snapshot["state"] == "in_progress"
        assert Recorder.ctx.snapshot["mr_iid"] == "42"


# --- Failure handling tests ---


class TestFailureHandling:
    @pytest.mark.asyncio
    async def test_handler_failure_under_max_raises_original(self) -> None:
        r = _async_redis()
        r.eval.return_value = 1
        h = FailingAsyncStream(redis=r, guard_fn=AsyncMock(return_value=True))
        with pytest.raises(RuntimeError, match="async stream boom"):
            await h.process_message("DEV-1", "tid", "state:story:DEV-1")

    @pytest.mark.asyncio
    async def test_handler_failure_at_max_raises_dlq(self) -> None:
        r = _async_redis()
        r.eval.return_value = MAX_RETRIES
        h = FailingAsyncStream(redis=r, guard_fn=AsyncMock(return_value=True))
        with pytest.raises(DLQRequired, match="Max retries"):
            await h.process_message("DEV-1", "tid", "state:story:DEV-1")

    @pytest.mark.asyncio
    async def test_cleanup_failure_raises_dlq(self) -> None:
        r = _async_redis()
        r.eval.side_effect = RuntimeError("Lua broken")
        h = FailingAsyncStream(redis=r, guard_fn=AsyncMock(return_value=True))
        with pytest.raises(DLQRequired, match="Lua cleanup failed"):
            await h.process_message("DEV-1", "tid", "state:story:DEV-1")

    @pytest.mark.asyncio
    async def test_on_failure_called(self) -> None:
        r = _async_redis()
        r.eval.return_value = 1
        h = FailingAsyncStream(redis=r, guard_fn=AsyncMock(return_value=True))
        h.on_failure = MagicMock()
        with pytest.raises(RuntimeError):
            await h.process_message("DEV-1", "tid", "state:story:DEV-1")
        h.on_failure.assert_called_once()
        args = h.on_failure.call_args[0]
        assert args[0] == "DEV-1"
        assert args[1] == "tid"
        assert isinstance(args[2], RuntimeError)


# --- Event kwarg tests ---


class TestEventKwarg:
    """event kwarg populates ctx.message."""

    @pytest.mark.asyncio
    async def test_event_none_by_default(self) -> None:
        r = _async_redis()

        class Recorder(AsyncStreamHandler):
            ctx: HandlerContext | None = None

            @property
            def expected_state(self) -> str:
                return "in_progress"

            async def handle(self, ctx: HandlerContext) -> None:
                Recorder.ctx = ctx

        h = Recorder(redis=r, guard_fn=AsyncMock(return_value=True))
        await h.process_message("DEV-1", "tid", "state:story:DEV-1")
        assert Recorder.ctx is not None
        assert Recorder.ctx.message is None

    @pytest.mark.asyncio
    async def test_event_passed_as_ctx_message(self) -> None:
        r = _async_redis()
        event = {"step": "lint", "working_dir": "/tmp", "sha": "abc123"}

        class Recorder(AsyncStreamHandler):
            ctx: HandlerContext | None = None

            @property
            def expected_state(self) -> str:
                return "in_progress"

            async def handle(self, ctx: HandlerContext) -> None:
                Recorder.ctx = ctx

        h = Recorder(redis=r, guard_fn=AsyncMock(return_value=True))
        await h.process_message("DEV-1", "tid", "state:story:DEV-1", event=event)
        assert Recorder.ctx is not None
        assert Recorder.ctx.message is event
        assert Recorder.ctx.message["step"] == "lint"

    @pytest.mark.asyncio
    async def test_ctx_has_redis(self) -> None:
        r = _async_redis()

        class Recorder(AsyncStreamHandler):
            ctx: HandlerContext | None = None

            @property
            def expected_state(self) -> str:
                return "in_progress"

            async def handle(self, ctx: HandlerContext) -> None:
                Recorder.ctx = ctx

        h = Recorder(redis=r, guard_fn=AsyncMock(return_value=True))
        await h.process_message("DEV-1", "tid", "state:story:DEV-1")
        assert Recorder.ctx is not None
        assert Recorder.ctx.redis is r
