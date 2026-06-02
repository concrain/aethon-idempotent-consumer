"""Unit tests for Redis Stream StreamHandler adapter."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from aethon_idempotent_consumer.adapters.stream import StreamHandler
from aethon_idempotent_consumer.context import HandlerContext
from aethon_idempotent_consumer.core import MAX_RETRIES, DLQRequired


class ConcreteStream(StreamHandler):
    @property
    def expected_state(self) -> str:
        return "in_progress"

    def handle(self, ctx: HandlerContext) -> None:
        pass


class FailingStream(StreamHandler):
    @property
    def expected_state(self) -> str:
        return "in_progress"

    def handle(self, ctx: HandlerContext) -> None:
        raise RuntimeError("stream boom")


class TestConstructorValidation:
    def test_rejects_none_redis(self) -> None:
        with pytest.raises(ValueError, match="redis"):
            ConcreteStream(redis=None, guard_fn=lambda s: True)

    def test_rejects_non_callable_guard(self) -> None:
        with pytest.raises(TypeError, match="guard_fn"):
            ConcreteStream(redis=MagicMock(), guard_fn=42)

    def test_valid_construction(self) -> None:
        h = ConcreteStream(redis=MagicMock(), guard_fn=lambda s: True)
        assert h.expected_state == "in_progress"


class TestProcessMessage:
    def _redis(self, *, setnx: bool = True, budget: bool = True) -> MagicMock:
        r = MagicMock()
        r.set.return_value = setnx
        r.get.return_value = None if budget else str(MAX_RETRIES)
        r.hgetall.return_value = {"state": "in_progress"}
        return r

    def test_success_returns_true(self) -> None:
        r = self._redis()
        h = ConcreteStream(redis=r, guard_fn=lambda s: True)
        assert h.process_message("DEV-1", "tid", "state:story:DEV-1") is True

    def test_dedup_returns_false(self) -> None:
        r = self._redis(setnx=False)
        h = ConcreteStream(redis=r, guard_fn=lambda s: True)
        assert h.process_message("DEV-1", "tid", "state:story:DEV-1") is False

    def test_budget_exhausted_raises_dlq(self) -> None:
        r = self._redis(budget=False)
        h = ConcreteStream(redis=r, guard_fn=lambda s: True)
        with pytest.raises(DLQRequired, match="budget exhausted"):
            h.process_message("DEV-1", "tid", "state:story:DEV-1")

    def test_handler_failure_under_max_raises_original(self) -> None:
        r = self._redis()
        r.eval.return_value = 1
        h = FailingStream(redis=r, guard_fn=lambda s: True)
        with pytest.raises(RuntimeError, match="stream boom"):
            h.process_message("DEV-1", "tid", "state:story:DEV-1")

    def test_handler_failure_at_max_raises_dlq(self) -> None:
        r = self._redis()
        r.eval.return_value = MAX_RETRIES
        h = FailingStream(redis=r, guard_fn=lambda s: True)
        with pytest.raises(DLQRequired, match="Max retries"):
            h.process_message("DEV-1", "tid", "state:story:DEV-1")

    def test_cleanup_failure_raises_dlq(self) -> None:
        r = self._redis()
        r.eval.side_effect = RuntimeError("Lua broken")
        h = FailingStream(redis=r, guard_fn=lambda s: True)
        with pytest.raises(DLQRequired, match="Lua cleanup failed"):
            h.process_message("DEV-1", "tid", "state:story:DEV-1")

    def test_on_failure_called(self) -> None:
        r = self._redis()
        r.eval.return_value = 1
        h = FailingStream(redis=r, guard_fn=lambda s: True)
        h.on_failure = MagicMock()
        with pytest.raises(RuntimeError):
            h.process_message("DEV-1", "tid", "state:story:DEV-1")
        h.on_failure.assert_called_once()


class TestEventKwarg:
    """v0.2.0: event kwarg populates ctx.message."""

    def _redis(self) -> MagicMock:
        r = MagicMock()
        r.set.return_value = True
        r.get.return_value = None
        r.hgetall.return_value = {"state": "in_progress"}
        return r

    def test_event_none_by_default(self) -> None:
        r = self._redis()

        class Recorder(StreamHandler):
            ctx: HandlerContext | None = None

            @property
            def expected_state(self) -> str:
                return "in_progress"

            def handle(self, ctx: HandlerContext) -> None:
                Recorder.ctx = ctx

        h = Recorder(redis=r, guard_fn=lambda s: True)
        h.process_message("DEV-1", "tid", "state:story:DEV-1")
        assert Recorder.ctx is not None
        assert Recorder.ctx.message is None

    def test_event_passed_as_ctx_message(self) -> None:
        r = self._redis()
        event = {"step": "lint", "working_dir": "/tmp", "sha": "abc123"}

        class Recorder(StreamHandler):
            ctx: HandlerContext | None = None

            @property
            def expected_state(self) -> str:
                return "in_progress"

            def handle(self, ctx: HandlerContext) -> None:
                Recorder.ctx = ctx

        h = Recorder(redis=r, guard_fn=lambda s: True)
        h.process_message("DEV-1", "tid", "state:story:DEV-1", event=event)
        assert Recorder.ctx is not None
        assert Recorder.ctx.message is event
        assert Recorder.ctx.message["step"] == "lint"

    def test_ctx_has_redis(self) -> None:
        r = self._redis()

        class Recorder(StreamHandler):
            ctx: HandlerContext | None = None

            @property
            def expected_state(self) -> str:
                return "in_progress"

            def handle(self, ctx: HandlerContext) -> None:
                Recorder.ctx = ctx

        h = Recorder(redis=r, guard_fn=lambda s: True)
        h.process_message("DEV-1", "tid", "state:story:DEV-1")
        assert Recorder.ctx is not None
        assert Recorder.ctx.redis is r
