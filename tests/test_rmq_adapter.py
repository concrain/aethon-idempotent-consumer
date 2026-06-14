"""Unit tests for RabbitMQ MessageHandler adapter."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from aethon_idempotent_consumer.adapters.rmq import MessageHandler
from aethon_idempotent_consumer.context import HandlerContext
from aethon_idempotent_consumer.core import MAX_RETRIES


class ConcreteHandler(MessageHandler):
    @property
    def expected_state(self) -> str:
        return "testing"

    def handle(self, ctx: HandlerContext) -> None:
        pass


class RecordingHandler(MessageHandler):
    """Records the ctx passed to handle for assertion."""

    def __init__(self, redis, guard_fn):
        super().__init__(redis, guard_fn)
        self.last_ctx: HandlerContext | None = None

    @property
    def expected_state(self) -> str:
        return "testing"

    def handle(self, ctx: HandlerContext) -> None:
        self.last_ctx = ctx


class FailingHandler(MessageHandler):
    @property
    def expected_state(self) -> str:
        return "testing"

    def handle(self, ctx: HandlerContext) -> None:
        raise RuntimeError("handler boom")


class TestConstructorValidation:
    def test_rejects_none_redis(self) -> None:
        with pytest.raises(ValueError, match="redis"):
            ConcreteHandler(redis=None, guard_fn=lambda s: True)

    def test_rejects_non_callable_guard(self) -> None:
        with pytest.raises(TypeError, match="guard_fn"):
            ConcreteHandler(redis=MagicMock(), guard_fn="not-callable")

    def test_rejects_empty_expected_state(self) -> None:
        class BadHandler(MessageHandler):
            @property
            def expected_state(self) -> str:
                return ""

            def handle(self, ctx: HandlerContext) -> None:
                pass

        with pytest.raises(ValueError, match="expected_state"):
            BadHandler(redis=MagicMock(), guard_fn=lambda s: True)

    def test_valid_construction(self) -> None:
        h = ConcreteHandler(redis=MagicMock(), guard_fn=lambda s: True)
        assert h.expected_state == "testing"


class TestProcessMessage:
    def _redis(self, *, setnx: bool = True, budget: bool = True) -> MagicMock:
        r = MagicMock()
        r.set.return_value = setnx
        r.get.return_value = None if budget else str(MAX_RETRIES)
        r.hgetall.return_value = {"state": "testing"}
        return r

    def test_success_acks(self) -> None:
        r = self._redis()
        ch = MagicMock()
        h = ConcreteHandler(redis=r, guard_fn=lambda s: True)
        h.process_message("DEV-1", "tid", "state:story:DEV-1", ch, 42)
        ch.basic_ack.assert_called_once_with(delivery_tag=42)

    def test_dedup_rejection_acks(self) -> None:
        r = self._redis(setnx=False)
        ch = MagicMock()
        h = ConcreteHandler(redis=r, guard_fn=lambda s: True)
        h.process_message("DEV-1", "tid", "state:story:DEV-1", ch, 42)
        ch.basic_ack.assert_called_once_with(delivery_tag=42)

    def test_budget_exhausted_nacks_no_requeue(self) -> None:
        r = self._redis(budget=False)
        ch = MagicMock()
        h = ConcreteHandler(redis=r, guard_fn=lambda s: True)
        h.process_message("DEV-1", "tid", "state:story:DEV-1", ch, 42)
        ch.basic_nack.assert_called_once_with(delivery_tag=42, requeue=False)

    def test_handler_failure_cleans_and_requeues(self) -> None:
        r = self._redis()
        r.eval.return_value = 1  # cleanup returns count=1
        ch = MagicMock()
        h = FailingHandler(redis=r, guard_fn=lambda s: True)
        with pytest.raises(RuntimeError, match="handler boom"):
            h.process_message("DEV-1", "tid", "state:story:DEV-1", ch, 42)
        ch.basic_nack.assert_called_once_with(delivery_tag=42, requeue=True)

    def test_handler_failure_at_max_retries_nacks_no_requeue(self) -> None:
        r = self._redis()
        r.eval.return_value = MAX_RETRIES  # cleanup returns max count
        ch = MagicMock()
        h = FailingHandler(redis=r, guard_fn=lambda s: True)
        with pytest.raises(RuntimeError, match="handler boom"):
            h.process_message("DEV-1", "tid", "state:story:DEV-1", ch, 42)
        ch.basic_nack.assert_called_once_with(delivery_tag=42, requeue=False)

    def test_cleanup_failure_nacks_no_requeue(self) -> None:
        r = self._redis()
        r.eval.side_effect = RuntimeError("Lua failed")
        ch = MagicMock()
        h = FailingHandler(redis=r, guard_fn=lambda s: True)
        with pytest.raises(RuntimeError, match="handler boom"):
            h.process_message("DEV-1", "tid", "state:story:DEV-1", ch, 42)
        ch.basic_nack.assert_called_once_with(delivery_tag=42, requeue=False)

    def test_on_failure_called_on_error(self) -> None:
        r = self._redis()
        r.eval.return_value = 1
        ch = MagicMock()
        h = FailingHandler(redis=r, guard_fn=lambda s: True)
        h.on_failure = MagicMock()
        with pytest.raises(RuntimeError):
            h.process_message("DEV-1", "tid", "state:story:DEV-1", ch, 42)
        h.on_failure.assert_called_once()


class TestHandlerContextConsistency:
    """GAP-02: MessageHandler.process_message must pass redis and message to HandlerContext."""

    def _redis(self, *, setnx: bool = True, budget: bool = True) -> MagicMock:
        r = MagicMock()
        r.set.return_value = setnx
        r.get.return_value = None if budget else str(MAX_RETRIES)
        r.hgetall.return_value = {"state": "testing"}
        return r

    def test_ctx_has_redis(self) -> None:
        r = self._redis()
        ch = MagicMock()
        h = RecordingHandler(redis=r, guard_fn=lambda s: True)
        h.process_message("DEV-1", "tid", "state:story:DEV-1", ch, 42)
        assert h.last_ctx is not None
        assert h.last_ctx.redis is r

    def test_ctx_has_message_none(self) -> None:
        r = self._redis()
        ch = MagicMock()
        h = RecordingHandler(redis=r, guard_fn=lambda s: True)
        h.process_message("DEV-1", "tid", "state:story:DEV-1", ch, 42)
        assert h.last_ctx is not None
        assert h.last_ctx.message is None
