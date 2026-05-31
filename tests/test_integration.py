"""Integration tests using fakeredis — round-trip through the full gate."""

from __future__ import annotations

import pytest

try:
    import fakeredis
except ImportError:
    pytest.skip("fakeredis not installed", allow_module_level=True)

from aethon_idempotent_consumer.adapters.rmq import MessageHandler
from aethon_idempotent_consumer.context import HandlerContext
from aethon_idempotent_consumer.core import MAX_RETRIES


class TrackingHandler(MessageHandler):
    """Tracks handle() calls for test assertions."""

    def __init__(self, redis, guard_fn):
        super().__init__(redis, guard_fn)
        self.handled = []

    @property
    def expected_state(self) -> str:
        return "testing"

    def handle(self, ctx: HandlerContext) -> None:
        self.handled.append(ctx)


class FailOnceHandler(MessageHandler):
    """Fails on first call, succeeds on second."""

    def __init__(self, redis, guard_fn):
        super().__init__(redis, guard_fn)
        self.call_count = 0
        self.handled = []

    @property
    def expected_state(self) -> str:
        return "testing"

    def handle(self, ctx: HandlerContext) -> None:
        self.call_count += 1
        if self.call_count == 1:
            raise RuntimeError("transient failure")
        self.handled.append(ctx)


def _fake_redis():
    return fakeredis.FakeRedis(decode_responses=True)


def _channel():
    """Minimal channel mock with ack/nack."""
    from unittest.mock import MagicMock
    return MagicMock()


class TestRoundTrip:
    def test_full_success(self) -> None:
        r = _fake_redis()
        r.hset("state:story:DEV-1", mapping={"state": "testing", "title": "test"})
        ch = _channel()
        h = TrackingHandler(redis=r, guard_fn=lambda s: True)
        h.process_message("DEV-1", "tid-1", "state:story:DEV-1", ch, 1)
        assert len(h.handled) == 1
        assert h.handled[0].story_id == "DEV-1"
        assert h.handled[0].snapshot["state"] == "testing"
        ch.basic_ack.assert_called_once()

    def test_dedup_prevents_double_processing(self) -> None:
        r = _fake_redis()
        r.hset("state:story:DEV-1", mapping={"state": "testing"})
        ch = _channel()
        h = TrackingHandler(redis=r, guard_fn=lambda s: True)
        h.process_message("DEV-1", "tid-1", "state:story:DEV-1", ch, 1)
        h.process_message("DEV-1", "tid-1", "state:story:DEV-1", ch, 2)
        assert len(h.handled) == 1  # second call deduped
        assert ch.basic_ack.call_count == 2

    def test_retry_then_success(self) -> None:
        r = _fake_redis()
        r.hset("state:story:DEV-1", mapping={"state": "testing"})
        ch = _channel()

        # First attempt fails
        h = FailOnceHandler(redis=r, guard_fn=lambda s: True)
        with pytest.raises(RuntimeError, match="transient failure"):
            h.process_message("DEV-1", "tid-1", "state:story:DEV-1", ch, 1)
        ch.basic_nack.assert_called_once_with(delivery_tag=1, requeue=True)

        # Second attempt succeeds (dedup key was cleaned up)
        ch.reset_mock()
        h.process_message("DEV-1", "tid-1", "state:story:DEV-1", ch, 2)
        assert len(h.handled) == 1
        ch.basic_ack.assert_called_once()

    def test_retry_exhaustion_routes_to_dlq(self) -> None:
        r = _fake_redis()
        r.hset("state:story:DEV-1", mapping={"state": "testing"})
        ch = _channel()

        class AlwaysFails(MessageHandler):
            @property
            def expected_state(self) -> str:
                return "testing"

            def handle(self, ctx: HandlerContext) -> None:
                raise RuntimeError("always fails")

        h = AlwaysFails(redis=r, guard_fn=lambda s: True)

        for i in range(MAX_RETRIES):
            ch.reset_mock()
            with pytest.raises(RuntimeError, match="always fails"):
                h.process_message("DEV-1", "tid-1", "state:story:DEV-1", ch, i + 1)

        # Next attempt: budget exhausted -> NACK without requeue
        ch.reset_mock()
        h.process_message("DEV-1", "tid-1", "state:story:DEV-1", ch, MAX_RETRIES + 1)
        ch.basic_nack.assert_called_once_with(
            delivery_tag=MAX_RETRIES + 1, requeue=False
        )

    def test_bad_message_rejected(self) -> None:
        r = _fake_redis()
        ch = _channel()
        h = TrackingHandler(redis=r, guard_fn=lambda s: True)
        with pytest.raises(ValueError, match="trace_id"):
            h.process_message("DEV-1", "", "state:story:DEV-1", ch, 1)
        assert len(h.handled) == 0
