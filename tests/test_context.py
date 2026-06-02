"""Unit tests for HandlerContext."""

from __future__ import annotations

from types import MappingProxyType
from unittest.mock import MagicMock

import pytest

from aethon_idempotent_consumer.context import HandlerContext


class TestHandlerContext:
    def test_frozen(self) -> None:
        ctx = HandlerContext(
            story_id="DEV-1",
            trace_id="tid",
            snapshot=MappingProxyType({}),
        )
        with pytest.raises(AttributeError):
            ctx.story_id = "DEV-2"  # type: ignore[misc]

    def test_snapshot_not_mutatable(self) -> None:
        ctx = HandlerContext(
            story_id="DEV-1",
            trace_id="tid",
            snapshot=MappingProxyType({"state": "testing"}),
        )
        with pytest.raises(TypeError):
            ctx.snapshot["state"] = "verified"  # type: ignore[index]

    def test_fields_accessible(self) -> None:
        snap = MappingProxyType({"key": "val"})
        ctx = HandlerContext(story_id="DEV-1", trace_id="tid", snapshot=snap)
        assert ctx.story_id == "DEV-1"
        assert ctx.trace_id == "tid"
        assert ctx.snapshot["key"] == "val"


class TestHandlerContextV020:
    """v0.2.0 additions: redis and message fields with defaults."""

    def test_backward_compat_three_fields(self) -> None:
        snap = MappingProxyType({})
        ctx = HandlerContext(story_id="DEV-1", trace_id="tid", snapshot=snap)
        assert ctx.redis is None
        assert ctx.message is None

    def test_redis_field(self) -> None:
        redis = MagicMock()
        ctx = HandlerContext(
            story_id="DEV-1",
            trace_id="tid",
            snapshot=MappingProxyType({}),
            redis=redis,
        )
        assert ctx.redis is redis

    def test_message_field(self) -> None:
        body = {"event_type": "test", "story_id": "DEV-1"}
        ctx = HandlerContext(
            story_id="DEV-1",
            trace_id="tid",
            snapshot=MappingProxyType({}),
            message=body,
        )
        assert ctx.message == body

    def test_frozen_redis(self) -> None:
        ctx = HandlerContext(
            story_id="DEV-1",
            trace_id="tid",
            snapshot=MappingProxyType({}),
            redis=MagicMock(),
        )
        with pytest.raises(AttributeError):
            ctx.redis = None  # type: ignore[misc]

    def test_frozen_message(self) -> None:
        ctx = HandlerContext(
            story_id="DEV-1",
            trace_id="tid",
            snapshot=MappingProxyType({}),
            message={"key": "val"},
        )
        with pytest.raises(AttributeError):
            ctx.message = None  # type: ignore[misc]
