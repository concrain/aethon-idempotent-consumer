"""Unit tests for HandlerContext."""

from __future__ import annotations

from types import MappingProxyType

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
