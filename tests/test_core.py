"""Unit tests for core gate function, retry budget, and cleanup."""

from __future__ import annotations

from types import MappingProxyType
from unittest.mock import AsyncMock, MagicMock

import pytest

from aethon_idempotent_consumer.core import (
    MAX_RETRIES,
    DLQRequired,
    _dedup_key,
    _retry_key,
    async_check_retry_budget,
    async_cleanup_and_increment,
    async_idempotent_consumer,
    check_retry_budget,
    cleanup_and_increment,
    idempotent_consumer,
)


class TestValidation:
    def test_rejects_non_string_story_id(self) -> None:
        with pytest.raises(TypeError, match="story_id.*int"):
            idempotent_consumer(MagicMock(), 42, "tid", lambda s: True, "h")

    def test_rejects_non_string_trace_id(self) -> None:
        with pytest.raises(TypeError, match="trace_id.*NoneType"):
            idempotent_consumer(MagicMock(), "DEV-1", None, lambda s: True, "h")

    def test_rejects_empty_story_id(self) -> None:
        with pytest.raises(ValueError, match="story_id"):
            idempotent_consumer(MagicMock(), "", "tid", lambda s: True, "h")

    def test_rejects_empty_trace_id(self) -> None:
        with pytest.raises(ValueError, match="trace_id"):
            idempotent_consumer(MagicMock(), "DEV-1", "", lambda s: True, "h")


class TestDedup:
    def test_new_message_passes_dedup(self) -> None:
        r = MagicMock()
        r.set.return_value = True  # SETNX succeeds
        r.hgetall.return_value = {"state": "in_progress"}
        passed, snap = idempotent_consumer(r, "DEV-1", "tid", lambda s: True, "h")
        assert passed is True
        assert snap["state"] == "in_progress"

    def test_duplicate_message_rejected(self) -> None:
        r = MagicMock()
        r.set.return_value = False  # SETNX fails — already exists
        passed, snap = idempotent_consumer(r, "DEV-1", "tid", lambda s: True, "h")
        assert passed is False
        assert snap is None

    def test_dedup_key_uses_hash_tags(self) -> None:
        key = _dedup_key("DEV-1", "abc")
        assert "{DEV-1}" in key

    def test_retry_key_uses_hash_tags(self) -> None:
        key = _retry_key("DEV-1", "abc")
        assert "{DEV-1}" in key


class TestGuard:
    def test_guard_true_passes(self) -> None:
        r = MagicMock()
        r.set.return_value = True
        r.hgetall.return_value = {}
        passed, _ = idempotent_consumer(r, "DEV-1", "tid", lambda s: True, "h")
        assert passed is True

    def test_guard_false_rejects(self) -> None:
        r = MagicMock()
        r.set.return_value = True
        passed, snap = idempotent_consumer(r, "DEV-1", "tid", lambda s: False, "h")
        assert passed is False
        assert snap is None

    def test_guard_none_rejects(self) -> None:
        r = MagicMock()
        r.set.return_value = True
        passed, _ = idempotent_consumer(r, "DEV-1", "tid", lambda s: None, "h")
        assert passed is False

    def test_guard_zero_rejects(self) -> None:
        r = MagicMock()
        r.set.return_value = True
        passed, _ = idempotent_consumer(r, "DEV-1", "tid", lambda s: 0, "h")
        assert passed is False

    def test_guard_empty_string_rejects(self) -> None:
        r = MagicMock()
        r.set.return_value = True
        passed, _ = idempotent_consumer(r, "DEV-1", "tid", lambda s: "", "h")
        assert passed is False

    def test_guard_receives_story_id(self) -> None:
        r = MagicMock()
        r.set.return_value = True
        r.hgetall.return_value = {}
        received = []
        idempotent_consumer(r, "DEV-42", "tid", lambda s: received.append(s) or True, "h")
        assert received == ["DEV-42"]


class TestSnapshot:
    def test_snapshot_is_mapping_proxy(self) -> None:
        r = MagicMock()
        r.set.return_value = True
        r.hgetall.return_value = {"state": "testing", "mr_iid": "99"}
        _, snap = idempotent_consumer(r, "DEV-1", "tid", lambda s: True, "h")
        assert isinstance(snap, MappingProxyType)
        assert snap["state"] == "testing"
        assert snap["mr_iid"] == "99"

    def test_empty_hash_returns_empty_proxy(self) -> None:
        r = MagicMock()
        r.set.return_value = True
        r.hgetall.return_value = {}
        _, snap = idempotent_consumer(r, "DEV-1", "tid", lambda s: True, "h")
        assert isinstance(snap, MappingProxyType)
        assert len(snap) == 0


class TestRetryBudget:
    def test_no_retries_returns_true(self) -> None:
        r = MagicMock()
        r.get.return_value = None
        assert check_retry_budget(r, "DEV-1", "tid") is True

    def test_under_limit_returns_true(self) -> None:
        r = MagicMock()
        r.get.return_value = "2"
        assert check_retry_budget(r, "DEV-1", "tid") is True

    def test_at_limit_returns_false(self) -> None:
        r = MagicMock()
        r.get.return_value = str(MAX_RETRIES)
        assert check_retry_budget(r, "DEV-1", "tid") is False

    def test_over_limit_returns_false(self) -> None:
        r = MagicMock()
        r.get.return_value = str(MAX_RETRIES + 1)
        assert check_retry_budget(r, "DEV-1", "tid") is False


class TestCleanup:
    def test_returns_new_count(self) -> None:
        r = MagicMock()
        r.eval.return_value = 1
        assert cleanup_and_increment(r, "DEV-1", "tid") == 1

    def test_eval_failure_raises_dlq(self) -> None:
        r = MagicMock()
        r.eval.side_effect = RuntimeError("NOSCRIPT")
        with pytest.raises(DLQRequired, match="Lua cleanup failed"):
            cleanup_and_increment(r, "DEV-1", "tid")

    def test_max_retries_is_three(self) -> None:
        assert MAX_RETRIES == 3


# ── Async core function tests (additive) ──


class TestAsyncRetryBudget:
    @pytest.mark.asyncio
    async def test_no_retries_returns_true(self) -> None:
        r = AsyncMock()
        r.get.return_value = None
        assert await async_check_retry_budget(r, "DEV-1", "tid") is True

    @pytest.mark.asyncio
    async def test_under_limit_returns_true(self) -> None:
        r = AsyncMock()
        r.get.return_value = "2"
        assert await async_check_retry_budget(r, "DEV-1", "tid") is True

    @pytest.mark.asyncio
    async def test_at_limit_returns_false(self) -> None:
        r = AsyncMock()
        r.get.return_value = str(MAX_RETRIES)
        assert await async_check_retry_budget(r, "DEV-1", "tid") is False

    @pytest.mark.asyncio
    async def test_over_limit_returns_false(self) -> None:
        r = AsyncMock()
        r.get.return_value = str(MAX_RETRIES + 1)
        assert await async_check_retry_budget(r, "DEV-1", "tid") is False


class TestAsyncCleanup:
    @pytest.mark.asyncio
    async def test_returns_new_count(self) -> None:
        r = AsyncMock()
        r.eval.return_value = 1
        assert await async_cleanup_and_increment(r, "DEV-1", "tid") == 1

    @pytest.mark.asyncio
    async def test_eval_failure_raises_dlq(self) -> None:
        r = AsyncMock()
        r.eval.side_effect = RuntimeError("NOSCRIPT")
        with pytest.raises(DLQRequired, match="Lua cleanup failed"):
            await async_cleanup_and_increment(r, "DEV-1", "tid")


class TestAsyncIdempotentConsumer:
    @pytest.mark.asyncio
    async def test_rejects_non_string_story_id(self) -> None:
        with pytest.raises(TypeError, match="story_id.*int"):
            await async_idempotent_consumer(
                AsyncMock(), 42, "tid", AsyncMock(return_value=True), "h"
            )

    @pytest.mark.asyncio
    async def test_rejects_non_string_trace_id(self) -> None:
        with pytest.raises(TypeError, match="trace_id.*NoneType"):
            await async_idempotent_consumer(
                AsyncMock(), "DEV-1", None, AsyncMock(return_value=True), "h"
            )

    @pytest.mark.asyncio
    async def test_rejects_empty_story_id(self) -> None:
        with pytest.raises(ValueError, match="story_id"):
            await async_idempotent_consumer(
                AsyncMock(), "", "tid", AsyncMock(return_value=True), "h"
            )

    @pytest.mark.asyncio
    async def test_rejects_empty_trace_id(self) -> None:
        with pytest.raises(ValueError, match="trace_id"):
            await async_idempotent_consumer(
                AsyncMock(), "DEV-1", "", AsyncMock(return_value=True), "h"
            )

    @pytest.mark.asyncio
    async def test_new_message_passes_dedup(self) -> None:
        r = AsyncMock()
        r.set.return_value = True
        r.hgetall.return_value = {"state": "in_progress"}
        passed, snap = await async_idempotent_consumer(
            r, "DEV-1", "tid", AsyncMock(return_value=True), "h"
        )
        assert passed is True
        assert snap["state"] == "in_progress"

    @pytest.mark.asyncio
    async def test_duplicate_message_rejected(self) -> None:
        r = AsyncMock()
        r.set.return_value = False
        passed, snap = await async_idempotent_consumer(
            r, "DEV-1", "tid", AsyncMock(return_value=True), "h"
        )
        assert passed is False
        assert snap is None

    @pytest.mark.asyncio
    async def test_guard_false_rejects(self) -> None:
        r = AsyncMock()
        r.set.return_value = True
        passed, snap = await async_idempotent_consumer(
            r, "DEV-1", "tid", AsyncMock(return_value=False), "h"
        )
        assert passed is False
        assert snap is None

    @pytest.mark.asyncio
    async def test_snapshot_is_mapping_proxy(self) -> None:
        r = AsyncMock()
        r.set.return_value = True
        r.hgetall.return_value = {"state": "testing", "mr_iid": "99"}
        _, snap = await async_idempotent_consumer(
            r, "DEV-1", "tid", AsyncMock(return_value=True), "h"
        )
        assert isinstance(snap, MappingProxyType)
        assert snap["state"] == "testing"

    @pytest.mark.asyncio
    async def test_guard_receives_story_id(self) -> None:
        r = AsyncMock()
        r.set.return_value = True
        r.hgetall.return_value = {}
        guard = AsyncMock(return_value=True)
        await async_idempotent_consumer(r, "DEV-42", "tid", guard, "h")
        guard.assert_awaited_once_with("DEV-42")
