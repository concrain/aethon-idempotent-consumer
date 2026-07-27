# Changelog

All notable changes to `aethon-idempotent-consumer` will be documented in this
file. Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
This project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.3.0] - 2026-07-26

### Added
- `AsyncStreamHandler` ABC for async Redis Stream consumers
  (`adapters/async_stream.py`). Async `process_message()` enforces full
  idempotency gate (retry budget, dedup, guard, snapshot) before `handle()`.
  Keyword-only constructor matching `AsyncMessageHandler` convention.
  `guard_fn` is `Callable[[str], Awaitable[bool]]` (always async).
- `async_idempotent_consumer()` -- async equivalent of `idempotent_consumer()`.
  Full gate with `await` for SETNX, guard_fn, HGETALL.
- `async_check_retry_budget()` -- async equivalent of `check_retry_budget()`.
- `async_cleanup_and_increment()` -- async equivalent of `cleanup_and_increment()`.
- All four new symbols exported from package `__init__.py` and re-exported
  through `aethon-chassis` v1.2.0.

## [0.2.0] - 2026-06-01

### Added
- `AsyncMessageHandler` ABC for aio_pika consumers (`adapters/async_rmq.py`).
  Async `__call__` Template Method enforces the full idempotency gate before
  `handle()`. Supports `async with` (WorkerHeartbeat) and `await` (downstream
  publish) in handler logic.
- `HandlerContext.redis` field -- injected Redis client for handlers that need
  `execute_transition()` or other state operations.
- `HandlerContext.message` field -- parsed message body (RabbitMQ JSON dict) or
  stream event dict. Enables handlers to access transport-specific fields.
- `StreamHandler.process_message()` `event` keyword argument -- passes stream
  event dict as `ctx.message` so handlers can read event-specific fields
  (e.g., `step`, `working_dir`, `sha` for runner events).
- OTel trace context propagation in `AsyncMessageHandler` -- extracts
  `traceparent` from RabbitMQ message headers when `opentelemetry-api` is
  installed. Gracefully degrades when OTel is not present.
- Empty/sentinel `trace_id` rejection in `AsyncMessageHandler` -- messages
  with empty or `"no-trace-id"` trace identifiers are NACKed without requeue
  to prevent infinite requeue loops (DEV-406).
- Dual-path `story_id` extraction in `AsyncMessageHandler` -- reads from
  top-level `story_id` first, falls back to `payload.story_id` for backward
  compatibility during migration.
- `py.typed` marker (PEP 561) for downstream type checker support.

### Fixed
- `MessageHandler.process_message()` now passes `redis` and `message` to
  `HandlerContext` (was passing `None` for both).
- Type annotations: replaced bare `callable` with `Callable[[str], bool]` in
  `core.py`, `rmq.py`, and `stream.py` for pyright strict compliance.
- OTel optional imports: module-level defaults for `otel_context` and
  `otel_extract` prevent pyright "possibly unbound" errors.
- Snapshot type narrowing: added `assert snapshot is not None` after
  `passed=True` gate in all three adapters for type checker satisfaction.

## [0.1.0] - 2026-05-31

### Added
- Core gate function `idempotent_consumer()` with four-step sequence:
  validate, dedup (SETNX with 7-day TTL), guard (injected callable), snapshot
  (HGETALL frozen as `MappingProxyType`).
- `check_retry_budget()` -- returns `True` if retry count < `MAX_RETRIES` (3).
- `cleanup_and_increment()` -- atomic Lua script: `DEL` dedup key + `INCR`
  retry counter + `EXPIRE`. Raises `DLQRequired` on Lua eval failure.
- `DLQRequired` exception for dead-letter queue routing signals.
- `HandlerContext` frozen dataclass with `story_id`, `trace_id`, `snapshot`.
- `MessageHandler` ABC for sync pika RabbitMQ consumers with
  `process_message()` implementing the full gate + ACK/NACK cycle.
- `StreamHandler` ABC for Redis Stream consumers with `process_message()`
  returning `True`/`False` and raising `DLQRequired` on budget exhaustion.
- Redis cluster hash tags in dedup and retry keys (`{story_id}`) for
  slot-local atomicity.
- Integration tests with `fakeredis` covering full round-trip, dedup, retry,
  and budget exhaustion scenarios.
