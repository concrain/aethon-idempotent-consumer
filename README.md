---
module: infra/sidecar/idempotent-consumer
type: library
owner: god-node
depends: []
consumers: [infra/sidecar/chassis]
related: [rules:rule:idempotent-consumption, knowledge:arch:distributed-patterns]
last-verified: 2026-12-21T12:01:09Z
---

# aethon-idempotent-consumer

Transport-agnostic consume-side idempotency pattern. Every message handler
runs through a strict gate sequence (validate, dedup, guard, snapshot) before
business logic executes. The core is pure pattern -- it knows nothing about
RabbitMQ or Redis Streams. Adapters (stream-consumer, chassis) provide the
transport-specific ACK/NACK logic. Retry budget enforcement and atomic cleanup
prevent infinite requeue loops and route poisoned messages to the dead-letter
queue.

## What breaks without this?

Without this package, duplicate messages cause handlers to execute twice (double
state transitions, double GitLab API calls). Missing retry budgets cause poison
messages to requeue infinitely. Missing state guards allow handlers to act on
stale or wrong-state data. The pattern is transport-agnostic -- the same dedup,
guard, and snapshot logic applies regardless of whether messages arrive via
RabbitMQ, Redis Streams, or any future transport.

## Install

This package is part of the aethon sidecar family. Clone it beside the other packages with the one-command bootstrap in the [aethon-chassis README](https://github.com/concrain/aethon-chassis#workspace-layout), then add it to your `pixi.toml` as a path dependency:

```toml
[pypi-dependencies]
aethon-idempotent-consumer = { path = "../idempotent-consumer", editable = true }
```

Or take it through the chassis, which re-exports every sidecar from one install:

```toml
[pypi-dependencies]
aethon-chassis = { path = "../chassis", editable = true }
```

Source: https://github.com/concrain/aethon-idempotent-consumer

## How do I use it?

### RabbitMQ (sync — pika)

```python
from aethon_idempotent_consumer import MessageHandler, HandlerContext


class MyHandler(MessageHandler):
    @property
    def expected_state(self) -> str:
        return "in_progress"

    def handle(self, ctx: HandlerContext) -> None:
        # Business logic — only runs after all gates pass.
        print(f"Processing {ctx.story_id}, state: {ctx.snapshot}")


handler = MyHandler(
    redis=redis_client,
    guard_fn=lambda story_id: redis_client.hget(
        f"state:story:{story_id}", "state"
    ) == "in_progress",
)

# Inside pika callback:
handler.process_message(
    story_id="DEV-42",
    trace_id="abc-123",
    hash_key="state:story:DEV-42",
    channel=channel,
    delivery_tag=method.delivery_tag,
)
```

### RabbitMQ (async — aio_pika)

```python
from aethon_idempotent_consumer import AsyncMessageHandler, HandlerContext


class MyAsyncHandler(AsyncMessageHandler):
    @property
    def expected_state(self) -> str:
        return "in_progress"

    async def handle(self, ctx: HandlerContext) -> None:
        # Async business logic — supports async with / await.
        print(f"Processing {ctx.story_id}")


handler = MyAsyncHandler(
    redis=redis_client,
    guard_fn=lambda story_id: redis_client.hget(
        f"state:story:{story_id}", "state"
    ) == "in_progress",
)

# Register as aio_pika consumer — __call__ is the Template Method:
await queue.consume(handler)
```

### Redis Streams

```python
from aethon_idempotent_consumer import StreamHandler, HandlerContext


class MyStreamHandler(StreamHandler):
    @property
    def expected_state(self) -> str:
        return "in_progress"

    def handle(self, ctx: HandlerContext) -> None:
        print(f"Event: {ctx.message}")


handler = MyStreamHandler(
    redis=redis_client,
    guard_fn=lambda story_id: redis_client.hget(
        f"state:story:{story_id}", "state"
    ) == "in_progress",
)

# Returns True/False; raises DLQRequired on budget exhaustion:
result = handler.process_message(
    story_id="DEV-42",
    trace_id="abc-123",
    hash_key="state:story:DEV-42",
    event={"step": "lint", "sha": "abc123"},
)
```

### Redis Streams (async)

```python
from aethon_idempotent_consumer import AsyncStreamHandler, HandlerContext


class MyAsyncStreamHandler(AsyncStreamHandler):
    @property
    def expected_state(self) -> str:
        return "in_progress"

    async def handle(self, ctx: HandlerContext) -> None:
        print(f"Event: {ctx.message}")


handler = MyAsyncStreamHandler(
    redis=async_redis_client,
    guard_fn=async_guard,  # Callable[[str], Awaitable[bool]]
)

# Returns True/False; raises DLQRequired on budget exhaustion:
result = await handler.process_message(
    story_id="DEV-42",
    trace_id="abc-123",
    hash_key="state:story:DEV-42",
    event={"step": "lint", "sha": "abc123"},
)
```

## How does it work?

```mermaid
flowchart TD
    MSG[Incoming Message] --> BUDGET{Retry budget<br/>remaining?}
    BUDGET -- No --> DLQ[Route to DLQ]
    BUDGET -- Yes --> VALIDATE{Validate<br/>story_id, trace_id}
    VALIDATE -- Invalid --> ERR[Raise TypeError/ValueError]
    VALIDATE -- Valid --> DEDUP{SETNX dedup key<br/>7-day TTL}
    DEDUP -- Exists --> SKIP[ACK / return False<br/>already processed]
    DEDUP -- New --> GUARD{guard_fn<br/>state pre-condition}
    GUARD -- Fail --> SKIP
    GUARD -- Pass --> SNAP[HGETALL snapshot<br/>MappingProxyType]
    SNAP --> HANDLE[handler.handle ctx]
    HANDLE -- Success --> ACK[ACK / return True]
    HANDLE -- Failure --> CLEANUP[Lua: DEL dedup + INCR retry]
    CLEANUP -- count < MAX --> NACK_RQ[NACK requeue=True]
    CLEANUP -- count >= MAX --> DLQ
    CLEANUP -- Lua error --> DLQ
```

### Core gate function

`idempotent_consumer()` in `core.py` enforces a strict four-step sequence:

1. **VALIDATE** -- `isinstance` checks on `story_id` and `trace_id` (must be
   non-empty strings).
2. **DEDUP** -- Redis `SET NX` with a story-scoped key and 7-day TTL. If the
   key already exists, the message was already processed.
3. **GUARD** -- Injected `guard_fn(story_id)` callable checks state
   pre-conditions (e.g., story must be `in_progress`).
4. **SNAPSHOT** -- `HGETALL` on the Redis state hash, frozen as
   `MappingProxyType` so handlers cannot mutate shared state.

### Atomic cleanup

On handler failure, `cleanup_and_increment()` runs a Lua script that atomically
deletes the dedup key and increments a retry counter. This enables the message
to be redelivered while tracking how many retries have occurred.

### Transport adapters

| Adapter | Class | Transport | ACK/NACK |
|---------|-------|-----------|----------|
| `rmq.py` | `MessageHandler` | pika (sync RabbitMQ) | `channel.basic_ack/nack` |
| `async_rmq.py` | `AsyncMessageHandler` | aio_pika (async RabbitMQ) | `message.ack/nack` |
| `stream.py` | `StreamHandler` | Redis Streams (sync) | Returns `True/False`, raises `DLQRequired` |
| `async_stream.py` | `AsyncStreamHandler` | Redis Streams (async) | Returns `True/False`, raises `DLQRequired` |

All four adapters enforce the same gate sequence. The Template Method pattern
in each ABC ensures no subclass can skip the idempotency guard.

## API summary

### Core (`core.py`)

| Symbol | Type | Description |
|--------|------|-------------|
| `idempotent_consumer()` | function | Full gate: validate, dedup, guard, snapshot |
| `check_retry_budget()` | function | Returns `True` if retry count < `MAX_RETRIES` |
| `cleanup_and_increment()` | function | Atomic Lua: delete dedup key + increment retry counter |
| `async_idempotent_consumer()` | async function | Async full gate: validate, dedup, guard, snapshot |
| `async_check_retry_budget()` | async function | Async retry budget check |
| `async_cleanup_and_increment()` | async function | Async atomic Lua cleanup |
| `DLQRequired` | exception | Raised when a message must route to the dead-letter queue |
| `MAX_RETRIES` | constant | Retry budget limit (3) |

### Context (`context.py`)

| Symbol | Type | Description |
|--------|------|-------------|
| `HandlerContext` | frozen dataclass | Immutable context: `story_id`, `trace_id`, `snapshot`, `redis`, `message` |

### Adapters

| Symbol | Type | Description |
|--------|------|-------------|
| `MessageHandler` | ABC | Sync RabbitMQ handler with `process_message()` |
| `AsyncMessageHandler` | ABC | Async aio_pika handler with `__call__()` Template Method |
| `StreamHandler` | ABC | Sync Redis Streams handler with `process_message()` |
| `AsyncStreamHandler` | ABC | Async Redis Streams handler with `process_message()` |

## Error handling

| Scenario | Behavior |
|----------|----------|
| Invalid `story_id` / `trace_id` | `TypeError` or `ValueError` raised immediately |
| Duplicate message (dedup hit) | ACK silently (RabbitMQ) or return `False` (Streams) |
| Guard rejection (wrong state) | ACK silently (RabbitMQ) or return `False` (Streams) |
| Handler raises exception | Atomic cleanup + NACK with requeue (if retries remain) |
| Retry budget exhausted | NACK without requeue (routes to DLQ) |
| Lua cleanup failure | NACK without requeue (routes to DLQ) + `DLQRequired` raised |
| Empty/sentinel `trace_id` (async) | NACK without requeue (prevents infinite requeue loop) |
| Malformed JSON body (async) | ACK silently (unparseable messages are not retryable) |

## Configuration

| Constant | Value | Description |
|----------|-------|-------------|
| `MAX_RETRIES` | 3 | Maximum retry attempts before DLQ routing |
| `_DEDUP_TTL` | 604800 (7 days) | TTL for dedup keys in seconds |

## Dependencies

- `redis >= 5.0` (Redis client with Lua eval support)
- Python 3.13 (pinned via `pixi.toml`)

### Optional

- `opentelemetry-api` -- when installed, `AsyncMessageHandler` propagates
  OTel trace context from RabbitMQ message headers. Gracefully degrades when
  not present.

## References

- ADR-059: Idempotent consumer gate design
- HANDOFF-02 / HANDOFF-02a: Implementation handoffs
- EPIC-PSI-04: AsyncStreamHandler ABC + async core functions
- Graphify report: `graphify-out/GRAPH_REPORT.md`


Last verified: 2026-08-24

## License

MIT. See [LICENSE](LICENSE).
