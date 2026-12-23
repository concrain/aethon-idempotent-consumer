# aethon-idempotent-consumer

A stateless consume-side gate for message handlers: **validate → dedup → guard → snapshot**, then your code. Duplicates are dropped, wrong-state messages are skipped, failures are retried a bounded number of times and then dead-lettered. Adapters for RabbitMQ (pika, aio-pika) and Redis Streams, sync and async. State lives in Redis, not in the process.

![Python 3.13](https://img.shields.io/badge/python-3.13-blue) ![pixi](https://img.shields.io/badge/built%20with-pixi-yellow) ![MIT](https://img.shields.io/badge/license-MIT-green)

## What this solves

Brokers deliver at least once. Without a gate in front of the handler, a redelivered message runs the handler twice (two state transitions, two API calls), a poison message is requeued forever, and a handler happily acts on an entity that has already moved on. Each of those is usually fixed ad hoc, per service, after an incident. This package is the fix, once, as a base class the handler cannot bypass.

## Install

```toml
# pixi.toml
[pypi-dependencies]
aethon-idempotent-consumer = { path = "../idempotent-consumer", editable = true }
```

Part of the [aethon sidecar family](https://github.com/concrain/aethon-chassis); the chassis README has a one-command bootstrap that clones every package into the expected layout. Needs a Redis client with Lua support (`redis>=5`). `opentelemetry-api` is optional: with it, the aio-pika adapter propagates trace context from message headers.

## Quick start

Pick the adapter for your transport and implement two things: the state the entity must be in, and what to do.

```python
from aethon_idempotent_consumer import AsyncStreamHandler, HandlerContext

class ChargeCard(AsyncStreamHandler):
    @property
    def expected_state(self) -> str:
        return "awaiting_payment"

    async def handle(self, ctx: HandlerContext) -> None:
        await payments.charge(ctx.story_id, ctx.snapshot["amount"])

handler = ChargeCard(
    redis=redis,
    guard_fn=lambda order_id: state_of(order_id) == "awaiting_payment",
)

processed = await handler.process_message(
    story_id="ORD-42", trace_id=msg["trace_id"],
    hash_key="order:ORD-42", event=msg,
)   # True = handled, False = duplicate or wrong state; raises DLQRequired when the budget is gone
```

RabbitMQ is the same shape: `MessageHandler.process_message(story_id, trace_id, hash_key, channel, delivery_tag)` for pika, or register an `AsyncMessageHandler` instance directly with `queue.consume(handler)` for aio-pika; those adapters ACK/NACK for you.

## How it works

```mermaid
flowchart TD
    msg[message] --> budget{retry budget left?}
    budget -- no --> dlq[dead-letter]
    budget -- yes --> val{story_id, trace_id valid?}
    val -- no --> err[TypeError / ValueError]
    val -- yes --> dedup{"SET NX seen:story:trace · 7 d TTL"}
    dedup -- already seen --> skip[ACK · return False]
    dedup -- new --> guard{"guard_fn(story_id)?"}
    guard -- no --> skip
    guard -- yes --> snap["HGETALL hash_key → read-only snapshot"]
    snap --> handle["handle(ctx)"]
    handle -- ok --> ack[ACK · return True]
    handle -- raises --> clean["Lua: DEL dedup key + INCR retries"]
    clean -- retries < 3 --> requeue[NACK requeue]
    clean -- retries ≥ 3 --> dlq
```

Two details carry the guarantees. The dedup key is written *before* the handler runs, so a crash mid-handler leaves the key in place; the atomic cleanup on failure removes it and bumps the retry counter in one Lua call, so a redelivery is neither double-counted nor lost. The snapshot is a `MappingProxyType`, so the handler reads a consistent view and cannot mutate shared state by accident.

## API

| Symbol | Kind | Notes |
|---|---|---|
| `MessageHandler` | ABC | RabbitMQ, pika: `process_message(story_id, trace_id, hash_key, channel, delivery_tag)` |
| `AsyncMessageHandler` | ABC | RabbitMQ, aio-pika: the instance is the consumer callback |
| `StreamHandler` / `AsyncStreamHandler` | ABC | Redis Streams: `process_message(story_id, trace_id, hash_key, event) -> bool` |
| `HandlerContext` | frozen dataclass | `story_id`, `trace_id`, `snapshot`, `redis`, `message` |
| `DLQRequired` | exception | the caller must dead-letter this message |
| `MAX_RETRIES` | constant | `3` |
| `idempotent_consumer` / `async_idempotent_consumer` | functions | the gate itself, for building your own adapter |
| `check_retry_budget`, `cleanup_and_increment` (+ `async_` twins) | functions | the budget and the atomic cleanup |

## Failure behaviour

| Situation | RabbitMQ adapters | Streams adapters |
|---|---|---|
| duplicate | ACK | `False` |
| guard rejects | ACK | `False` |
| handler raises, retries left | NACK + requeue | re-raise |
| retry budget exhausted | NACK, no requeue | `DLQRequired` |
| cleanup Lua fails | NACK, no requeue | `DLQRequired` |
| empty `trace_id` (async) | NACK, no requeue | — |
| unparsable body (async) | ACK | — |

Dedup keys live 7 days; the retry budget is 3.

## Development

```bash
pixi install
pixi run test        # pytest against fakeredis, coverage gate
pixi run lint        # ruff
pixi run typecheck   # pyright
```

## License

MIT. See [LICENSE](LICENSE).
