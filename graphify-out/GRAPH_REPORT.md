# Graph Report - idempotent-consumer  (2026-07-26)

## Corpus Check
- 17 files · ~8,854 words
- Verdict: corpus is large enough that graph structure adds value.

## Summary
- 372 nodes · 762 edges · 25 communities (11 shown, 14 thin omitted)
- Extraction: 80% EXTRACTED · 20% INFERRED · 0% AMBIGUOUS · INFERRED: 150 edges (avg confidence: 0.63)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `b449deb6`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- [[_COMMUNITY_Community 0|Community 0]]
- [[_COMMUNITY_Community 1|Community 1]]
- [[_COMMUNITY_Community 2|Community 2]]
- [[_COMMUNITY_Community 3|Community 3]]
- [[_COMMUNITY_Community 4|Community 4]]
- [[_COMMUNITY_Community 5|Community 5]]
- [[_COMMUNITY_Community 6|Community 6]]
- [[_COMMUNITY_Community 7|Community 7]]
- [[_COMMUNITY_Community 8|Community 8]]
- [[_COMMUNITY_Community 9|Community 9]]
- [[_COMMUNITY_Community 10|Community 10]]
- [[_COMMUNITY_Community 11|Community 11]]
- [[_COMMUNITY_Community 12|Community 12]]
- [[_COMMUNITY_Community 13|Community 13]]
- [[_COMMUNITY_Community 14|Community 14]]
- [[_COMMUNITY_Community 15|Community 15]]
- [[_COMMUNITY_Community 16|Community 16]]
- [[_COMMUNITY_Community 17|Community 17]]
- [[_COMMUNITY_Community 18|Community 18]]
- [[_COMMUNITY_Community 19|Community 19]]
- [[_COMMUNITY_Community 20|Community 20]]
- [[_COMMUNITY_Community 21|Community 21]]
- [[_COMMUNITY_Community 22|Community 22]]
- [[_COMMUNITY_Community 23|Community 23]]
- [[_COMMUNITY_Community 24|Community 24]]

## God Nodes (most connected - your core abstractions)
1. `HandlerContext` - 51 edges
2. `DLQRequired` - 32 edges
3. `idempotent_consumer()` - 22 edges
4. `_make_message()` - 20 edges
5. `_redis()` - 20 edges
6. `_body()` - 19 edges
7. `ConcreteAsync` - 18 edges
8. `MessageHandler` - 18 edges
9. `AsyncMessageHandler` - 17 edges
10. `_async_redis()` - 14 edges

## Surprising Connections (you probably didn't know these)
- `TestAsyncRetryBudget` --uses--> `DLQRequired`  [INFERRED]
  tests/test_core.py → src/aethon_idempotent_consumer/core.py
- `TestAsyncCleanup` --uses--> `DLQRequired`  [INFERRED]
  tests/test_core.py → src/aethon_idempotent_consumer/core.py
- `TestAsyncIdempotentConsumer` --uses--> `DLQRequired`  [INFERRED]
  tests/test_core.py → src/aethon_idempotent_consumer/core.py
- `ConcreteStream` --uses--> `DLQRequired`  [INFERRED]
  /Users/concrain/aethon/infra/api/idempotent-consumer/tests/test_stream_adapter.py → src/aethon_idempotent_consumer/core.py
- `FailingStream` --uses--> `DLQRequired`  [INFERRED]
  /Users/concrain/aethon/infra/api/idempotent-consumer/tests/test_stream_adapter.py → src/aethon_idempotent_consumer/core.py

## Communities (25 total, 14 thin omitted)

### Community 0 - "Community 0"
Cohesion: 0.06
Nodes (27): Hook for logging on failure. Cannot influence retry/DLQ decision., Hook for logging on failure. Cannot influence retry/DLQ decision., Full gate + handle + ack/nack cycle.          Args:             story_id: story, Full gate + handle + ack/nack cycle.          Args:             story_id: story, check_retry_budget(), cleanup_and_increment(), _dedup_key(), idempotent_consumer() (+19 more)

### Community 1 - "Community 1"
Cohesion: 0.14
Nodes (38): AsyncMessageHandler, ABC for aio_pika message handlers with idempotency enforcement.      Subclasses, Initialize with injected dependencies.          Args:             redis: Redis c, AsyncMessageHandler, _body(), ConcreteAsync, expected_state(), FailingAsync (+30 more)

### Community 2 - "Community 2"
Cohesion: 0.09
Nodes (21): expected_state(), handle(), Redis Stream transport adapter — StreamHandler ABC.  Same gate as MessageHandler, ABC for Redis Stream handlers with idempotency enforcement.      Subclasses must, ABC for Redis Stream handlers with idempotency enforcement.      Subclasses must, Initialize with injected dependencies.          Args:             redis: Redis c, Initialize with injected dependencies.          Args:             redis: Redis c, Hook for logging on failure. Cannot influence retry/DLQ decision. (+13 more)

### Community 3 - "Community 3"
Cohesion: 0.1
Nodes (18): expected_state(), handle(), MessageHandler, RabbitMQ transport adapter — MessageHandler ABC.  Subclasses implement `handle(c, ABC for RabbitMQ message handlers with idempotency enforcement.      Subclasses, ABC for RabbitMQ message handlers with idempotency enforcement.      Subclasses, Initialize with injected dependencies.          Args:             redis: Redis c, Initialize with injected dependencies.          Args:             redis: Redis c (+10 more)

### Community 4 - "Community 4"
Cohesion: 0.1
Nodes (30): AsyncStreamHandler, ABC for async Redis Stream handlers with idempotency enforcement.      Subclasse, Initialize with injected dependencies (keyword-only).          Args:, DLQRequired, Raised when a message must be routed to the dead-letter queue.      Distinct fro, Raised when a message must be routed to the dead-letter queue.      Distinct fro, AsyncStreamHandler, Exception (+22 more)

### Community 5 - "Community 5"
Cohesion: 0.09
Nodes (28): handle(), Async Redis Stream transport adapter -- AsyncStreamHandler ABC.  Architecturally, Full async gate + handle cycle for Redis Streams.          Args:             sto, Hook for logging on failure. Cannot influence retry/DLQ decision., async_check_retry_budget(), async_cleanup_and_increment(), async_idempotent_consumer(), Return True if retry budget remains (count < MAX_RETRIES).      Async equivalent (+20 more)

### Community 6 - "Community 6"
Cohesion: 0.08
Nodes (25): Adapters, aethon-idempotent-consumer, API summary, Atomic cleanup, code:python (from aethon_idempotent_consumer import MessageHandler, Handl), code:python (from aethon_idempotent_consumer import AsyncMessageHandler, ), code:python (from aethon_idempotent_consumer import StreamHandler, Handle), code:python (from aethon_idempotent_consumer import AsyncStreamHandler, H) (+17 more)

### Community 7 - "Community 7"
Cohesion: 0.19
Nodes (11): MessageHandler, _channel(), expected_state(), FailOnceHandler, _fake_redis(), Integration tests using fakeredis — round-trip through the full gate., Tracks handle() calls for test assertions., Fails on first call, succeeds on second. (+3 more)

### Community 8 - "Community 8"
Cohesion: 0.16
Nodes (8): HandlerContext, HandlerContext — immutable context passed to message handlers.  The snapshot is, Immutable context for message handlers.      Attributes:         story_id: story, Immutable context for message handlers.      Attributes:         story_id: story, Unit tests for HandlerContext., v0.2.0 additions: redis and message fields with defaults., TestHandlerContext, TestHandlerContextV020

### Community 9 - "Community 9"
Cohesion: 0.22
Nodes (6): expected_state(), handle(), Async RabbitMQ transport adapter — AsyncMessageHandler ABC.  For aio_pika consum, Logging-only hook. Cannot influence retry/DLQ behavior.          Uses raw string, Template Method — do not override.          Async to match aio_pika consumer loo, Internal processing — separated for OTel cleanup.

### Community 10 - "Community 10"
Cohesion: 0.2
Nodes (9): [0.1.0] - 2026-05-31, [0.2.0] - 2026-06-01, [0.3.0] - 2026-07-26, Added, Added, Added, Added, Changelog (+1 more)

## Knowledge Gaps
- **86 isolated node(s):** `v0.2.0: event kwarg populates ctx.message.`, `Records the ctx passed to handle for assertion.`, `GAP-02: MessageHandler.process_message must pass redis and message to HandlerCon`, `v0.2.0 additions: redis and message fields with defaults.`, `Records the ctx passed to handle for assertion.` (+81 more)
  These have ≤1 connection - possible missing edges or undocumented components.
- **14 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `HandlerContext` connect `Community 8` to `Community 0`, `Community 1`, `Community 2`, `Community 3`, `Community 4`, `Community 5`, `Community 7`, `Community 9`?**
  _High betweenness centrality (0.412) - this node is a cross-community bridge._
- **Why does `DLQRequired` connect `Community 4` to `Community 0`, `Community 2`, `Community 3`, `Community 5`?**
  _High betweenness centrality (0.164) - this node is a cross-community bridge._
- **Why does `MessageHandler` connect `Community 3` to `Community 0`, `Community 8`, `Community 4`, `Community 7`?**
  _High betweenness centrality (0.085) - this node is a cross-community bridge._
- **Are the 47 inferred relationships involving `HandlerContext` (e.g. with `ConcreteAsyncStream` and `FailingAsyncStream`) actually correct?**
  _`HandlerContext` has 47 INFERRED edges - model-reasoned connections that need verification._
- **Are the 25 inferred relationships involving `DLQRequired` (e.g. with `TestValidation` and `TestDedup`) actually correct?**
  _`DLQRequired` has 25 INFERRED edges - model-reasoned connections that need verification._
- **Are the 17 inferred relationships involving `idempotent_consumer()` (e.g. with `.test_rejects_non_string_story_id()` and `.test_rejects_non_string_trace_id()`) actually correct?**
  _`idempotent_consumer()` has 17 INFERRED edges - model-reasoned connections that need verification._
- **What connects `v0.2.0: event kwarg populates ctx.message.`, `Records the ctx passed to handle for assertion.`, `GAP-02: MessageHandler.process_message must pass redis and message to HandlerCon` to the rest of the system?**
  _86 weakly-connected nodes found - possible documentation gaps or missing edges._