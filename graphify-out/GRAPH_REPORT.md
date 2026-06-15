# Graph Report - idempotent-consumer  (2026-06-14)

## Corpus Check
- 15 files · ~6,687 words
- Verdict: corpus is large enough that graph structure adds value.

## Summary
- 283 nodes · 527 edges · 23 communities (11 shown, 12 thin omitted)
- Extraction: 80% EXTRACTED · 20% INFERRED · 0% AMBIGUOUS · INFERRED: 107 edges (avg confidence: 0.62)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `3ba2872d`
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

## God Nodes (most connected - your core abstractions)
1. `HandlerContext` - 42 edges
2. `idempotent_consumer()` - 21 edges
3. `_make_message()` - 19 edges
4. `_redis()` - 19 edges
5. `DLQRequired` - 19 edges
6. `_body()` - 18 edges
7. `ConcreteAsync` - 17 edges
8. `MessageHandler` - 17 edges
9. `AsyncMessageHandler` - 16 edges
10. `StreamHandler` - 13 edges

## Surprising Connections (you probably didn't know these)
- `ConcreteStream` --uses--> `StreamHandler`  [INFERRED]
  tests/test_stream_adapter.py → src/aethon_idempotent_consumer/adapters/stream.py
- `ConcreteStream` --uses--> `HandlerContext`  [INFERRED]
  tests/test_stream_adapter.py → src/aethon_idempotent_consumer/context.py
- `FailingStream` --uses--> `StreamHandler`  [INFERRED]
  tests/test_stream_adapter.py → src/aethon_idempotent_consumer/adapters/stream.py
- `FailingStream` --uses--> `HandlerContext`  [INFERRED]
  tests/test_stream_adapter.py → src/aethon_idempotent_consumer/context.py
- `TestConstructorValidation` --uses--> `StreamHandler`  [INFERRED]
  tests/test_stream_adapter.py → src/aethon_idempotent_consumer/adapters/stream.py

## Communities (23 total, 12 thin omitted)

### Community 0 - "Community 0"
Cohesion: 0.15
Nodes (29): AsyncMessageHandler, _body(), ConcreteAsync, FailingAsync, _make_message(), Unit tests for AsyncMessageHandler (aio_pika adapter)., Records the ctx passed to handle for assertion., Build a mock aio_pika message. (+21 more)

### Community 1 - "Community 1"
Cohesion: 0.08
Nodes (21): AsyncMessageHandler, handle(), Async RabbitMQ transport adapter — AsyncMessageHandler ABC.  For aio_pika consum, Logging-only hook. Cannot influence retry/DLQ behavior.          Uses raw string, Template Method — do not override.          Async to match aio_pika consumer loo, Internal processing — separated for OTel cleanup., ABC for aio_pika message handlers with idempotency enforcement.      Subclasses, Initialize with injected dependencies.          Args:             redis: Redis c (+13 more)

### Community 2 - "Community 2"
Cohesion: 0.13
Nodes (12): DLQRequired, Raised when a message must be routed to the dead-letter queue.      Distinct fro, Raised when a message must be routed to the dead-letter queue.      Distinct fro, Exception, StreamHandler, ConcreteStream, FailingStream, Unit tests for Redis Stream StreamHandler adapter. (+4 more)

### Community 3 - "Community 3"
Cohesion: 0.13
Nodes (10): MessageHandler, ConcreteHandler, FailingHandler, Unit tests for RabbitMQ MessageHandler adapter., GAP-02: MessageHandler.process_message must pass redis and message to HandlerCon, Records the ctx passed to handle for assertion., RecordingHandler, TestConstructorValidation (+2 more)

### Community 4 - "Community 4"
Cohesion: 0.11
Nodes (11): _dedup_key(), idempotent_consumer(), Execute the dedup -> guard -> snapshot gate.      Args:         redis: Redis cli, Execute the dedup -> guard -> snapshot gate.      Args:         redis: Redis cli, Story-scoped dedup key with hash tag for cluster slot., Story-scoped dedup key with hash tag for cluster slot., Unit tests for core gate function, retry budget, and cleanup., TestDedup (+3 more)

### Community 5 - "Community 5"
Cohesion: 0.08
Nodes (23): Adapters, aethon-idempotent-consumer, API summary, Atomic cleanup, code:python (from aethon_idempotent_consumer import MessageHandler, Handl), code:python (from aethon_idempotent_consumer import AsyncMessageHandler, ), code:python (from aethon_idempotent_consumer import StreamHandler, Handle), code:mermaid (flowchart TD) (+15 more)

### Community 6 - "Community 6"
Cohesion: 0.12
Nodes (12): check_retry_budget(), cleanup_and_increment(), Consume-side idempotency gate: dedup -> guard -> snapshot.  The gate function en, Story-scoped retry counter with hash tag for cluster slot., Story-scoped retry counter with hash tag for cluster slot., Return True if retry budget remains (count < MAX_RETRIES).      Args:         re, Return True if retry budget remains (count < MAX_RETRIES).      Args:         re, Atomically delete dedup key and increment retry counter.      Returns the new re (+4 more)

### Community 7 - "Community 7"
Cohesion: 0.18
Nodes (9): _channel(), FailOnceHandler, _fake_redis(), Integration tests using fakeredis — round-trip through the full gate., Tracks handle() calls for test assertions., Fails on first call, succeeds on second., Minimal channel mock with ack/nack., TestRoundTrip (+1 more)

### Community 8 - "Community 8"
Cohesion: 0.14
Nodes (11): handle(), MessageHandler, RabbitMQ transport adapter — MessageHandler ABC.  Subclasses implement `handle(c, ABC for RabbitMQ message handlers with idempotency enforcement.      Subclasses, ABC for RabbitMQ message handlers with idempotency enforcement.      Subclasses, Initialize with injected dependencies.          Args:             redis: Redis c, Initialize with injected dependencies.          Args:             redis: Redis c, Hook for logging on failure. Cannot influence retry/DLQ decision. (+3 more)

### Community 9 - "Community 9"
Cohesion: 0.14
Nodes (11): handle(), Redis Stream transport adapter — StreamHandler ABC.  Same gate as MessageHandler, ABC for Redis Stream handlers with idempotency enforcement.      Subclasses must, ABC for Redis Stream handlers with idempotency enforcement.      Subclasses must, Initialize with injected dependencies.          Args:             redis: Redis c, Initialize with injected dependencies.          Args:             redis: Redis c, Hook for logging on failure. Cannot influence retry/DLQ decision., Hook for logging on failure. Cannot influence retry/DLQ decision. (+3 more)

### Community 10 - "Community 10"
Cohesion: 0.29
Nodes (6): [0.1.0] - 2026-05-31, [0.2.0] - 2026-06-01, Added, Added, Changelog, Fixed

## Knowledge Gaps
- **85 isolated node(s):** `Unit tests for Redis Stream StreamHandler adapter.`, `v0.2.0: event kwarg populates ctx.message.`, `Unit tests for core gate function, retry budget, and cleanup.`, `Unit tests for RabbitMQ MessageHandler adapter.`, `Records the ctx passed to handle for assertion.` (+80 more)
  These have ≤1 connection - possible missing edges or undocumented components.
- **12 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `HandlerContext` connect `Community 1` to `Community 0`, `Community 2`, `Community 3`, `Community 7`, `Community 8`, `Community 9`?**
  _High betweenness centrality (0.416) - this node is a cross-community bridge._
- **Why does `DLQRequired` connect `Community 2` to `Community 8`, `Community 9`, `Community 4`, `Community 6`?**
  _High betweenness centrality (0.118) - this node is a cross-community bridge._
- **Why does `MessageHandler` connect `Community 8` to `Community 1`, `Community 2`, `Community 3`, `Community 7`?**
  _High betweenness centrality (0.109) - this node is a cross-community bridge._
- **Are the 39 inferred relationships involving `HandlerContext` (e.g. with `ConcreteStream` and `FailingStream`) actually correct?**
  _`HandlerContext` has 39 INFERRED edges - model-reasoned connections that need verification._
- **Are the 17 inferred relationships involving `idempotent_consumer()` (e.g. with `.test_rejects_non_string_story_id()` and `.test_rejects_non_string_trace_id()`) actually correct?**
  _`idempotent_consumer()` has 17 INFERRED edges - model-reasoned connections that need verification._
- **Are the 14 inferred relationships involving `DLQRequired` (e.g. with `ConcreteStream` and `FailingStream`) actually correct?**
  _`DLQRequired` has 14 INFERRED edges - model-reasoned connections that need verification._
- **What connects `Unit tests for Redis Stream StreamHandler adapter.`, `v0.2.0: event kwarg populates ctx.message.`, `Unit tests for core gate function, retry budget, and cleanup.` to the rest of the system?**
  _85 weakly-connected nodes found - possible documentation gaps or missing edges._