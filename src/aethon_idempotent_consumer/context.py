"""HandlerContext — immutable context passed to message handlers.

The snapshot is a MappingProxyType (shallow immutable). Handlers receive
a frozen view of the Redis hash at gate time. Mutations go through
execute_transition(), never through the context.

See: HANDOFF-02, ADR-059.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any


@dataclass(frozen=True)
class HandlerContext:
    """Immutable context for message handlers.

    Attributes:
        story_id: story identifier.
        trace_id: message trace identifier.
        snapshot: frozen Redis hash state at gate time (shallow immutable).
        redis: injected Redis client (v0.2.0). Handlers use this for
            execute_transition() and other state operations.
        message: parsed message body or stream event dict (v0.2.0).
            For RabbitMQ: the parsed JSON body dict.
            For Redis Streams: the stream event dict (via event kwarg).
    """

    story_id: str
    trace_id: str
    snapshot: MappingProxyType
    redis: Any = field(default=None)
    message: Any = field(default=None)
