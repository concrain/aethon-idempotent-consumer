"""HandlerContext — immutable context passed to message handlers.

The snapshot is a MappingProxyType (shallow immutable). Handlers receive
a frozen view of the Redis hash at gate time. Mutations go through
execute_transition(), never through the context.

See: HANDOFF-02, ADR-059.
"""

from __future__ import annotations

from dataclasses import dataclass
from types import MappingProxyType


@dataclass(frozen=True)
class HandlerContext:
    """Immutable context for message handlers.

    Attributes:
        story_id: story identifier.
        trace_id: message trace identifier.
        snapshot: frozen Redis hash state at gate time (shallow immutable).
    """

    story_id: str
    trace_id: str
    snapshot: MappingProxyType
