"""aethon-idempotent-consumer: consume-side idempotency guards."""

from aethon_idempotent_consumer.adapters.async_rmq import AsyncMessageHandler
from aethon_idempotent_consumer.adapters.rmq import MessageHandler
from aethon_idempotent_consumer.adapters.stream import StreamHandler
from aethon_idempotent_consumer.context import HandlerContext
from aethon_idempotent_consumer.core import (
    MAX_RETRIES,
    DLQRequired,
    check_retry_budget,
    cleanup_and_increment,
    idempotent_consumer,
)

__all__ = [
    "AsyncMessageHandler",
    "DLQRequired",
    "HandlerContext",
    "MAX_RETRIES",
    "MessageHandler",
    "StreamHandler",
    "check_retry_budget",
    "cleanup_and_increment",
    "idempotent_consumer",
]
