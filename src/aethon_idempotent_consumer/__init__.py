"""aethon-idempotent-consumer: consume-side idempotency guards."""

from aethon_idempotent_consumer.adapters.async_rmq import AsyncMessageHandler
from aethon_idempotent_consumer.adapters.async_stream import AsyncStreamHandler
from aethon_idempotent_consumer.adapters.rmq import MessageHandler
from aethon_idempotent_consumer.adapters.stream import StreamHandler
from aethon_idempotent_consumer.context import HandlerContext
from aethon_idempotent_consumer.core import (
    MAX_RETRIES,
    DLQRequired,
    async_check_retry_budget,
    async_cleanup_and_increment,
    async_idempotent_consumer,
    check_retry_budget,
    cleanup_and_increment,
    idempotent_consumer,
)

__all__ = [
    "AsyncMessageHandler",
    "AsyncStreamHandler",
    "DLQRequired",
    "HandlerContext",
    "MAX_RETRIES",
    "MessageHandler",
    "StreamHandler",
    "async_check_retry_budget",
    "async_cleanup_and_increment",
    "async_idempotent_consumer",
    "check_retry_budget",
    "cleanup_and_increment",
    "idempotent_consumer",
]
