from __future__ import annotations

from dataclasses import dataclass

from aio_pika import ExchangeType
from aio_pika.abc import (
    AbstractChannel,
    AbstractExchange,
    AbstractQueue,
)

ORDER_CREATED_ROUTING_KEY = "order.created"
ORDER_DEAD_ROUTING_KEY = "order.dead"
DEFAULT_DELIVERY_LIMIT = 5


@dataclass(frozen=True)
class TopologyNames:
    """RabbitMQ topology names used by publisher and consumer."""

    exchange: str = "billing.events"
    dead_letter_exchange: str = "billing.events.dlx"
    queue: str = "billing.order-notifications"
    dead_letter_queue: str = "billing.order-notifications.dlq"
    routing_key: str = ORDER_CREATED_ROUTING_KEY
    dead_letter_routing_key: str = ORDER_DEAD_ROUTING_KEY
    delivery_limit: int = DEFAULT_DELIVERY_LIMIT

    @classmethod
    def with_prefix(cls, prefix: str) -> TopologyNames:
        return cls(
            exchange=f"{prefix}.events",
            dead_letter_exchange=f"{prefix}.events.dlx",
            queue=f"{prefix}.order-notifications",
            dead_letter_queue=f"{prefix}.order-notifications.dlq",
        )


@dataclass(frozen=True)
class TopologyHandles:
    exchange: AbstractExchange
    queue: AbstractQueue
    dead_letter_exchange: AbstractExchange
    dead_letter_queue: AbstractQueue


DEFAULT_TOPOLOGY = TopologyNames()


async def declare_topology(
    channel: AbstractChannel,
    names: TopologyNames = DEFAULT_TOPOLOGY,
) -> TopologyHandles:
    """Declare durable direct exchange, quorum main queue with DLX and quorum DLQ."""
    exchange = await channel.declare_exchange(
        names.exchange,
        ExchangeType.DIRECT,
        durable=True,
    )
    dead_letter_exchange = await channel.declare_exchange(
        names.dead_letter_exchange,
        ExchangeType.DIRECT,
        durable=True,
    )
    dead_letter_queue = await channel.declare_queue(
        names.dead_letter_queue,
        durable=True,
        arguments={"x-queue-type": "quorum"},
    )
    await dead_letter_queue.bind(
        dead_letter_exchange,
        routing_key=names.dead_letter_routing_key,
    )
    queue = await channel.declare_queue(
        names.queue,
        durable=True,
        arguments={
            "x-queue-type": "quorum",
            "x-delivery-limit": names.delivery_limit,
            "x-dead-letter-exchange": names.dead_letter_exchange,
            "x-dead-letter-routing-key": names.dead_letter_routing_key,
        },
    )
    await queue.bind(exchange, routing_key=names.routing_key)
    return TopologyHandles(
        exchange=exchange,
        queue=queue,
        dead_letter_exchange=dead_letter_exchange,
        dead_letter_queue=dead_letter_queue,
    )
