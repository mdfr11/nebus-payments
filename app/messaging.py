import asyncio
import logging
from datetime import UTC, datetime

from faststream.rabbit import Channel, QueueType, RabbitBroker, RabbitExchange, RabbitQueue
from sqlalchemy import select

from app.config import settings
from app.db import sessions
from app.models import OutboxEvent
from app.schemas import PaymentEvent

logger = logging.getLogger(__name__)

events = RabbitExchange("payments.events", durable=True)
dead_letters = RabbitExchange("payments.dead", durable=True)
dead_queue = RabbitQueue("payments.dlq", durable=True, queue_type=QueueType.QUORUM)
new_payments = RabbitQueue(
    "payments.new",
    durable=True,
    queue_type=QueueType.QUORUM,
    arguments={
        "x-dead-letter-exchange": dead_letters.name,
        "x-dead-letter-routing-key": dead_queue.name,
        # RabbitMQ requires reject-publish for at-least-once dead lettering.
        "x-dead-letter-strategy": "at-least-once",
        "x-overflow": "reject-publish",
    },
)
broker = RabbitBroker(
    settings.rabbitmq_url,
    default_channel=Channel(prefetch_count=10, on_return_raises=True),
    graceful_timeout=25,
)


async def declare_topology() -> None:
    for exchange, queue in ((dead_letters, dead_queue), (events, new_payments)):
        declared_exchange = await broker.declare_exchange(exchange)
        declared_queue = await broker.declare_queue(queue)
        await declared_queue.bind(declared_exchange, routing_key=queue.name)


async def publish_next_event() -> bool:
    async with sessions.begin() as session:
        event = await session.scalar(
            select(OutboxEvent)
            .where(OutboxEvent.published_at.is_(None))
            .order_by(OutboxEvent.created_at, OutboxEvent.id)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        if event is None:
            return False

        # The call returns after the broker confirms the message.
        await broker.publish(
            PaymentEvent(payment_id=event.payment_id),
            queue=new_payments,
            exchange=events,
            message_id=str(event.id),
            persist=True,
            timeout=5,
        )
        event.published_at = datetime.now(UTC)
        return True


async def publish_outbox() -> None:
    while True:
        try:
            if not await publish_next_event():
                await asyncio.sleep(0.25)
        except Exception:
            logger.exception("Outbox publication failed. The event remains pending.")
            await asyncio.sleep(2)
