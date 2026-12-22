import asyncio
import logging
import random
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from uuid import UUID

import httpx
from faststream import AckPolicy, FastStream

from app.db import engine, sessions
from app.messaging import broker, declare_topology, events, new_payments, publish_outbox
from app.models import Payment
from app.schemas import PaymentEvent, PaymentStatus

logger = logging.getLogger(__name__)
MAX_ATTEMPTS = 3
http_client = httpx.AsyncClient(trust_env=False)


async def call_gateway() -> PaymentStatus:
    await asyncio.sleep(random.uniform(2, 5))
    return PaymentStatus.succeeded if random.random() < 0.9 else PaymentStatus.failed


async def send_webhook(payment: Payment) -> None:
    # The httpx timeout applies to each read. This one limits the whole request.
    async with (
        asyncio.timeout(5),
        # The stream leaves the response body unread. Its size is not under our control.
        http_client.stream(
            "POST",
            payment.webhook_url,
            json={
                "payment_id": str(payment.id),
                "amount": str(payment.amount),
                "currency": payment.currency,
                "status": payment.status,
                "processed_at": payment.processed_at.isoformat(),
            },
            headers={"Idempotency-Key": str(payment.id)},
        ) as response,
    ):
        # raise_for_status() would write the URL and its query string to the log.
        if not response.is_success:
            raise RuntimeError(f"Webhook returned HTTP {response.status_code}")


async def handle_payment(payment_id: UUID) -> None:
    # The row lock makes copies of the same message wait for each other.
    async with sessions.begin() as session:
        payment = await session.get_one(Payment, payment_id, with_for_update=True)
        if payment.status == PaymentStatus.pending:
            payment.status = await call_gateway()
            payment.processed_at = datetime.now(UTC)

    async with sessions.begin() as session:
        payment = await session.get_one(Payment, payment_id, with_for_update=True)
        if payment.webhook_delivered_at is None:
            await send_webhook(payment)
            payment.webhook_delivered_at = datetime.now(UTC)


@broker.subscriber(new_payments, events, ack_policy=AckPolicy.REJECT_ON_ERROR)
async def consume(event: PaymentEvent) -> None:
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            await handle_payment(event.payment_id)
            return
        except Exception as error:
            logger.warning(
                "Attempt %s/%s failed for payment %s (%s)",
                attempt,
                MAX_ATTEMPTS,
                event.payment_id,
                type(error).__name__,
            )
            if attempt == MAX_ATTEMPTS:
                raise  # FastStream rejects the message and RabbitMQ moves it to the DLQ.
            await asyncio.sleep(2 ** (attempt - 1))


@asynccontextmanager
async def lifespan():
    await broker.connect()
    await declare_topology()
    publisher = asyncio.create_task(publish_outbox())
    yield
    publisher.cancel()
    await asyncio.gather(publisher, return_exceptions=True)
    await http_client.aclose()
    await engine.dispose()


app = FastStream(broker, lifespan=lifespan)

if __name__ == "__main__":
    logging.basicConfig(format="%(levelname)s %(name)s: %(message)s")
    asyncio.run(app.run())
