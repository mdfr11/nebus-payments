"""Run inside the API container with the demo profile active."""

import asyncio
from datetime import datetime
from uuid import UUID, uuid4

import httpx
from sqlalchemy import select

from app.config import settings
from app.db import engine, sessions
from app.messaging import broker, dead_queue, events, new_payments
from app.models import OutboxEvent
from app.schemas import PaymentEvent

base_url = "http://api:8000/api/v1/payments"
receiver = "http://webhook-test:8001"
auth_header = {"X-API-Key": settings.api_key.get_secret_value()}


def payload(scenario: str) -> dict:
    return {
        "amount": "125.50",
        "currency": "RUB",
        "description": "Smoke test",
        "metadata": {"source": "nebus-test"},
        "webhook_url": f"{receiver}/hooks/{scenario}",
    }


async def submit(client: httpx.AsyncClient, key: str, body: dict) -> httpx.Response:
    return await client.post(base_url, headers={"Idempotency-Key": key}, json=body)


async def dead_letter_count() -> int:
    # A new declaration returns the current count. The management API numbers are delayed.
    queue = await broker.declare_queue(dead_queue)
    return (await queue.declare()).message_count


async def wait_for_calls(client: httpx.AsyncClient, payment_id: str, count: int) -> list:
    async with asyncio.timeout(25):
        while True:
            result = await client.get(f"{receiver}/received/{payment_id}")
            result.raise_for_status()
            calls = result.json()
            if len(calls) >= count:
                return calls
            await asyncio.sleep(0.25)


async def assert_saved_result(client: httpx.AsyncClient, payment_id: str, calls: list) -> None:
    result = await client.get(f"{base_url}/{payment_id}")
    result.raise_for_status()
    payment = result.json()
    assert payment["status"] in {"succeeded", "failed"}, payment
    assert payment["amount"] == "125.50", payment
    assert payment["processed_at"]
    assert all(call["payload"]["payment_id"] == payment_id for call in calls)
    assert all(call["payload"]["status"] == payment["status"] for call in calls)
    processed_at = datetime.fromisoformat(payment["processed_at"])
    assert all(
        datetime.fromisoformat(call["payload"]["processed_at"]) == processed_at for call in calls
    )


def assert_backoff(calls: list) -> None:
    timestamps = [datetime.fromisoformat(call["received_at"]) for call in calls]
    assert len(timestamps) == 3, calls
    assert (timestamps[1] - timestamps[0]).total_seconds() >= 0.9, calls
    assert (timestamps[2] - timestamps[1]).total_seconds() >= 1.9, calls


async def main() -> None:
    try:
        async with httpx.AsyncClient(headers=auth_header, timeout=8) as client:
            unauthorized = await client.get(f"{base_url}/{uuid4()}", headers={"X-API-Key": "wrong"})
            assert unauthorized.status_code == 401, unauthorized.text
            missing = await client.get(f"{base_url}/{uuid4()}")
            assert missing.status_code == 404, missing.text
            invalid = await submit(client, str(uuid4()), dict(payload("ok"), amount="1.001"))
            assert invalid.status_code == 422, invalid.text
            unstorable = await submit(
                client, str(uuid4()), dict(payload("ok"), metadata={"key": "\0"})
            )
            assert unstorable.status_code == 422, unstorable.text

            key = str(uuid4())
            body = payload("flaky")
            responses = await asyncio.gather(*(submit(client, key, body) for _ in range(8)))
            assert all(response.status_code == 202 for response in responses)
            ids = {response.json()["payment_id"] for response in responses}
            assert len(ids) == 1, ids
            payment_id = ids.pop()
            conflict = await submit(client, key, dict(body, amount="126.00"))
            assert conflict.status_code == 409, conflict.text
            calls = await wait_for_calls(client, payment_id, 3)
            assert_backoff(calls)
            await assert_saved_result(client, payment_id, calls)

            async with sessions() as session:
                event = (
                    await session.scalars(
                        select(OutboxEvent).where(OutboxEvent.payment_id == UUID(payment_id))
                    )
                ).one()
                assert event.published_at is not None

            print(
                "OK: auth, validation, 8 concurrent requests, one outbox event, and webhook retries"
            )

            # Copies start the webhook at most 3 seconds apart, so a slow receiver reveals them.
            duplicated = await submit(client, str(uuid4()), payload("slow"))
            duplicated_id = duplicated.json()["payment_id"]
            await broker.connect()
            for copied_id in (payment_id, duplicated_id, duplicated_id):
                await broker.publish(
                    PaymentEvent(payment_id=copied_id), exchange=events, queue=new_payments
                )

            before = await dead_letter_count()
            failed = await submit(client, str(uuid4()), payload("fail"))
            assert failed.status_code == 202, failed.text
            failed_id = failed.json()["payment_id"]
            failed_calls = await wait_for_calls(client, failed_id, 3)
            assert_backoff(failed_calls)
            await assert_saved_result(client, failed_id, failed_calls)

            async with asyncio.timeout(18):
                while await dead_letter_count() <= before:
                    await asyncio.sleep(0.5)

            replay_calls = (await client.get(f"{receiver}/received/{payment_id}")).json()
            assert replay_calls == calls, replay_calls
            assert len(await wait_for_calls(client, duplicated_id, 1)) == 1
            print("OK: message copies did not send a new webhook. A failed event reached the DLQ")
    finally:
        await broker.stop()
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
