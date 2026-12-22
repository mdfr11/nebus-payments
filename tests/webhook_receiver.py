"""Local webhook receiver. Runs only with the Compose demo profile."""

import asyncio
from collections import defaultdict
from datetime import UTC, datetime

from fastapi import FastAPI, Header, Request, Response

app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
received = defaultdict(list)


@app.post("/hooks/{scenario}")
async def receive(
    scenario: str, request: Request, idempotency_key: str = Header(alias="Idempotency-Key")
) -> Response:
    events = received[idempotency_key]
    events.append(
        {
            "received_at": datetime.now(UTC).isoformat(),
            "payload": await request.json(),
        }
    )
    if scenario == "slow":
        await asyncio.sleep(4)
    if scenario == "fail" or (scenario == "flaky" and len(events) < 3):
        return Response(status_code=503)
    return Response(status_code=204)


@app.get("/received/{payment_id}")
async def history(payment_id: str) -> list:
    return received.get(payment_id, [])
