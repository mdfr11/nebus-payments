from contextlib import asynccontextmanager
from secrets import compare_digest
from typing import Annotated
from uuid import UUID

from fastapi import Depends, FastAPI, Header, HTTPException, Request, status
from fastapi.responses import JSONResponse
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import DataError

from app.config import settings
from app.db import engine, sessions
from app.models import OutboxEvent, Payment
from app.schemas import CreatePayment, PaymentAccepted, PaymentDetail


@asynccontextmanager
async def lifespan(_app: FastAPI):
    yield
    await engine.dispose()


def require_api_key(key: Annotated[str | None, Header(alias="X-API-Key")] = None) -> None:
    expected = settings.api_key.get_secret_value()
    if key is None or not compare_digest(key.encode(), expected.encode()):
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Invalid or missing X-API-Key")


# The documentation routes ignore app dependencies, so they would be open without a key.
app = FastAPI(openapi_url=None, lifespan=lifespan, dependencies=[Depends(require_api_key)])


@app.exception_handler(DataError)
async def reject_unstorable_data(_request: Request, _error: DataError) -> JSONResponse:
    # PostgreSQL cannot store some valid JSON input, for example "\u0000" in a string.
    return JSONResponse(
        {"detail": "Payload contains values that cannot be stored"},
        status.HTTP_422_UNPROCESSABLE_CONTENT,
    )


def same_request(payment: Payment, request: CreatePayment) -> bool:
    return (
        payment.amount == request.amount
        and payment.currency == request.currency
        and payment.description == request.description
        and payment.details == request.metadata
        and payment.webhook_url == str(request.webhook_url)
    )


@app.post("/api/v1/payments", status_code=status.HTTP_202_ACCEPTED)
async def create_payment(
    request: CreatePayment,
    key: Annotated[str, Header(alias="Idempotency-Key", min_length=1, max_length=128)],
) -> PaymentAccepted:
    async with sessions.begin() as session:
        statement = (
            insert(Payment)
            .values(
                amount=request.amount,
                currency=request.currency,
                description=request.description,
                details=request.metadata,
                idempotency_key=key,
                webhook_url=str(request.webhook_url),
            )
            .on_conflict_do_nothing(constraint="uq_payments_idempotency_key")
            .returning(Payment)
        )
        payment = await session.scalar(statement)
        if payment is None:
            payment = (
                await session.scalars(select(Payment).where(Payment.idempotency_key == key))
            ).one()
            if not same_request(payment, request):
                raise HTTPException(
                    status.HTTP_409_CONFLICT,
                    "Idempotency-Key already used with a different payload",
                )
        else:
            session.add(OutboxEvent(payment_id=payment.id))

        return PaymentAccepted(
            payment_id=payment.id, status=payment.status, created_at=payment.created_at
        )


@app.get("/api/v1/payments/{payment_id}")
async def get_payment(payment_id: UUID) -> PaymentDetail:
    async with sessions() as session:
        payment = await session.get(Payment, payment_id)
        if payment is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "Payment not found")

        return PaymentDetail(
            payment_id=payment.id,
            amount=payment.amount,
            currency=payment.currency,
            description=payment.description,
            metadata=payment.details,
            status=payment.status,
            idempotency_key=payment.idempotency_key,
            webhook_url=payment.webhook_url,
            created_at=payment.created_at,
            processed_at=payment.processed_at,
        )
