import uuid
import logging

from fastapi import APIRouter, Depends, Header, HTTPException, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import verify_api_key
from app.db.session import get_db
from app.models.outbox import OutboxEvent
from app.models.payment import Payment
from app.schemas.payment import PaymentCreate, PaymentCreateResponse, PaymentDetail

logger = logging.getLogger(__name__)

router = APIRouter(
    prefix="/api/v1/payments",
    tags=["payments"],
    dependencies=[Depends(verify_api_key)],
)


@router.post("", status_code=status.HTTP_202_ACCEPTED, response_model=PaymentCreateResponse)
async def create_payment(
    payment_data: PaymentCreate,
    idempotency_key: str = Header(..., alias="Idempotency-Key"),
    db: AsyncSession = Depends(get_db),
) -> PaymentCreateResponse:
    # Idempotency check — return existing payment if key already seen
    result = await db.execute(
        select(Payment).where(Payment.idempotency_key == idempotency_key)
    )
    existing = result.scalar_one_or_none()
    if existing:
        logger.info("Idempotent request for key=%s, returning existing payment %s", idempotency_key, existing.id)
        return PaymentCreateResponse(
            payment_id=existing.id,
            status=existing.status,
            created_at=existing.created_at,
        )

    payment_id = str(uuid.uuid4())
    payment = Payment(
        id=payment_id,
        amount=payment_data.amount,
        currency=payment_data.currency,
        description=payment_data.description,
        metadata_=payment_data.metadata or {},
        status="pending",
        idempotency_key=idempotency_key,
        webhook_url=payment_data.webhook_url,
    )

    outbox_event = OutboxEvent(
        id=str(uuid.uuid4()),
        event_type="payment.created",
        payload={"payment_id": payment_id},
        published=False,
    )

    # Atomic write: payment + outbox event in the same transaction
    db.add(payment)
    db.add(outbox_event)
    await db.commit()
    await db.refresh(payment)

    logger.info("Payment %s created with idempotency_key=%s", payment_id, idempotency_key)

    return PaymentCreateResponse(
        payment_id=payment.id,
        status=payment.status,
        created_at=payment.created_at,
    )


@router.get("/{payment_id}", response_model=PaymentDetail)
async def get_payment(
    payment_id: str,
    db: AsyncSession = Depends(get_db),
) -> PaymentDetail:
    result = await db.execute(select(Payment).where(Payment.id == payment_id))
    payment = result.scalar_one_or_none()

    if not payment:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Payment not found")

    return PaymentDetail(
        id=payment.id,
        amount=payment.amount,
        currency=payment.currency,
        description=payment.description,
        metadata=payment.metadata_,
        status=payment.status,
        idempotency_key=payment.idempotency_key,
        webhook_url=payment.webhook_url,
        created_at=payment.created_at,
        processed_at=payment.processed_at,
    )
