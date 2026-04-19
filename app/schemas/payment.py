from decimal import Decimal
from datetime import datetime
from typing import Any, Literal, Optional

from pydantic import BaseModel, field_validator


class PaymentCreate(BaseModel):
    amount: Decimal
    currency: Literal["RUB", "USD", "EUR"]
    description: str
    metadata: Optional[dict[str, Any]] = {}
    webhook_url: Optional[str] = None

    @field_validator("amount")
    @classmethod
    def amount_must_be_positive(cls, v: Decimal) -> Decimal:
        if v <= 0:
            raise ValueError("amount must be positive")
        return v


class PaymentCreateResponse(BaseModel):
    payment_id: str
    status: str
    created_at: datetime


class PaymentDetail(BaseModel):
    id: str
    amount: Decimal
    currency: str
    description: str
    metadata: Optional[dict[str, Any]] = {}
    status: str
    idempotency_key: str
    webhook_url: Optional[str] = None
    created_at: datetime
    processed_at: Optional[datetime] = None

    model_config = {"from_attributes": True}
