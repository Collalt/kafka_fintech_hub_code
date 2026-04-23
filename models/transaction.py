from __future__ import annotations

from datetime import datetime
from typing import Literal, Optional

from pydantic import BaseModel, Field


TransactionType = Literal["purchase", "transfer", "payment"]


class Transaction(BaseModel):
    transaction_id: str
    user_id: str
    amount: float = Field(gt=0)
    currency: str = "RUB"
    type: TransactionType
    timestamp: datetime
    merchant_id: str
    location: str
    fraud_status: Optional[str] = None
    fraud_reason: Optional[str] = None


class StatusRequest(BaseModel):
    transaction_id: str
    correlation_id: str
    requested_at: datetime


class StatusReply(BaseModel):
    transaction_id: str
    correlation_id: str
    status: str
    source_topic: str
    responded_at: datetime
