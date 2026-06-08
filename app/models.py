"""Pydantic models = the validated shape of data crossing the API boundary."""
from datetime import datetime
from decimal import Decimal

from pydantic import BaseModel, Field, field_validator


class TransactionEvent(BaseModel):
    """An incoming transaction event.

    `amount` is parsed as Decimal (never float) because this is money — float
    rounding errors are unacceptable. Pydantic accepts JSON strings or numbers
    and coerces to Decimal.
    """

    id: str = Field(min_length=1, description="Idempotency key; dedup is by this id")
    user_id: str = Field(min_length=1)
    amount: Decimal = Field(gt=0, description="Original amount, > 0")
    currency: str = Field(description="3-letter ISO code, e.g. EUR")
    timestamp: datetime = Field(description="Event time, ISO-8601")

    # Prefills the Swagger "Try it out" body with a valid sample payload.
    model_config = {
        "json_schema_extra": {
            "examples": [
                {
                    "id": "tx-1",
                    "user_id": "u-42",
                    "amount": "100.00",
                    "currency": "EUR",
                    "timestamp": "2026-06-08T12:00:00Z",
                }
            ]
        }
    }

    @field_validator("currency")
    @classmethod
    def normalise_currency(cls, v: str) -> str:
        v = v.strip().upper()
        if len(v) != 3 or not v.isalpha():
            raise ValueError("currency must be a 3-letter code, e.g. USD")
        return v


class StoredTransaction(BaseModel):
    """A transaction as persisted (original + converted USD amount)."""

    id: str
    user_id: str
    amount: Decimal
    currency: str
    amount_usd: Decimal
    timestamp: datetime


class UserSummary(BaseModel):
    user_id: str
    total_usd: Decimal
    transaction_count: int


class TransactionPage(BaseModel):
    user_id: str
    limit: int
    offset: int
    count: int
    items: list[StoredTransaction]
