"""Unit tests for dedup-by-id.

Uses InMemoryStore so the test needs no Docker/Postgres. Both store
implementations share the same contract (see app/store.py):
`add_transaction` returns True for a new id, False for a duplicate.
"""
from datetime import datetime, timezone
from decimal import Decimal

import pytest

from app.models import TransactionEvent
from app.store import InMemoryStore

pytestmark = pytest.mark.asyncio


def _event(txn_id: str, user_id: str = "u1", amount: str = "10.00") -> TransactionEvent:
    return TransactionEvent(
        id=txn_id,
        user_id=user_id,
        amount=Decimal(amount),
        currency="USD",
        timestamp=datetime(2026, 1, 1, tzinfo=timezone.utc),
    )


async def test_first_insert_is_new():
    store = InMemoryStore()
    assert await store.add_transaction(_event("tx1"), Decimal("10.00")) is True


async def test_duplicate_id_is_rejected():
    store = InMemoryStore()
    ev = _event("tx1")
    assert await store.add_transaction(ev, Decimal("10.00")) is True
    # Same id again -> duplicate, not inserted.
    assert await store.add_transaction(ev, Decimal("10.00")) is False


async def test_dedup_does_not_double_count_summary():
    store = InMemoryStore()
    ev = _event("tx1", amount="25.00")
    await store.add_transaction(ev, Decimal("25.00"))
    await store.add_transaction(ev, Decimal("25.00"))  # redelivered duplicate
    summary = await store.get_summary("u1")
    assert summary.transaction_count == 1
    assert summary.total_usd == Decimal("25.00")


async def test_distinct_ids_both_stored():
    store = InMemoryStore()
    assert await store.add_transaction(_event("tx1"), Decimal("10.00")) is True
    assert await store.add_transaction(_event("tx2"), Decimal("10.00")) is True
    summary = await store.get_summary("u1")
    assert summary.transaction_count == 2
