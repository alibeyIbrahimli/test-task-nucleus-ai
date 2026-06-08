"""Persistence layer behind a small interface.

Why an interface? The dedup rule is the heart of "process each event once".
The production implementation leans on Postgres `INSERT ... ON CONFLICT DO
NOTHING`, but a hard requirement is a *unit test for dedup that doesn't need
Docker*. So we define one contract and give it two implementations:

* `InMemoryStore`  — a dict; used by the dedup unit test.
* `PostgresStore`  — the real thing.

Both honour the same contract: `add_transaction` returns True if the row was
newly inserted, False if `id` already existed (a duplicate).
"""
from __future__ import annotations

from decimal import Decimal
from typing import Protocol

from app.models import StoredTransaction, TransactionEvent, UserSummary

# Note: `asyncpg` is imported lazily inside PostgresStore so that the in-memory
# store (and the dedup unit test) work without the DB driver installed.


class Store(Protocol):
    async def add_transaction(
        self, event: TransactionEvent, amount_usd: Decimal
    ) -> bool:
        """Insert; return True if new, False if `id` already stored."""
        ...

    async def get_summary(self, user_id: str) -> UserSummary: ...

    async def get_transactions(
        self,
        user_id: str,
        *,
        ts_from=None,
        ts_to=None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[StoredTransaction]: ...


class InMemoryStore:
    """Dict-backed store. Used by tests; not used in production."""

    def __init__(self) -> None:
        self._rows: dict[str, StoredTransaction] = {}

    async def add_transaction(
        self, event: TransactionEvent, amount_usd: Decimal
    ) -> bool:
        if event.id in self._rows:  # dedup by id
            return False
        self._rows[event.id] = StoredTransaction(
            id=event.id,
            user_id=event.user_id,
            amount=event.amount,
            currency=event.currency,
            amount_usd=amount_usd,
            timestamp=event.timestamp,
        )
        return True

    async def get_summary(self, user_id: str) -> UserSummary:
        rows = [r for r in self._rows.values() if r.user_id == user_id]
        total = sum((r.amount_usd for r in rows), Decimal("0.00"))
        return UserSummary(
            user_id=user_id, total_usd=total, transaction_count=len(rows)
        )

    async def get_transactions(
        self, user_id, *, ts_from=None, ts_to=None, limit=50, offset=0
    ) -> list[StoredTransaction]:
        rows = [r for r in self._rows.values() if r.user_id == user_id]
        if ts_from is not None:
            rows = [r for r in rows if r.timestamp >= ts_from]
        if ts_to is not None:
            rows = [r for r in rows if r.timestamp <= ts_to]
        rows.sort(key=lambda r: r.timestamp, reverse=True)
        return rows[offset : offset + limit]


SCHEMA = """
CREATE TABLE IF NOT EXISTS transactions (
    id          TEXT PRIMARY KEY,
    user_id     TEXT NOT NULL,
    amount      NUMERIC(20, 4) NOT NULL,   -- original amount, keep precision
    currency    TEXT NOT NULL,
    amount_usd  NUMERIC(20, 2) NOT NULL,   -- USD, already rounded to cents
    event_ts    TIMESTAMPTZ NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_txn_user_ts ON transactions (user_id, event_ts DESC);
"""


class PostgresStore:
    """asyncpg-backed store. Dedup is enforced by the `id` PRIMARY KEY."""

    def __init__(self, pool) -> None:
        self._pool = pool

    @classmethod
    async def connect(cls, dsn: str) -> "PostgresStore":
        import asyncpg

        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=10)
        async with pool.acquire() as conn:
            await conn.execute(SCHEMA)
        return cls(pool)

    async def close(self) -> None:
        await self._pool.close()

    async def add_transaction(
        self, event: TransactionEvent, amount_usd: Decimal
    ) -> bool:
        # ON CONFLICT DO NOTHING makes the insert idempotent: a redelivered
        # event hits the existing PK and inserts nothing. The RETURNING row is
        # NULL on conflict, which is exactly our "was this new?" signal.
        row = await self._pool.fetchrow(
            """
            INSERT INTO transactions
                (id, user_id, amount, currency, amount_usd, event_ts)
            VALUES ($1, $2, $3, $4, $5, $6)
            ON CONFLICT (id) DO NOTHING
            RETURNING id
            """,
            event.id,
            event.user_id,
            event.amount,
            event.currency,
            amount_usd,
            event.timestamp,
        )
        return row is not None

    async def get_summary(self, user_id: str) -> UserSummary:
        row = await self._pool.fetchrow(
            """
            SELECT COALESCE(SUM(amount_usd), 0) AS total_usd,
                   COUNT(*)                     AS cnt
            FROM transactions
            WHERE user_id = $1
            """,
            user_id,
        )
        return UserSummary(
            user_id=user_id,
            total_usd=row["total_usd"],
            transaction_count=row["cnt"],
        )

    async def get_transactions(
        self,
        user_id: str,
        *,
        ts_from=None,
        ts_to=None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[StoredTransaction]:
        # Build the WHERE clause dynamically but with bound params only
        # ($1, $2, ...) — never string-interpolate user input into SQL.
        clauses = ["user_id = $1"]
        params: list = [user_id]
        if ts_from is not None:
            params.append(ts_from)
            clauses.append(f"event_ts >= ${len(params)}")
        if ts_to is not None:
            params.append(ts_to)
            clauses.append(f"event_ts <= ${len(params)}")
        params.extend([limit, offset])
        sql = f"""
            SELECT id, user_id, amount, currency, amount_usd, event_ts
            FROM transactions
            WHERE {' AND '.join(clauses)}
            ORDER BY event_ts DESC
            LIMIT ${len(params) - 1} OFFSET ${len(params)}
        """
        rows = await self._pool.fetch(sql, *params)
        return [
            StoredTransaction(
                id=r["id"],
                user_id=r["user_id"],
                amount=r["amount"],
                currency=r["currency"],
                amount_usd=r["amount_usd"],
                timestamp=r["event_ts"],
            )
            for r in rows
        ]
