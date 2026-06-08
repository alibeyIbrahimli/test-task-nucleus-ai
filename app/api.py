"""HTTP API (ingest + queries).

Ingest path is intentionally thin: validate -> publish -> 202. All the heavy
work (conversion, dedup, storage) happens asynchronously in the consumer, which
keeps the endpoint fast enough for ~1k events/sec bursts.

Durability note: if the broker is unavailable we return 503 (not 202). We never
accept-then-drop — a 503 tells the client to retry, so no event is silently
lost at ingest.
"""
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Optional

from fastapi import FastAPI, HTTPException, Query, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from app import config, metrics
from app.broker import Broker
from app.models import TransactionEvent, TransactionPage, UserSummary
from app.store import PostgresStore

MAX_PAGE = 200
DEFAULT_PAGE = 50


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.store = await PostgresStore.connect(config.DATABASE_URL)
    app.state.broker = await Broker.connect()
    try:
        yield
    finally:
        await app.state.broker.close()
        await app.state.store.close()


# Tags group the endpoints into sections in the Swagger UI (/docs).
TAGS = [
    {"name": "Ingest", "description": "Submit transaction events for processing."},
    {"name": "Queries", "description": "Read processed results per user."},
    {"name": "Ops", "description": "Health and Prometheus metrics."},
]

app = FastAPI(
    title="Transaction Events",
    version="1.0.0",
    summary="Async transaction ingest → dedup → FX-to-USD → query.",
    description=(
        "Post events to **/events**; a worker deduplicates by `id`, converts the "
        "amount to USD, and stores it. Query per-user totals and transactions "
        "below. Use **Try it out** on `POST /events`, then the GET endpoints.\n\n"
        "Interactive docs: **/docs** (Swagger) · **/redoc** · schema at "
        "**/openapi.json**."
    ),
    openapi_tags=TAGS,
    lifespan=lifespan,
)


@app.get("/health", tags=["Ops"], summary="Liveness check")
async def health():
    return {"status": "ok"}


@app.get("/metrics", tags=["Ops"], summary="Prometheus metrics")
async def prometheus_metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post(
    "/events",
    status_code=202,
    tags=["Ingest"],
    summary="Submit a transaction event",
    responses={
        202: {"description": "Accepted and published for async processing"},
        422: {"description": "Validation error (bad amount/currency/timestamp)"},
        503: {"description": "Queue unavailable — retry (event was not accepted)"},
    },
)
async def ingest_event(event: TransactionEvent):
    """Accept an event and publish it for async processing.

    Returns **202** once the broker confirms the publish — not after storage, so
    the transaction may not be queryable for a moment. Returns **503** (never
    202) if the broker is down, so the client knows to retry.
    """
    try:
        await app.state.broker.publish(event)
    except Exception:
        # Broker down: refuse the event so the client retries (no silent loss).
        metrics.EVENTS_ENQUEUE_FAILED.inc()
        raise HTTPException(status_code=503, detail="queue unavailable, retry")
    metrics.EVENTS_RECEIVED.inc()
    return {"status": "accepted", "id": event.id}


@app.get(
    "/users/{user_id}/summary",
    response_model=UserSummary,
    tags=["Queries"],
    summary="Per-user total USD + transaction count",
)
async def user_summary(user_id: str):
    return await app.state.store.get_summary(user_id)


@app.get(
    "/users/{user_id}/transactions",
    response_model=TransactionPage,
    tags=["Queries"],
    summary="Per-user transactions (paginated, time-filtered)",
)
async def user_transactions(
    user_id: str,
    from_: Optional[datetime] = Query(default=None, alias="from"),
    to: Optional[datetime] = Query(default=None),
    limit: int = Query(default=DEFAULT_PAGE, ge=1, le=MAX_PAGE),
    offset: int = Query(default=0, ge=0),
):
    """Paginated transaction list. `from`/`to` filter on the event timestamp.

    Pagination is limit/offset — simplest to explain and adequate at this
    scale; see the README for the keyset alternative at 10x load.
    """
    items = await app.state.store.get_transactions(
        user_id, ts_from=from_, ts_to=to, limit=limit, offset=offset
    )
    return TransactionPage(
        user_id=user_id,
        limit=limit,
        offset=offset,
        count=len(items),
        items=items,
    )
