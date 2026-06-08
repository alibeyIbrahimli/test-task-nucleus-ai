# Async Transaction Event Service

An HTTP service that ingests transaction events, processes them asynchronously
through a queue (deduplicate → convert to USD → store), and exposes query +
metrics endpoints.

```
        POST /events                  RabbitMQ                     Postgres
client ───────────────▶  API  ──────▶ [transactions] ─────▶  consumer  ──▶  transactions
                          │                  │ nack(requeue=False)  │
                  202 / 503 (retry)          │  or x-delivery-limit │ dedup + FX convert
                          │                  ▼                      │
        GET /users/{id}/summary        [transactions.dlq]  ◀────────┘  (poison / over-limit)
        GET /users/{id}/transactions
```

## Components

| Service    | Role                                                            |
|------------|-----------------------------------------------------------------|
| `api`      | FastAPI. Validates events, publishes them, serves the query APIs|
| `consumer` | Worker. Reads the queue, dedups, converts to USD, stores        |
| `rabbitmq` | The durable queue + dead-letter queue (DLQ)                     |
| `postgres` | Stores processed transactions (dedup enforced by primary key)   |

## Run it

```bash
docker compose up --build
```

Interactive API docs (Swagger UI): <http://localhost:8000/docs> — click **Try it
out** to call any endpoint; `POST /events` comes prefilled with a sample event.
ReDoc at `/redoc`, raw schema at `/openapi.json`.

RabbitMQ management UI: <http://localhost:15672> (user `app` / pass `app`) — use
it to watch the `transactions` and `transactions.dlq` queues live.

```bash
# Ingest an event
curl -X POST localhost:8000/events -H 'content-type: application/json' -d '{
  "id": "tx-1", "user_id": "u-42", "amount": "100.00",
  "currency": "EUR", "timestamp": "2026-06-08T12:00:00Z"
}'

# Send the SAME id again — it is deduplicated, summary stays the same.
curl -X POST localhost:8000/events -H 'content-type: application/json' -d '{
  "id": "tx-1", "user_id": "u-42", "amount": "100.00",
  "currency": "EUR", "timestamp": "2026-06-08T12:00:00Z"
}'

curl localhost:8000/users/u-42/summary
# {"user_id":"u-42","total_usd":"108.00","transaction_count":1}

curl "localhost:8000/users/u-42/transactions?limit=10&from=2026-06-01T00:00:00Z"

# Metrics
curl localhost:8000/metrics      # API counters
curl localhost:8001/metrics      # consumer counters + queue/DLQ depth
```

### Run the tests

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
pytest
```

The required unit tests (`tests/test_dedup.py`, `tests/test_currency.py`) are
pure — no Docker, DB, or broker needed.

## API

| Method | Path                                         | Notes                                   |
|--------|----------------------------------------------|-----------------------------------------|
| POST   | `/events`                                    | 202 accepted; **503** if broker is down |
| GET    | `/users/{user_id}/summary`                   | total USD + transaction count           |
| GET    | `/users/{user_id}/transactions?from=&to=`    | paginated (`limit`≤200, `offset`)       |
| GET    | `/metrics`                                   | Prometheus (API process)                |
| GET    | `/health`                                    | liveness                                |

`from`/`to` are ISO-8601 timestamps filtering on the **event** timestamp.

## Delivery guarantee: at-least-once delivery, effectively-once processing

I chose **at-least-once delivery** and made processing **idempotent**, which
gives exactly-once *effect* without distributed-transaction machinery.

- **Delivery** is at-least-once: the consumer manually `ack`s each message only
  after it's stored. If a worker dies mid-processing, RabbitMQ automatically
  requeues its unacked messages — nothing is lost, but a message can be
  delivered more than once.
- **Processing is idempotent**, so duplicates are harmless: the store does
  `INSERT ... ON CONFLICT (id) DO NOTHING`. A redelivered event hits the
  existing primary key, changes nothing, and is counted as a *duplicate* (not a
  processed event, so metrics don't double-count).

Why not exactly-once delivery? True exactly-once across a queue + a database
requires a transactional outbox/2PC — a lot of complexity for no extra
correctness here, since dedup-by-id already makes reprocessing a no-op.

### "Do not lose events" — and never loop forever

There are three failure modes, each handled explicitly:

1. **Broker unavailable at ingest** — `POST /events` publishes with publisher
   confirms and a timeout, so a down broker returns **503** (never 202). The
   client must retry; we never accept-then-drop.

2. **Downstream blip during processing** (DB or rate provider briefly down) —
   the consumer retries in-handler with exponential backoff (`MAX_RETRIES`,
   `BACKOFF_BASE_SECONDS`…). If it still fails it `nack`s with requeue, and
   RabbitMQ redelivers. The in-handler backoff is what *spaces out* those
   redeliveries so a brief blip doesn't burn through the redelivery budget.

3. **A message that can never succeed** — this is the important one. We cannot
   always tell clean data from poison, so there are two layers:
   - **Known-bad data → DLQ on the first failure.** A parse/validation error or
     an unknown currency is raised as a `PermanentError`; the consumer
     `nack(requeue=False)`s it, and RabbitMQ routes it via the dead-letter
     exchange to `transactions.dlq`. No retries wasted.
   - **Everything else → bounded by the broker.** The `transactions` queue is a
     quorum queue with `x-delivery-limit`. Even a message we *can't* classify is
     counted by the broker across redeliveries and **dead-lettered after the
     limit** — so it physically cannot loop forever, whether or not we recognise
     it as poison.

   Total worst-case attempts for an unclassifiable message =
   `MAX_RETRIES` (in-handler) × `DELIVERY_LIMIT` (broker redeliveries), then it
   lands safely in the DLQ for a human to inspect — nothing is lost, nothing
   spins.

   *Try it:* set `RATES_FORCE_FAIL=1` on the consumer, post an event, and watch
   it retry, redeliver, then appear in `transactions.dlq` in the management UI.

## Why RabbitMQ for the queue

- **Native dead-lettering.** A dead-letter exchange + `x-delivery-limit` give us
  poison-message handling *in the broker* — the headline requirement. The
  alternative (Redis Streams) has consumer-group acks and a pending list, but no
  built-in delivery limit, so an un-processable message gets reclaimed and
  re-fails forever unless you hand-roll a counter and a DLQ yourself.
- **Per-message ack/nack with automatic requeue on crash** — the at-least-once
  primitive, no reclaim loop to write or maintain.
- **Publisher confirms** give the API a real "the broker has it" signal, which
  is what makes the 503-on-failure guarantee honest.
- It comfortably handles 100–1k events/sec; the management UI makes the queue
  and DLQ observable out of the box.

## One trade-off I made

**Ingest acknowledges before processing** (`POST /events` returns 202 the moment
the broker confirms the publish, not after it's stored). This keeps the endpoint
fast and decouples spikes from downstream speed, but it means a client that gets
a 202 cannot assume the transaction is queryable *yet* — there's a small
processing lag (visible as `queue_messages_ready`). For this workload that's the
right call; if read-after-write were required I'd write synchronously or expose a
status endpoint.

(Related, smaller trade-off: requeue on transient failure is immediate rather
than delayed — the in-handler backoff does the waiting. A very long outage could
push good messages past the delivery-limit into the DLQ. The next step would be
a delayed-retry queue (TTL + DLX) or a consumer-level circuit breaker; I left it
out to keep the topology simple to reason about.)

## What I'd change at 10x load (~10k events/sec)

- **Scale consumers horizontally.** Run N `consumer` replicas — RabbitMQ
  round-robins deliveries across them; no code change. `PREFETCH` bounds
  in-flight work per consumer.
- **Batch DB writes.** Switch the per-event insert to `COPY`/multi-row upserts
  to cut round-trips, the first bottleneck under load.
- **Keyset pagination.** Replace `LIMIT/OFFSET` (which scans skipped rows) with
  `WHERE event_ts < $cursor ORDER BY event_ts DESC` for stable, fast deep pages.
- **Partition/aggregate.** Partition `transactions` by time and maintain a
  rolling per-user summary table so `/summary` is an O(1) read instead of a
  `SUM` over the full history.
- **Delayed retries.** Add a TTL-based retry queue so transient outages don't
  consume the delivery-limit, and alert on DLQ depth.

## Layout

```
app/
  api.py        FastAPI: ingest + query endpoints + /metrics
  consumer.py   worker: parse → retry/backoff → store → ack / dead-letter
  broker.py     RabbitMQ wrapper (topology, publish, depth)
  store.py      Store interface; InMemory (tests) + Postgres (prod)
  rates.py      pure convert_to_usd() + get_rate() downstream
  errors.py     PermanentError / TransientError (retry-vs-DLQ classification)
  models.py     pydantic event/response models (money = Decimal)
  metrics.py    Prometheus counters + queue/DLQ depth gauges
  config.py     env-driven config
tests/          dedup + currency unit tests
```
