"""Queue consumer (the worker process).

Per message: parse -> convert -> store, then tell the broker what happened.

    success                 -> ack                 (done, removed from queue)
    PermanentError (poison) -> nack(requeue=False)  -> DLX -> DLQ, immediately
    transient failure       -> nack(requeue=True)   -> broker redelivers

The transient path retries in-handler with backoff first (to ride out a brief
blip), then requeues. The broker's x-delivery-limit is the backstop: a message
that keeps failing — even one we *cannot* classify as poison — is dead-lettered
by the broker after the limit, so nothing loops forever and nothing is lost.

Crash recovery is the broker's job: unacked messages are requeued automatically
when this consumer disconnects, so there's no reclaim loop to maintain.
"""
import asyncio
import logging
import signal

from pydantic import ValidationError

from app import config, metrics
from app.errors import PermanentError
from app.models import TransactionEvent
from app.broker import Broker
from app.rates import convert_to_usd, get_rate
from app.store import PostgresStore

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("consumer")


async def process_message(store: PostgresStore, body: bytes) -> None:
    """Convert + store one message.

    Returns on success. Raises PermanentError for bad data (caller dead-letters)
    or a generic Exception when transient retries are exhausted (caller requeues).
    """
    try:
        event = TransactionEvent.model_validate_json(body)
    except ValidationError as e:
        # Unparseable: it will never succeed -> poison.
        raise PermanentError(f"unparseable event: {e}") from e

    delay = config.BACKOFF_BASE_SECONDS
    last_err: Exception | None = None
    for attempt in range(1, config.MAX_RETRIES + 1):
        try:
            rate = get_rate(event.currency)             # UnknownCurrency = permanent
            amount_usd = convert_to_usd(event.amount, rate)
            inserted = await store.add_transaction(event, amount_usd)
            if inserted:
                metrics.EVENTS_PROCESSED.inc()
            else:
                # Redelivered event: count as duplicate, not processed, so the
                # processed metric isn't inflated by retries.
                metrics.EVENTS_DUPLICATE.inc()
            return
        except PermanentError:
            raise                                       # bad data: no retry
        except Exception as e:
            # Transient (or unclassified) downstream blip. Back off and retry
            # in-handler before handing it back to the broker.
            last_err = e
            log.warning("attempt %d/%d failed for %s: %s",
                        attempt, config.MAX_RETRIES, event.id, e)
            if attempt < config.MAX_RETRIES:
                await asyncio.sleep(delay)
                delay = min(delay * 2, config.BACKOFF_CAP_SECONDS)

    raise RuntimeError(f"transient failure after {config.MAX_RETRIES} attempts") from last_err


async def handle(store: PostgresStore, message) -> None:
    """Decide ack / dead-letter / requeue for one delivered message."""
    try:
        await process_message(store, message.body)
        await message.ack()
    except PermanentError as e:
        # Known-bad data -> straight to the DLQ (broker routes via the DLX).
        log.error("poison message -> DLQ: %s", e)
        metrics.EVENTS_DEAD_LETTERED.inc()
        await message.nack(requeue=False)
    except Exception as e:
        # Transient/unclassified -> requeue; delivery-limit will DLQ it if it
        # keeps failing.
        log.warning("requeue for redelivery: %s", e)
        metrics.EVENTS_REQUEUED.inc()
        await message.nack(requeue=True)


async def poll_gauges(broker: Broker, stop: asyncio.Event) -> None:
    """Background task: refresh queue-depth gauges every few seconds.

    Runs independently of message flow so lag/DLQ depth stay current even when
    the queue is idle.
    """
    while not stop.is_set():
        metrics.QUEUE_DEPTH.set(await broker.queue_depth(config.QUEUE))
        metrics.DLQ_DEPTH.set(await broker.queue_depth(config.DLQ))
        try:
            await asyncio.wait_for(stop.wait(), timeout=5)
        except asyncio.TimeoutError:
            pass  # 5s elapsed -> poll again


async def run() -> None:
    store = await PostgresStore.connect(config.DATABASE_URL)
    broker = await Broker.connect()

    from prometheus_client import start_http_server
    start_http_server(config.CONSUMER_METRICS_PORT)
    log.info("consumer started; metrics on :%d", config.CONSUMER_METRICS_PORT)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    gauges = asyncio.create_task(poll_gauges(broker, stop))
    try:
        async with broker.main_queue.iterator() as queue_iter:
            async for message in queue_iter:
                await handle(store, message)
                if stop.is_set():
                    break
    finally:
        log.info("shutting down")
        stop.set()
        gauges.cancel()
        await broker.close()
        await store.close()


if __name__ == "__main__":
    asyncio.run(run())
