"""Prometheus metrics.

Counters/gauges are module-level singletons. The API and the consumer are
separate processes, so each has its own registry: the API serves /metrics on
its HTTP port; the consumer serves its metrics on CONSUMER_METRICS_PORT.
"""
from prometheus_client import Counter, Gauge

# --- API side --------------------------------------------------------------
EVENTS_RECEIVED = Counter(
    "events_received_total", "Events accepted by the HTTP endpoint"
)
EVENTS_ENQUEUE_FAILED = Counter(
    "events_enqueue_failed_total", "Events that could not be published (broker down)"
)

# --- Consumer side ---------------------------------------------------------
EVENTS_PROCESSED = Counter(
    "events_processed_total", "Events stored as new transactions"
)
EVENTS_DUPLICATE = Counter(
    "events_duplicate_total", "Redelivered events skipped by dedup"
)
EVENTS_REQUEUED = Counter(
    "events_requeued_total", "Transient failures nacked for broker redelivery"
)
EVENTS_DEAD_LETTERED = Counter(
    "events_dead_lettered_total", "Poison events we routed straight to the DLQ"
)
QUEUE_DEPTH = Gauge(
    "queue_messages_ready", "Messages waiting in the main queue (processing lag)"
)
DLQ_DEPTH = Gauge(
    "dlq_messages", "Messages parked in the dead-letter queue"
)
