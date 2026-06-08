"""Central configuration, read once from the environment.

Plain module-level constants (no settings framework) so every value is easy to
trace during the interview: "where does X come from?" -> right here.
"""
import os


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


# --- Infrastructure connections -------------------------------------------
DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql://app:app@localhost:5432/events"
)
RABBITMQ_URL = os.environ.get("RABBITMQ_URL", "amqp://app:app@localhost:5672/")

# --- RabbitMQ topology -----------------------------------------------------
QUEUE = os.environ.get("QUEUE", "transactions")
DLX = os.environ.get("DLX", "transactions.dlx")            # dead-letter exchange
DLQ = os.environ.get("DLQ", "transactions.dlq")            # dead-letter queue
DEAD_ROUTING_KEY = os.environ.get("DEAD_ROUTING_KEY", "dead")
# After this many redeliveries the broker dead-letters a message itself — the
# backstop that stops *any* message (even one we can't classify) looping forever.
DELIVERY_LIMIT = _int("DELIVERY_LIMIT", 3)
PREFETCH = _int("PREFETCH", 64)
# A down broker should make POST /events fail fast (503), not hang reconnecting.
PUBLISH_TIMEOUT = float(os.environ.get("PUBLISH_TIMEOUT", "5"))

# --- Consumer retry policy -------------------------------------------------
# In-handler retries for a *transient* downstream blip (DB / rate lookup). These
# carry the backoff delay; the broker delivery-limit above is the outer bound.
MAX_RETRIES = _int("MAX_RETRIES", 2)
BACKOFF_BASE_SECONDS = float(os.environ.get("BACKOFF_BASE_SECONDS", "0.5"))
BACKOFF_CAP_SECONDS = float(os.environ.get("BACKOFF_CAP_SECONDS", "5"))

# --- Metrics ---------------------------------------------------------------
# API exposes /metrics on its own port; the consumer is a separate process so
# it serves its metrics on this dedicated port.
CONSUMER_METRICS_PORT = _int("CONSUMER_METRICS_PORT", 8001)

# --- Test / demo knobs -----------------------------------------------------
# Set to "1" to simulate the rate provider being unavailable, so you can watch
# the retry/backoff path and (eventually) dead-lettering.
RATES_FORCE_FAIL = os.environ.get("RATES_FORCE_FAIL", "0") == "1"
