"""Error classification that drives the consumer's retry vs dead-letter choice.

The consumer only needs to answer one question per failure: *retry, or give up
and dead-letter?* So we have exactly two categories:

* PermanentError — the event can never succeed as-is (bad data). Don't waste
  retries; route it straight to the DLQ on the first failure.
* TransientError — a downstream blip (DB / rate provider / broker). Worth
  retrying.

Anything NOT raised as one of these (an unexpected/unknown exception) is treated
as transient by the consumer — so we retry rather than drop. The broker's
delivery-limit is the backstop that dead-letters it if it keeps failing, so even
an unclassifiable message can never loop forever.
"""


class PermanentError(Exception):
    """Bad data — do not retry; dead-letter immediately."""


class TransientError(Exception):
    """Downstream blip — retry with backoff."""
