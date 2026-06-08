"""Currency conversion.

Two deliberately separate pieces:

* `convert_to_usd` is a PURE function (amount + rate in, USD out). All money
  math lives here and is unit-tested with zero network/DB.
* `get_rate` is the "downstream" lookup that can fail. In a real system this
  would call an FX API; here it's a static table plus a switch to simulate an
  outage so the consumer's retry path is demonstrable.

The two failure modes are deliberately different exception types (see errors.py):
an unknown currency is PERMANENT (bad data -> dead-letter), a provider outage is
TRANSIENT (retry).

Assumption (documented in the README): we convert at the *current* static rate,
not the historical rate at the event's timestamp.
"""
from decimal import ROUND_HALF_UP, Decimal

from app import config
from app.errors import PermanentError, TransientError

# value = USD per 1 unit of the currency, so amount_usd = amount * rate.
RATES_TO_USD: dict[str, Decimal] = {
    "USD": Decimal("1.00"),
    "EUR": Decimal("1.08"),
    "GBP": Decimal("1.27"),
    "JPY": Decimal("0.0067"),
    "CAD": Decimal("0.73"),
    "AUD": Decimal("0.66"),
}

# Smallest USD unit we store/round to.
_CENTS = Decimal("0.01")


class RateUnavailable(TransientError):
    """The rate provider is down (transient -> retry)."""


class UnknownCurrency(PermanentError):
    """No rate exists for this currency (bad data -> dead-letter)."""


def get_rate(currency: str) -> Decimal:
    """Look up the USD conversion rate for a currency."""
    if config.RATES_FORCE_FAIL:
        raise RateUnavailable("rate provider unavailable (simulated)")
    try:
        return RATES_TO_USD[currency]
    except KeyError:
        # Unknown currency will never succeed on retry -> permanent.
        raise UnknownCurrency(f"no rate for currency {currency!r}")


def convert_to_usd(amount: Decimal, rate: Decimal) -> Decimal:
    """Pure conversion: USD amount rounded to cents (half-up)."""
    return (amount * rate).quantize(_CENTS, rounding=ROUND_HALF_UP)
