"""Unit tests for currency conversion (pure, no I/O)."""
from decimal import Decimal

import pytest

from app.rates import UnknownCurrency, convert_to_usd, get_rate


def test_usd_is_identity():
    assert convert_to_usd(Decimal("100.00"), Decimal("1.00")) == Decimal("100.00")


def test_eur_conversion_rounds_to_cents():
    # 10.00 EUR * 1.08 = 10.80
    assert convert_to_usd(Decimal("10.00"), Decimal("1.08")) == Decimal("10.80")


def test_rounding_is_half_up():
    # 1.005 * 1.00 = 1.005 -> rounds up to 1.01, not banker's-rounded to 1.00
    assert convert_to_usd(Decimal("1.005"), Decimal("1.00")) == Decimal("1.01")


def test_small_rate_rounds_correctly():
    # 1000 JPY * 0.0067 = 6.70
    assert convert_to_usd(Decimal("1000"), Decimal("0.0067")) == Decimal("6.70")


def test_result_always_two_decimal_places():
    assert convert_to_usd(Decimal("3"), Decimal("1.27")).as_tuple().exponent == -2


def test_get_rate_known_currency():
    assert get_rate("USD") == Decimal("1.00")
    assert get_rate("EUR") == Decimal("1.08")


def test_get_rate_unknown_currency_is_permanent():
    # Unknown currency is bad data -> PermanentError subclass (dead-lettered,
    # never retried).
    with pytest.raises(UnknownCurrency):
        get_rate("XYZ")
