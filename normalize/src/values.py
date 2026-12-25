"""Conversions shared by the feed adapters."""

from decimal import Decimal
from typing import Any, Optional


def optional_decimal(value: Any) -> Optional[Decimal]:
    return None if value is None else Decimal(str(value))


def quote_side(price: Any, size: Any) -> tuple[Optional[Decimal], Optional[Decimal]]:
    """
    Price and size for one side of a quote.

    Feeds signal an empty side of the book with a missing or zero price, and a
    zero must not be treated as a real bid or ask.
    """
    if price is None or not Decimal(str(price)):
        return None, None
    return Decimal(str(price)), optional_decimal(size)


def mid_price(bid: Optional[Decimal], ask: Optional[Decimal]) -> Decimal:
    """Midpoint, or whichever side exists. Zero means there is no usable price."""
    if bid is not None and ask is not None:
        return (bid + ask) / 2
    return bid or ask or Decimal("0")
