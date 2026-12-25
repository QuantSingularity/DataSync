"""
DataSync - Alpaca Feed Adapter
Converts raw Alpaca WebSocket messages into NormalizedTick / NormalizedBar.
"""

from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Dict

from .models import AssetClass, DataSource, NormalizedBar, NormalizedTick, Timeframe
from .values import mid_price, optional_decimal, quote_side


def alpaca_trade_to_tick(
    msg: Dict[str, Any], asset_class: AssetClass
) -> NormalizedTick:
    """Convert an Alpaca trade message to a NormalizedTick."""
    return NormalizedTick(
        time=msg.get("t") or datetime.now(timezone.utc),
        symbol=msg["S"],
        asset_class=asset_class,
        source=DataSource.ALPACA,
        price=Decimal(str(msg["p"])),
        size=Decimal(str(msg.get("s", 0))),
        conditions=msg.get("c", []),
        exchange=msg.get("x"),
        tape=msg.get("z"),
        extra={"id": msg.get("i"), "taker_side": msg.get("tks")},
    )


def alpaca_quote_to_tick(
    msg: Dict[str, Any], asset_class: AssetClass
) -> NormalizedTick:
    """Convert an Alpaca quote message to a NormalizedTick."""
    bid, bid_size = quote_side(msg.get("bp"), msg.get("bs"))
    ask, ask_size = quote_side(msg.get("ap"), msg.get("as"))
    return NormalizedTick(
        time=msg.get("t") or datetime.now(timezone.utc),
        symbol=msg["S"],
        asset_class=asset_class,
        source=DataSource.ALPACA,
        price=mid_price(bid, ask),
        bid=bid,
        ask=ask,
        bid_size=bid_size,
        ask_size=ask_size,
        exchange=msg.get("ax"),
        conditions=msg.get("c", []),
        extra={},
    )


def alpaca_bar_to_bar(
    msg: Dict[str, Any],
    asset_class: AssetClass,
    timeframe: Timeframe = Timeframe.ONE_MIN,
) -> NormalizedBar:
    """Convert an Alpaca bar message to a NormalizedBar."""
    return NormalizedBar(
        time=msg.get("t") or datetime.now(timezone.utc),
        symbol=msg["S"],
        asset_class=asset_class,
        timeframe=timeframe,
        source=DataSource.ALPACA,
        open=Decimal(str(msg["o"])),
        high=Decimal(str(msg["h"])),
        low=Decimal(str(msg["l"])),
        close=Decimal(str(msg["c"])),
        volume=optional_decimal(msg.get("v")),
        trade_count=msg.get("n"),
        vwap=optional_decimal(msg.get("vw")),
    )
