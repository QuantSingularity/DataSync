"""
DataSync - Polygon.io Feed Adapter
Converts raw Polygon WebSocket messages into NormalizedTick / NormalizedBar.

Polygon message types:
  T.*  - trade
  Q.*  - quote
  A.*  - aggregate (per-second bar)
  AM.* - aggregate (per-minute bar)
"""

from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Dict, Optional

from .models import AssetClass, DataSource, NormalizedBar, NormalizedTick, Timeframe
from .values import mid_price, optional_decimal, quote_side


def _ts(ms: int) -> datetime:
    """Convert millisecond epoch to UTC datetime."""
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


def _code(value: Any) -> Optional[str]:
    """Exchange and tape ids are integers; absent stays absent."""
    return None if value is None else str(value)


def polygon_trade_to_tick(msg: Dict[str, Any]) -> NormalizedTick:
    """Convert a Polygon trade event (ev=T) to a NormalizedTick."""
    return NormalizedTick(
        time=(
            _ts(msg["t"])
            if isinstance(msg.get("t"), (int, float))
            else datetime.now(timezone.utc)
        ),
        symbol=msg["sym"],
        asset_class=AssetClass.EQUITY,
        source=DataSource.POLYGON,
        price=Decimal(str(msg["p"])),
        size=Decimal(str(msg.get("s", 0))),
        conditions=msg.get("c", []),
        exchange=_code(msg.get("x")),
        tape=_code(msg.get("z")),
        extra={
            "sequence_number": msg.get("q"),
            "correction": msg.get("e"),
        },
    )


def polygon_quote_to_tick(msg: Dict[str, Any]) -> NormalizedTick:
    """Convert a Polygon quote event (ev=Q) to a NormalizedTick."""
    bid, bid_size = quote_side(msg.get("bp"), msg.get("bs"))
    ask, ask_size = quote_side(msg.get("ap"), msg.get("as"))
    return NormalizedTick(
        time=(
            _ts(msg["t"])
            if isinstance(msg.get("t"), (int, float))
            else datetime.now(timezone.utc)
        ),
        symbol=msg["sym"],
        asset_class=AssetClass.EQUITY,
        source=DataSource.POLYGON,
        price=mid_price(bid, ask),
        bid=bid,
        ask=ask,
        bid_size=bid_size,
        ask_size=ask_size,
        conditions=msg.get("c"),
        tape=_code(msg.get("z")),
        extra={},
    )


def polygon_agg_to_bar(
    msg: Dict[str, Any], timeframe: Timeframe = Timeframe.ONE_MIN
) -> NormalizedBar:
    """Convert a Polygon aggregate event (ev=A or AM) to a NormalizedBar."""
    return NormalizedBar(
        time=(
            _ts(msg["s"])
            if isinstance(msg.get("s"), (int, float))
            else datetime.now(timezone.utc)
        ),
        symbol=msg["sym"],
        asset_class=AssetClass.EQUITY,
        timeframe=timeframe,
        source=DataSource.POLYGON,
        open=Decimal(str(msg["o"])),
        high=Decimal(str(msg["h"])),
        low=Decimal(str(msg["l"])),
        close=Decimal(str(msg["c"])),
        volume=optional_decimal(msg.get("v")),
        # "vw" is this window's VWAP ("av" is the day's accumulated volume).
        vwap=optional_decimal(msg.get("vw")),
    )
