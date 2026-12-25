"""
DataSync - Historical Data Fetcher
Pulls OHLCV bars from Alpaca's REST API and stores them in TimescaleDB.
"""

import logging
import os
from datetime import datetime, timedelta, timezone
from typing import List, NamedTuple, Optional

import httpx

from common.config import env_secret
from normalize.src.alpaca_adapter import alpaca_bar_to_bar
from normalize.src.models import AssetClass, NormalizedBar, Timeframe
from store.src.timescale import write_bars_batch

logger = logging.getLogger("datasync.ingest.historical")

ALPACA_KEY = env_secret("ALPACA_API_KEY")
ALPACA_SECRET = env_secret("ALPACA_SECRET_KEY")
ALPACA_FEED = os.getenv("ALPACA_FEED", "iex")
DATA_BASE = os.getenv("ALPACA_DATA_URL", "https://data.alpaca.markets")
LOOKBACK_DAYS = int(os.getenv("HISTORICAL_LOOKBACK_DAYS", "365"))

TIMEFRAME_MAP = {
    Timeframe.ONE_MIN: "1Min",
    Timeframe.FIVE_MIN: "5Min",
    Timeframe.FIFTEEN_MIN: "15Min",
    Timeframe.ONE_HOUR: "1Hour",
    Timeframe.FOUR_HOUR: "4Hour",
    Timeframe.ONE_DAY: "1Day",
    Timeframe.ONE_WEEK: "1Week",
}


class Backfill(NamedTuple):
    written: int
    failed: List[str]


async def fetch_equity_bars(
    symbols: List[str],
    timeframe: Timeframe = Timeframe.ONE_DAY,
    start: Optional[datetime] = None,
    end: Optional[datetime] = None,
) -> Backfill:
    """Fetch historical equity bars."""
    return await _backfill(
        "/v2/stocks/bars",
        AssetClass.EQUITY,
        symbols,
        timeframe,
        start,
        end,
        {"feed": ALPACA_FEED},
    )


async def fetch_crypto_bars(
    symbols: List[str],
    timeframe: Timeframe = Timeframe.ONE_DAY,
    start: Optional[datetime] = None,
    end: Optional[datetime] = None,
) -> Backfill:
    """Fetch historical crypto bars."""
    return await _backfill(
        "/v1beta3/crypto/us/bars",
        AssetClass.CRYPTO,
        symbols,
        timeframe,
        start,
        end,
        {},
    )


async def _backfill(
    path: str,
    asset_class: AssetClass,
    symbols: List[str],
    timeframe: Timeframe,
    start: Optional[datetime],
    end: Optional[datetime],
    extra_params: dict,
) -> Backfill:
    if not ALPACA_KEY or not ALPACA_SECRET:
        logger.warning("Alpaca keys not set - skipping historical fetch")
        return Backfill(0, [])

    start = start or (datetime.now(timezone.utc) - timedelta(days=LOOKBACK_DAYS))
    end = end or datetime.now(timezone.utc)
    params = {
        "timeframe": TIMEFRAME_MAP[timeframe],
        "start": start.isoformat(),
        "end": end.isoformat(),
        "limit": 1000,
        **extra_params,
    }
    headers = {"APCA-API-KEY-ID": ALPACA_KEY, "APCA-API-SECRET-KEY": ALPACA_SECRET}

    total, failed = 0, []
    async with httpx.AsyncClient(
        base_url=DATA_BASE, headers=headers, timeout=60
    ) as client:
        for symbol in symbols:
            # A failure for one symbol must not stop the others.
            try:
                bars = await _fetch_symbol(
                    client, path, symbol, asset_class, timeframe, params
                )
                total += await write_bars_batch(bars)
                logger.info("Stored %d bars for %s", len(bars), symbol)
            except Exception as exc:
                logger.error("Historical fetch failed for %s: %s", symbol, exc)
                failed.append(symbol)
    return Backfill(total, failed)


async def _fetch_symbol(
    client: httpx.AsyncClient,
    path: str,
    symbol: str,
    asset_class: AssetClass,
    timeframe: Timeframe,
    params: dict,
) -> List[NormalizedBar]:
    """All pages of bars for one symbol."""
    bars: List[NormalizedBar] = []
    page_token = None
    while True:
        query = {**params, "symbols": symbol}
        if page_token:
            query["page_token"] = page_token

        response = await client.get(path, params=query)
        response.raise_for_status()
        data = response.json()

        # "bars" is null when a symbol has no data in the range.
        for raw in (data.get("bars") or {}).get(symbol, []):
            bars.append(alpaca_bar_to_bar({**raw, "S": symbol}, asset_class, timeframe))

        page_token = data.get("next_page_token")
        if not page_token:
            return bars
