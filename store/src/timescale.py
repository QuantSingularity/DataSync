"""
DataSync - Store Module
Reads and writes market data in TimescaleDB through asyncpg.
"""

import asyncio
import json
import logging
import os
from datetime import datetime
from enum import Enum
from typing import List, Optional, Sequence

import asyncpg

from normalize.src.models import NormalizedAltData, NormalizedBar, NormalizedTick

logger = logging.getLogger("datasync.store")

DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql://datasync:datasync_secret@timescaledb:5432/datasync"
)

COMMAND_TIMEOUT_S = 30.0

_pool: Optional[asyncpg.Pool] = None
_pool_lock = asyncio.Lock()

# Timeframes that can be rolled up from a finer one:
# target -> (bucket width, source timeframe)
DERIVED_TIMEFRAMES = {
    "5m": ("5 minutes", "1m"),
    "15m": ("15 minutes", "1m"),
    "1h": ("1 hour", "1m"),
    "4h": ("4 hours", "1m"),
    "1d": ("1 day", "1m"),
    "1w": ("1 week", "1d"),
}


def _ev(value):
    """The .value of an Enum, otherwise the value unchanged."""
    return value.value if isinstance(value, Enum) else value


def _asyncpg_url(url: str) -> str:
    # asyncpg expects postgresql://, not SQLAlchemy's postgresql+asyncpg://
    return url.replace("postgresql+asyncpg://", "postgresql://")


async def _init_connection(conn: asyncpg.Connection) -> None:
    # Without a codec asyncpg only accepts str for JSONB, so dicts are rejected
    # on write and come back as raw strings on read.
    await conn.set_type_codec(
        "jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog"
    )


async def get_pool() -> asyncpg.Pool:
    global _pool
    if _pool is None:
        # Concurrent first callers must share one pool.
        async with _pool_lock:
            if _pool is None:
                _pool = await asyncpg.create_pool(
                    _asyncpg_url(DATABASE_URL),
                    min_size=2,
                    max_size=10,
                    timeout=30,
                    # A locked table or stalled server must not hang callers.
                    command_timeout=COMMAND_TIMEOUT_S,
                    init=_init_connection,
                )
                logger.info("TimescaleDB connection pool created")
    return _pool


async def close_pool() -> None:
    global _pool, _pool_lock
    if _pool:
        try:
            await asyncio.wait_for(_pool.close(), 5)
        except asyncio.TimeoutError:
            _pool.terminate()
        _pool = None
    _pool_lock = asyncio.Lock()


# --- Tick writes ---

_INSERT_TICK = """
    INSERT INTO ticks
        (time, symbol, asset_class, source, price, size, bid, ask,
         bid_size, ask_size, conditions, exchange, tape, extra)
    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
"""


def _tick_row(tick: NormalizedTick) -> tuple:
    return (
        tick.time,
        tick.symbol,
        _ev(tick.asset_class),
        _ev(tick.source),
        tick.price,
        tick.size,
        tick.bid,
        tick.ask,
        tick.bid_size,
        tick.ask_size,
        tick.conditions,
        tick.exchange,
        tick.tape,
        tick.extra,
    )


async def write_tick(tick: NormalizedTick) -> None:
    pool = await get_pool()
    await pool.execute(_INSERT_TICK, *_tick_row(tick))


async def write_ticks_batch(ticks: Sequence[NormalizedTick]) -> int:
    """Insert many ticks atomically. Returns the number inserted."""
    if not ticks:
        return 0
    pool = await get_pool()
    await pool.executemany(_INSERT_TICK, [_tick_row(t) for t in ticks])
    return len(ticks)


# --- Bar writes ---

_UPSERT_BAR = """
    INSERT INTO bars
        (time, symbol, asset_class, timeframe, source,
         open, high, low, close, volume, trade_count, vwap)
    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
    ON CONFLICT (symbol, timeframe, time) DO UPDATE
      SET asset_class=EXCLUDED.asset_class, source=EXCLUDED.source,
          open=EXCLUDED.open, high=EXCLUDED.high,
          low=EXCLUDED.low, close=EXCLUDED.close,
          volume=EXCLUDED.volume, trade_count=EXCLUDED.trade_count,
          vwap=EXCLUDED.vwap
"""


def _bar_row(bar: NormalizedBar) -> tuple:
    return (
        bar.time,
        bar.symbol,
        _ev(bar.asset_class),
        _ev(bar.timeframe),
        _ev(bar.source),
        bar.open,
        bar.high,
        bar.low,
        bar.close,
        bar.volume,
        bar.trade_count,
        bar.vwap,
    )


async def write_bar(bar: NormalizedBar) -> None:
    pool = await get_pool()
    await pool.execute(_UPSERT_BAR, *_bar_row(bar))


async def write_bars_batch(bars: Sequence[NormalizedBar]) -> int:
    if not bars:
        return 0
    pool = await get_pool()
    await pool.executemany(_UPSERT_BAR, [_bar_row(b) for b in bars])
    return len(bars)


# --- Alternative data writes ---


async def write_alt_data(alt: NormalizedAltData) -> None:
    pool = await get_pool()
    await pool.execute(
        """
        INSERT INTO alt_data (time, symbol, data_type, source, score, volume, payload)
        VALUES ($1,$2,$3,$4,$5,$6,$7)
        """,
        alt.time,
        alt.symbol,
        _ev(alt.data_type),
        alt.source,
        alt.score,
        alt.volume,
        alt.payload,
    )


# --- Queries ---
#
# Every limited query returns the most recent rows in the requested range,
# ordered oldest first.

# Once a symbol has real bars, mock ones left over from development are ignored.
_NOT_SHADOWED_MOCK = """(
    source <> 'mock' OR NOT EXISTS (
        SELECT 1 FROM bars r WHERE r.symbol = $1 AND r.source <> 'mock'))"""

_STORED_BARS = f"""
    SELECT * FROM (
        SELECT time, symbol, asset_class, timeframe, source,
               open, high, low, close, volume, trade_count, vwap
        FROM bars
        WHERE symbol = $1 AND timeframe = $2 AND time >= $3 AND time <= $4
          AND {_NOT_SHADOWED_MOCK}
        ORDER BY time DESC
        LIMIT $5
    ) latest
    ORDER BY time ASC
"""

_BAR_COLUMNS = "asset_class, source, open, high, low, close, volume, trade_count, vwap"


def _series_ctes(timeframe: str) -> str:
    """
    CTEs ending in "series_<timeframe>": stored bars merged with bars rolled up
    from the source timeframe, at most one row per bucket.

    A stored bar wins once its period is over. While the period is still open
    the roll-up wins, because a stored bar would be a stale snapshot.

    Only constants from DERIVED_TIMEFRAMES are interpolated; request values are
    bound parameters: $1 symbol, $3 from, $4 to.
    """
    width, source = DERIVED_TIMEFRAMES[timeframe]
    width = f"INTERVAL '{width}'"
    window = f"""time >= time_bucket({width}, $3::timestamptz)
          AND time < $4::timestamptz + {width}"""

    if source in DERIVED_TIMEFRAMES:  # weeks are built from the merged days
        earlier = _series_ctes(source) + ","
        source_rows = f"series_{source} WHERE {window}"
    else:
        earlier = ""
        source_rows = f"""bars
        WHERE symbol = $1 AND timeframe = '{source}' AND {window}
          AND {_NOT_SHADOWED_MOCK}"""

    # The inner window must cover every whole bucket the outer one touches.
    earlier = earlier.replace(
        "time >= time_bucket(INTERVAL '1 day', $3::timestamptz)",
        f"time >= time_bucket({width}, $3::timestamptz)",
    ).replace(
        "time < $4::timestamptz + INTERVAL '1 day'",
        f"time < $4::timestamptz + {width}",
    )

    return f"""{earlier}
    stored_{timeframe} AS (
        SELECT time_bucket({width}, time) AS bucket, time, {_BAR_COLUMNS}
        FROM bars
        WHERE symbol = $1 AND timeframe = '{timeframe}' AND {window}
          AND {_NOT_SHADOWED_MOCK}
    ),
    rolled_{timeframe} AS (
        SELECT time_bucket({width}, time) AS bucket,
               time_bucket({width}, time) AS time,
               first(asset_class, time) AS asset_class,
               first(source, time) AS source,
               first(open, time) AS open,
               max(high) AS high,
               min(low) AS low,
               last(close, time) AS close,
               sum(volume) AS volume,
               sum(trade_count)::bigint AS trade_count,
               round(
                   sum(vwap * volume)
                   / NULLIF(sum(volume) FILTER (WHERE vwap IS NOT NULL), 0),
                   8
               ) AS vwap
        FROM {source_rows}
        GROUP BY 1, 2
    ),
    series_{timeframe} AS (
        SELECT time, {_BAR_COLUMNS} FROM rolled_{timeframe} r
        WHERE r.bucket + {width} > now()
           OR NOT EXISTS (
               SELECT 1 FROM stored_{timeframe} s WHERE s.bucket = r.bucket)
        UNION ALL
        SELECT time, {_BAR_COLUMNS} FROM stored_{timeframe} s
        WHERE s.bucket + {width} <= now()
           OR NOT EXISTS (
               SELECT 1 FROM rolled_{timeframe} r WHERE r.bucket = s.bucket)
    )"""


def _derived_query(timeframe: str) -> str:
    return f"""
    WITH {_series_ctes(timeframe)}
    SELECT * FROM (
        SELECT time, $1::text AS symbol, asset_class, $2::text AS timeframe,
               source, open, high, low, close, volume, trade_count, vwap
        FROM series_{timeframe}
        WHERE time >= $3 AND time <= $4
        ORDER BY time DESC
        LIMIT $5
    ) latest
    ORDER BY time ASC
    """


async def query_bars(
    symbol: str,
    timeframe: str,
    from_dt: datetime,
    to_dt: datetime,
    limit: int = 1000,
) -> List[dict]:
    """
    Bars for the timeframe. Where a finer timeframe is stored, it fills in the
    periods that have no bar of their own, including the one still in progress.
    """
    pool = await get_pool()
    sql = _derived_query(timeframe) if timeframe in DERIVED_TIMEFRAMES else _STORED_BARS
    rows = await pool.fetch(sql, symbol.upper(), timeframe, from_dt, to_dt, limit)
    return [dict(r) for r in rows]


async def query_ticks(
    symbol: str,
    from_dt: datetime,
    to_dt: datetime,
    limit: int = 5000,
) -> List[dict]:
    pool = await get_pool()
    rows = await pool.fetch(
        """
        SELECT * FROM (
            SELECT time, symbol, asset_class, source, price, size,
                   bid, ask, conditions, exchange
            FROM ticks
            WHERE symbol = $1 AND time >= $2 AND time <= $3
            ORDER BY time DESC
            LIMIT $4
        ) latest
        ORDER BY time ASC
        """,
        symbol.upper(),
        from_dt,
        to_dt,
        limit,
    )
    return [dict(r) for r in rows]


async def query_latest_price(symbol: str) -> Optional[dict]:
    pool = await get_pool()
    row = await pool.fetchrow(
        """
        SELECT time, symbol, price, bid, ask, source
        FROM ticks
        WHERE symbol = $1
        ORDER BY time DESC
        LIMIT 1
        """,
        symbol.upper(),
    )
    return dict(row) if row else None


async def query_alt_data(
    symbol: str, data_type: Optional[str] = None, limit: int = 20
) -> List[dict]:
    pool = await get_pool()
    rows = await pool.fetch(
        """
        SELECT time, symbol, data_type, source, score, volume, payload
        FROM alt_data
        WHERE symbol = $1 AND ($2::text IS NULL OR data_type = $2)
        ORDER BY time DESC
        LIMIT $3
        """,
        symbol.upper(),
        data_type,
        limit,
    )
    return [dict(r) for r in rows]


async def query_symbols() -> List[dict]:
    """Every symbol that has stored ticks or bars."""
    pool = await get_pool()
    rows = await pool.fetch("""
        SELECT symbol, asset_class FROM ticks
        UNION
        SELECT symbol, asset_class FROM bars
        ORDER BY symbol
        """)
    return [dict(r) for r in rows]


async def query_active_subscriptions() -> List[dict]:
    """Distinct symbols that at least one service is currently subscribed to."""
    pool = await get_pool()
    rows = await pool.fetch(
        "SELECT DISTINCT symbol, asset_class FROM subscriptions WHERE is_active"
    )
    return [dict(r) for r in rows]
