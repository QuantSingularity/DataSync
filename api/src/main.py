"""
DataSync REST API
=================
Endpoints:
  GET  /bars/{symbol}              - OHLCV bars with caching
  GET  /ticks/{symbol}             - Raw tick data
  GET  /price/{symbol}             - Latest price (Redis-first)
  GET  /alt-data/{symbol}          - Alternative data for symbol
  POST /subscriptions              - Register symbol subscription
  GET  /subscriptions              - List subscriptions
  DELETE /subscriptions/{id}       - Remove subscription
  GET  /symbols                    - List all symbols with data
  GET  /health                     - Health check
  GET  /metrics                    - Prometheus metrics

Symbols may contain a slash (BTC/USD), written either as is or as BTC%2FUSD.
"""

import logging
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import List, Optional, Tuple

import asyncpg
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Path, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from prometheus_fastapi_instrumentator import Instrumentator

from api.src import security
from api.src.subscriptions import (
    create_subscription,
    delete_subscription,
    list_subscriptions,
)
from common.runtime import configure_logging
from normalize.src.models import (
    AltDataType,
    SubscriptionRequest,
    SubscriptionResponse,
    Timeframe,
)
from store.src.cache import (
    BARS_CACHE_TTL,
    CACHE_TTL,
    cache_bars,
    cache_price,
    cache_subscriptions,
    close_redis,
    get_cached_bars,
    get_cached_price,
    get_cached_subscriptions,
    invalidate_subscriptions,
    ping,
)
from store.src.timescale import (
    close_pool,
    get_pool,
    query_alt_data,
    query_bars,
    query_latest_price,
    query_symbols,
    query_ticks,
)

configure_logging()
logger = logging.getLogger("datasync.api")

CORS_ORIGINS = [
    origin.strip()
    for origin in os.getenv("CORS_ALLOW_ORIGINS", "").split(",")
    if origin.strip()
]


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("DataSync API starting...")
    if not security.API_KEY:
        if security.ALLOW_UNAUTHENTICATED:
            logger.warning("API_KEY is not set - requests are not authenticated")
        else:
            logger.error("API_KEY is not set - data requests will be refused")
    # Don't crash the whole service if the DB is briefly unavailable at boot;
    # /health reports it and the pool is created on the next request.
    try:
        await get_pool()
    except Exception as exc:
        logger.warning("DB pool not ready at startup (will retry lazily): %s", exc)
    yield
    logger.info("DataSync API stopping...")
    await close_redis()
    await close_pool()


app = FastAPI(
    title="DataSync Market Data API",
    description="Unified real-time and historical market data for equities and crypto.",
    version="0.2.0",
    lifespan=lifespan,
)

# Browsers on other origins are refused unless explicitly allowed.
if CORS_ORIGINS:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=CORS_ORIGINS,
        allow_methods=["GET", "POST", "DELETE"],
        allow_headers=["Content-Type", "X-API-Key"],
    )
Instrumentator().instrument(app).expose(app)

router = APIRouter(dependencies=[Depends(security.require_api_key)])


async def database_unavailable(request: Request, exc: Exception) -> JSONResponse:
    logger.error("Database unavailable on %s: %s", request.url.path, exc)
    return JSONResponse({"detail": "Database unavailable"}, status_code=503)


for error in (OSError, asyncpg.PostgresConnectionError, asyncpg.CannotConnectNowError):
    app.add_exception_handler(error, database_unavailable)


def _jsonable(row: dict) -> dict:
    """Decimals become numbers and datetimes ISO 8601, in both cache and reply."""
    return {
        key: (
            float(value)
            if isinstance(value, Decimal)
            else value.isoformat() if isinstance(value, datetime) else value
        )
        for key, value in row.items()
    }


def _time_range(
    from_: Optional[datetime], to: Optional[datetime], default_window: timedelta
) -> Tuple[datetime, datetime]:
    """Resolve the requested range. Times without a zone are taken as UTC."""

    def aware(value: datetime) -> datetime:
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)

    end = aware(to) if to else datetime.now(timezone.utc)
    start = aware(from_) if from_ else end - default_window
    if start > end:
        raise HTTPException(422, "'from' must not be later than 'to'")
    return start, end


# --- Bars ---


@router.get("/bars/{symbol:path}", summary="Historical OHLCV bars")
async def get_bars(
    symbol: str,
    timeframe: Timeframe = Query(Timeframe.ONE_DAY),
    from_: Optional[datetime] = Query(
        None, alias="from", description="ISO8601 start datetime"
    ),
    to: Optional[datetime] = Query(None, description="ISO8601 end datetime"),
    limit: int = Query(500, ge=1, le=5000),
):
    """
    The most recent `limit` bars in the range, oldest first. Timeframes that are
    not stored are rolled up from finer bars. Cached for BARS_CACHE_TTL_SECONDS.
    """
    symbol = symbol.upper()
    from_dt, to_dt = _time_range(from_, to, timedelta(days=30))

    # Key on what was asked for. Resolved defaults contain "now", which would
    # give every open ended request a new key.
    cache_key = (
        symbol,
        timeframe.value,
        from_dt.isoformat() if from_ else "",
        to_dt.isoformat() if to else "",
        limit,
    )
    bars = await get_cached_bars(*cache_key)
    cached = bars is not None

    if not cached:
        rows = await query_bars(symbol, timeframe.value, from_dt, to_dt, limit)
        if not rows:
            raise HTTPException(404, f"No bars found for {symbol} ({timeframe.value})")
        bars = [_jsonable(row) for row in rows]
        # A range that runs up to "now" includes a bar that is still changing.
        await cache_bars(*cache_key, bars, ttl=BARS_CACHE_TTL if to else CACHE_TTL)

    return {
        "symbol": symbol,
        "timeframe": timeframe.value,
        "bars": bars,
        "cached": cached,
    }


# --- Ticks ---


@router.get("/ticks/{symbol:path}", summary="Raw tick data")
async def get_ticks(
    symbol: str,
    from_: Optional[datetime] = Query(None, alias="from"),
    to: Optional[datetime] = Query(None),
    limit: int = Query(1000, ge=1, le=10000),
):
    """The most recent `limit` ticks in the range (default: last hour)."""
    symbol = symbol.upper()
    from_dt, to_dt = _time_range(from_, to, timedelta(hours=1))
    ticks = await query_ticks(symbol, from_dt, to_dt, limit)
    if not ticks:
        raise HTTPException(404, f"No ticks found for {symbol}")

    return {
        "symbol": symbol,
        "count": len(ticks),
        "ticks": [_jsonable(row) for row in ticks],
    }


# --- Latest price ---


@router.get("/price/{symbol:path}", summary="Latest price (Redis-first)")
async def get_price(symbol: str):
    """The latest known price, checking Redis before TimescaleDB."""
    symbol = symbol.upper()
    cached = await get_cached_price(symbol)
    if cached:
        return {**cached, "symbol": symbol, "cached": True}

    row = await query_latest_price(symbol)
    if not row:
        raise HTTPException(404, f"No price data found for {symbol}")

    result = _jsonable(row)
    await cache_price(symbol, result)
    return {**result, "symbol": symbol, "cached": False}


# --- Alternative data ---


@router.get("/alt-data/{symbol:path}", summary="Alternative data for symbol")
async def get_alt_data(
    symbol: str,
    data_type: Optional[AltDataType] = Query(None),
    limit: int = Query(20, ge=1, le=200),
):
    symbol = symbol.upper()
    rows = await query_alt_data(symbol, data_type.value if data_type else None, limit)
    if not rows:
        raise HTTPException(404, f"No alt data for {symbol}")

    return {
        "symbol": symbol,
        "count": len(rows),
        "data": [_jsonable(row) for row in rows],
    }


# --- Subscriptions ---


@router.post("/subscriptions", response_model=SubscriptionResponse, status_code=201)
async def add_subscription(body: SubscriptionRequest):
    """Register a downstream service's interest in a symbol."""
    created = await create_subscription(body)
    await invalidate_subscriptions()
    return created


@router.get("/subscriptions", response_model=List[SubscriptionResponse])
async def get_subscriptions(active_only: bool = True):
    """List symbol subscriptions."""
    cached = await get_cached_subscriptions(active_only)
    if cached is not None:
        return cached
    subs = await list_subscriptions(active_only)
    await cache_subscriptions(active_only, subs)
    return subs


@router.delete("/subscriptions/{sub_id}", status_code=204)
async def remove_subscription(sub_id: int = Path(ge=1, le=2**31 - 1)):
    if not await delete_subscription(sub_id):
        raise HTTPException(404, f"Subscription #{sub_id} not found")
    await invalidate_subscriptions()


# --- Symbol list ---


@router.get("/symbols", summary="All symbols with data in TimescaleDB")
async def list_symbols():
    return {"symbols": await query_symbols()}


app.include_router(router)


# --- Health ---


@app.get("/health")
async def health():
    """503 when the database is down; "degraded" when only the cache is."""
    try:
        pool = await get_pool()
        await pool.fetchval("SELECT 1", timeout=2)
        db_ok = True
    except Exception:
        db_ok = False
    redis_ok = await ping()
    return JSONResponse(
        {
            "status": "ok" if db_ok and redis_ok else "degraded",
            "db": db_ok,
            "redis": redis_ok,
            "service": "datasync-api",
        },
        status_code=200 if db_ok else 503,
    )
