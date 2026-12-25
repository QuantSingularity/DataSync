"""
DataSync - Redis Cache Layer
Caches frequently accessed price data and bar series.

Redis is an accelerator, not a source of truth: every function here logs and
carries on when Redis is unavailable, so an outage never fails a request.
"""

import json
import logging
import os
from datetime import datetime
from decimal import Decimal
from typing import Any, Dict, List, Optional

import redis.asyncio as aioredis
from redis.exceptions import RedisError

from common.runtime import ThrottledLogger

logger = logging.getLogger("datasync.cache")
_log = ThrottledLogger(logger)

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
CACHE_TTL = int(os.getenv("CACHE_TTL_SECONDS", "60"))
BARS_CACHE_TTL = int(os.getenv("BARS_CACHE_TTL_SECONDS", "300"))
SUBSCRIPTIONS_CACHE_TTL = 60

_redis: Optional[aioredis.Redis] = None


def _default(value: Any) -> Any:
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError(f"Not serializable: {type(value)}")


async def get_redis() -> aioredis.Redis:
    global _redis
    if _redis is None:
        _redis = aioredis.from_url(
            REDIS_URL,
            decode_responses=True,
            socket_connect_timeout=2,
            socket_timeout=2,
        )
    return _redis


async def close_redis() -> None:
    global _redis
    if _redis is not None:
        await _redis.aclose()
        _redis = None


async def ping() -> bool:
    try:
        r = await get_redis()
        return bool(await r.ping())
    except (RedisError, OSError):
        return False


async def _get_json(key: str) -> Any:
    try:
        r = await get_redis()
        raw = await r.get(key)
    except (RedisError, OSError) as exc:
        _log.error("read", "Redis read failed: %s", exc)
        return None
    return json.loads(raw) if raw else None


async def _set_json(key: str, value: Any, ttl: int) -> bool:
    try:
        r = await get_redis()
        await r.setex(key, ttl, json.dumps(value, default=_default))
    except (RedisError, OSError) as exc:
        _log.error("write", "Redis write failed: %s", exc)
        return False
    return True


# --- Price cache (latest tick per symbol) ---


def _price_key(symbol: str) -> str:
    return f"datasync:price:{symbol.upper()}"


async def cache_price(
    symbol: str, price_data: Dict[str, Any], ttl: int = CACHE_TTL
) -> bool:
    return await _set_json(_price_key(symbol), price_data, ttl)


async def get_cached_price(symbol: str) -> Optional[Dict[str, Any]]:
    return await _get_json(_price_key(symbol))


# --- Bar series cache ---


def _bars_key(symbol: str, timeframe: str, from_ts: str, to_ts: str, limit: int) -> str:
    return f"datasync:bars:{symbol.upper()}:{timeframe}:{from_ts}:{to_ts}:{limit}"


async def cache_bars(
    symbol: str,
    timeframe: str,
    from_ts: str,
    to_ts: str,
    limit: int,
    bars: List[Dict[str, Any]],
    ttl: int = BARS_CACHE_TTL,
) -> None:
    await _set_json(_bars_key(symbol, timeframe, from_ts, to_ts, limit), bars, ttl)


async def get_cached_bars(
    symbol: str, timeframe: str, from_ts: str, to_ts: str, limit: int
) -> Optional[List[Dict[str, Any]]]:
    return await _get_json(_bars_key(symbol, timeframe, from_ts, to_ts, limit))


# --- Subscription cache ---


def _subs_key(active_only: bool) -> str:
    return f"datasync:subscriptions:{'active' if active_only else 'all'}"


async def cache_subscriptions(active_only: bool, subs: List[Dict[str, Any]]) -> None:
    await _set_json(_subs_key(active_only), subs, SUBSCRIPTIONS_CACHE_TTL)


async def get_cached_subscriptions(
    active_only: bool,
) -> Optional[List[Dict[str, Any]]]:
    return await _get_json(_subs_key(active_only))


async def invalidate_subscriptions() -> None:
    try:
        r = await get_redis()
        await r.delete(_subs_key(True), _subs_key(False))
    except (RedisError, OSError) as exc:
        _log.error("delete", "Redis delete failed: %s", exc)


# --- Latest tick streaming cache ---


async def push_tick_to_stream(symbol: str, tick_data: Dict[str, Any]) -> bool:
    """Push a tick to a Redis stream for real-time consumers."""
    try:
        r = await get_redis()
        await r.xadd(
            f"datasync:stream:{symbol.upper()}",
            {k: str(v) for k, v in tick_data.items()},
            maxlen=1000,
            approximate=True,
        )
    except (RedisError, OSError) as exc:
        _log.error("stream", "Redis stream write failed: %s", exc)
        return False
    return True
