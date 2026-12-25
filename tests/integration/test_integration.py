"""
Tests against a real TimescaleDB (with infra/timescaledb/init.sql applied) and
Redis. Set TEST_DATABASE_URL and TEST_REDIS_URL to run them.

Only rows for symbols starting with "ZZ" are created and removed.
"""

import asyncio
import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from api.src.main import app
from ingest.src import main as ingest
from ingest.src.mock_feed import _make_tick
from normalize.src.models import AssetClass, NormalizedAltData, NormalizedBar
from store.src import cache, timescale

DATABASE_URL = os.getenv("TEST_DATABASE_URL", "")
REDIS_URL = os.getenv("TEST_REDIS_URL", "")

if not (DATABASE_URL and REDIS_URL):
    if os.getenv("REQUIRE_INTEGRATION"):
        raise RuntimeError("TEST_DATABASE_URL and TEST_REDIS_URL are required")
    pytest.skip("real services not configured", allow_module_level=True)

START = datetime(2026, 1, 5, tzinfo=timezone.utc)  # a Monday
CRYPTO = "ZZC/USD"


async def _clean():
    pool = await timescale.get_pool()
    for table in ("ticks", "bars", "alt_data", "subscriptions"):
        await pool.execute(f"DELETE FROM {table} WHERE symbol LIKE 'ZZ%'")
    redis = await cache.get_redis()
    keys = [key async for key in redis.scan_iter("datasync:*ZZ*")]
    keys += [key async for key in redis.scan_iter("datasync:subscriptions:*")]
    if keys:
        await redis.delete(*keys)


@pytest_asyncio.fixture(autouse=True)
async def services(monkeypatch):
    monkeypatch.setattr(timescale, "DATABASE_URL", DATABASE_URL)
    monkeypatch.setattr(cache, "REDIS_URL", REDIS_URL)
    await _clean()
    yield
    await _clean()
    await cache.close_redis()
    await timescale.close_pool()


@pytest_asyncio.fixture
async def client():
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as http:
        yield http


def bar(minutes, price, timeframe="1m", symbol="ZZA", volume=10, vwap=None):
    return NormalizedBar(
        time=START + timedelta(minutes=minutes),
        symbol=symbol,
        asset_class=AssetClass.EQUITY,
        timeframe=timeframe,
        source="mock",
        open=price,
        high=price + 2,
        low=price - 1,
        close=price + 1,
        volume=volume,
        trade_count=3,
        vwap=price if vwap is None else vwap,
    )


def a_tick(symbol="ZZA", price=100.0, asset_class=AssetClass.EQUITY):
    return _make_tick(symbol, price, asset_class)


async def test_ticks_are_stored_singly_and_in_batches():
    await timescale.write_tick(a_tick())
    assert await timescale.write_ticks_batch([a_tick(), a_tick()]) == 2

    now = datetime.now(timezone.utc)
    rows = await timescale.query_ticks("ZZA", now - timedelta(minutes=1), now)
    assert len(rows) == 3


async def test_alt_data_payload_round_trips_as_an_object(client):
    await timescale.write_alt_data(
        NormalizedAltData(
            data_type="onchain",
            source="coingecko",
            symbol=CRYPTO,
            payload={"market_cap": 5},
        )
    )
    r = await client.get("/alt-data/ZZC%2FUSD")
    assert r.status_code == 200
    assert r.json()["data"][0]["payload"] == {"market_cap": 5}


async def test_limit_returns_the_latest_rows_and_is_part_of_the_cache_key(client):
    await timescale.write_bars_batch([bar(i, 100 + i, "1d") for i in range(10)])
    query = "from=2026-01-01T00:00:00&to=2026-02-01T00:00:00"

    two = (await client.get(f"/bars/ZZA?{query}&limit=2")).json()
    nine = (await client.get(f"/bars/ZZA?{query}&limit=9")).json()

    assert [b["open"] for b in two["bars"]] == [108, 109]
    assert len(nine["bars"]) == 9 and nine["cached"] is False
    assert two["bars"][0]["time"] == "2026-01-05T00:08:00+00:00"
    assert two["bars"][0]["trade_count"] == 3


async def test_open_ended_bar_queries_are_cached(client):
    await timescale.write_bars_batch([bar(0, 100, "1d")])
    first = await client.get("/bars/ZZA?from=2026-01-01T00:00:00")
    second = await client.get("/bars/ZZA?from=2026-01-01T00:00:00")
    assert (first.json()["cached"], second.json()["cached"]) == (False, True)


async def test_upsert_replaces_the_whole_bar():
    await timescale.write_bar(bar(0, 100))
    await timescale.write_bars_batch([bar(0, 200)])
    rows = await timescale.query_bars("ZZA", "1m", START, START + timedelta(1))
    assert len(rows) == 1
    assert (rows[0]["open"], rows[0]["high"], rows[0]["low"]) == (200, 202, 199)


async def test_coarser_timeframes_are_rolled_up_from_minute_bars():
    await timescale.write_bars_batch(
        [bar(0, 100, volume=1), bar(1, 110, volume=3), bar(5, 120)]
    )
    rows = await timescale.query_bars("ZZA", "5m", START, START + timedelta(hours=1))

    assert [r["time"] for r in rows] == [START, START + timedelta(minutes=5)]
    first = rows[0]
    assert (first["open"], first["high"], first["low"], first["close"]) == (
        100,
        112,
        99,
        111,
    )
    assert first["volume"] == 4 and first["trade_count"] == 6
    assert first["vwap"] == Decimal("107.5")
    assert first["timeframe"] == "5m"

    # A range starting mid-bucket does not return that partial bucket.
    later = await timescale.query_bars(
        "ZZA", "5m", START + timedelta(minutes=1), START + timedelta(hours=1)
    )
    assert [r["time"] for r in later] == [START + timedelta(minutes=5)]


async def test_price_and_bars_for_crypto_symbols(client):
    await timescale.write_ticks_batch([a_tick(CRYPTO, 50.0, AssetClass.CRYPTO)])
    await timescale.write_bars_batch([bar(0, 50, "1d", symbol=CRYPTO)])

    price = await client.get("/price/ZZC%2FUSD")
    assert price.status_code == 200 and price.json()["price"] == 50.0
    bars = await client.get("/bars/ZZC/USD?from=2026-01-01T00:00:00")
    assert bars.status_code == 200


async def test_subscription_changes_are_visible_immediately(client):
    async def listed(active_only=True):
        r = await client.get(f"/subscriptions?active_only={active_only}")
        return {s["symbol"]: s["is_active"] for s in r.json() if s["id"]}

    assert "ZZNEW" not in await listed()  # primes the cache
    created = await client.post(
        "/subscriptions",
        json={"service_name": "t", "symbol": "zznew", "asset_class": "equity"},
    )
    assert created.status_code == 201
    assert (await listed())["ZZNEW"] is True
    assert "ZZNEW" in (await ingest.resolve_symbols()).equity

    deleted = await client.delete(f"/subscriptions/{created.json()['id']}")
    assert deleted.status_code == 204
    assert "ZZNEW" not in await listed()
    assert (await listed(False))["ZZNEW"] is False
    assert "ZZNEW" not in (await ingest.resolve_symbols()).equity


async def test_ingest_stores_ticks_and_bars_end_to_end(monkeypatch):
    async def no_kafka(event):
        pass

    monkeypatch.setattr(ingest, "publish_tick", no_kafka)
    monkeypatch.setattr(ingest, "publish_bar", no_kafka)
    sinks = ingest.Sinks()
    monkeypatch.setattr(ingest, "sinks", sinks)

    sinks.start()
    for price in (10.0, 11.0, 12.0):
        await ingest.on_tick(a_tick(price=price))
        await asyncio.sleep(0.01)
    await ingest.on_bar(bar(0, 100))
    await sinks.close()

    now = datetime.now(timezone.utc)
    rows = await timescale.query_ticks("ZZA", now - timedelta(minutes=1), now)
    assert [r["price"] for r in rows] == [10, 11, 12]
    assert len(await timescale.query_bars("ZZA", "1m", START, now)) == 1
    assert (await cache.get_cached_price("ZZA"))["source"] == "mock"


def today(minutes=0):
    midnight = datetime.now(timezone.utc).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    return midnight + timedelta(minutes=minutes)


def at(time, price, timeframe):
    return bar(0, price, timeframe).model_copy(update={"time": time})


async def test_today_is_added_to_stored_daily_history(client):
    yesterday = today() - timedelta(days=1)
    await timescale.write_bars_batch(
        [
            # Providers stamp daily bars at their own midnight, not at 00:00 UTC.
            at(yesterday + timedelta(hours=5), 100, "1d"),
            at(yesterday + timedelta(hours=10), 555, "1m"),
            at(today(), 200, "1m"),
        ]
    )
    rows = (await client.get("/bars/ZZA")).json()["bars"]

    # One bar per day: the stored one for yesterday, a roll-up for today.
    assert [r["open"] for r in rows] == [100, 200]
    assert rows[-1]["time"] == today().isoformat()


async def test_a_stale_snapshot_of_today_loses_to_live_minutes():
    await timescale.write_bars_batch([at(today(), 100, "1d"), at(today(), 300, "1m")])
    rows = await timescale.query_bars("ZZA", "1d", today(), today(1439))
    assert [r["open"] for r in rows] == [300]


async def test_weeks_include_stored_days_and_the_day_in_progress():
    monday = today() - timedelta(days=today().weekday())
    days = [at(monday + timedelta(days=d), 100, "1d") for d in range(today().weekday())]
    await timescale.write_bars_batch(days + [at(today(), 100, "1m")])

    rows = await timescale.query_bars("ZZA", "1w", monday, today(1439))

    assert [r["time"] for r in rows] == [monday]
    assert rows[0]["volume"] == 10 * (len(days) + 1)


async def test_gaps_in_a_stored_timeframe_are_filled():
    await timescale.write_bars_batch(
        [bar(0, 100, "1h"), bar(60, 200, "1m"), bar(120, 300, "1h")]
    )
    rows = await timescale.query_bars("ZZA", "1h", START, START + timedelta(hours=3))
    assert [r["open"] for r in rows] == [100, 200, 300]


async def test_leftover_mock_bars_do_not_mix_with_real_ones():
    day = today() - timedelta(days=1)
    real = at(day + timedelta(hours=5), 250, "1d")
    await timescale.write_bars_batch(
        [at(day, 185, "1d"), real.model_copy(update={"source": "alpaca"})]
    )

    daily = await timescale.query_bars("ZZA", "1d", day, today())
    assert [(r["source"], r["open"]) for r in daily] == [("alpaca", 250)]
    weekly = await timescale.query_bars(
        "ZZA", "1w", day - timedelta(days=7), today(1439)
    )
    assert [r["open"] for r in weekly] == [250]
