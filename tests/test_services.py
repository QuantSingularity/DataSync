"""Batching, failure isolation, the Kafka producer and the ingest supervisor."""

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest

from ingest.src import main as ingest
from ingest.src.mock_feed import _make_tick, mock_daily_bars
from kafka_producer.src import producer as kafka
from normalize.src.models import AssetClass
from store.src import cache
from store.src.batch import BatchWriter


def tick(price=185.0):
    return _make_tick("AAPL", price, AssetClass.EQUITY)


# --- Batched writes ---


async def test_batch_writer_writes_in_batches_and_drains_on_close():
    batches = []

    async def write(items):
        batches.append(list(items))

    writer = BatchWriter(write, max_batch=3, interval_s=60)
    writer.start()
    for item in range(8):
        writer.add(item)
    await writer.close()

    assert [i for batch in batches for i in batch] == list(range(8))
    assert max(len(batch) for batch in batches) == 3


async def test_batch_writer_retries_without_losing_or_reordering():
    written, outage = [], [True]

    async def write(items):
        if outage[0]:
            raise ConnectionError("database down")
        written.extend(items)

    writer = BatchWriter(write, max_batch=2)
    for item in range(5):
        writer.add(item)
    assert await writer.flush() is False
    assert writer.pending == 5

    outage[0] = False
    assert await writer.flush() is True
    assert written == list(range(5))


async def test_batch_writer_isolates_an_unwritable_row():
    written, dropped = [], []

    async def write(items):
        if "bad" in items:
            raise ValueError("cannot encode")
        written.extend(items)

    writer = BatchWriter(write, on_drop=dropped.append)
    for item in ("a", "bad", "b"):
        writer.add(item)
    await writer.flush()

    assert written == ["a", "b"]
    assert dropped == [1]


def test_batch_writer_buffer_is_bounded():
    dropped = []
    writer = BatchWriter(None, max_pending=3, on_drop=dropped.append)
    for item in range(5):
        writer.add(item)
    assert writer.pending == 3
    assert sum(dropped) == 2


async def test_an_outage_during_row_by_row_writing_loses_no_good_rows():
    written, calls = [], []

    async def write(items):
        calls.append(len(items))
        if "bad" in items:
            raise ValueError("cannot encode")
        if len(calls) == 3:
            raise ConnectionError("database went away")
        written.extend(items)

    writer = BatchWriter(write)
    for item in ("a", "b", "bad", "c"):
        writer.add(item)

    assert await writer.flush() is False
    assert await writer.flush() is True
    assert written == ["a", "b", "c"]


async def test_close_gives_up_on_a_stalled_destination():
    async def stall(items):
        await asyncio.sleep(60)

    writer = BatchWriter(stall)
    writer.start()
    writer.add("a")
    await asyncio.wait_for(writer.close(timeout=0.2), 2)
    assert writer.pending == 1


async def test_close_keeps_retrying_through_a_short_outage():
    written, calls = [], []

    async def write(items):
        calls.append(1)
        if len(calls) < 3:
            raise ConnectionError("restarting")
        written.extend(items)

    writer = BatchWriter(write, interval_s=0.05)
    writer.add("a")
    await writer.close(timeout=2)
    assert written == ["a"]


async def test_minute_bars_are_reloaded_after_a_gap(monkeypatch):
    calls = []

    async def fetch(symbols, **kwargs):
        calls.append((symbols, kwargs))
        return SimpleNamespace(failed=[])

    monkeypatch.setattr(ingest, "REPAIR_DELAY_SECONDS", 0)
    lost_at = datetime(2026, 1, 5, 12, 0, tzinfo=timezone.utc)

    ingest._schedule_repair(fetch, ["AAPL"], lost_at)
    await asyncio.gather(*ingest._repairs)

    assert calls == [
        (["AAPL"], {"timeframe": "1m", "start": lost_at - timedelta(minutes=2)})
    ]


# --- Kafka ---


async def test_failed_kafka_start_is_discarded_and_retried(monkeypatch):
    created = []

    class Flaky:
        def __init__(self, **kwargs):
            self.stopped = False
            created.append(self)

        async def start(self):
            if len(created) == 1:
                raise ConnectionError("no brokers")

        async def stop(self):
            self.stopped = True

        async def flush(self):
            pass

    monkeypatch.setattr(kafka, "AIOKafkaProducer", Flaky)
    await kafka.flush_and_stop()

    with pytest.raises(ConnectionError):
        await kafka.get_producer()
    assert created[0].stopped
    with pytest.raises(kafka.KafkaUnavailable):
        await kafka.get_producer()  # cooling down, no new attempt
    assert len(created) == 1

    monkeypatch.setattr(kafka, "_retry_after", 0.0)
    assert await kafka.get_producer() is created[1]
    await kafka.flush_and_stop()


async def test_concurrent_callers_get_one_started_producer(monkeypatch):
    created = []

    class Slow:
        def __init__(self, **kwargs):
            self.started = False
            created.append(self)

        async def start(self):
            await asyncio.sleep(0.02)
            self.started = True

        async def stop(self):
            pass

        async def flush(self):
            pass

    monkeypatch.setattr(kafka, "AIOKafkaProducer", Slow)
    await kafka.flush_and_stop()
    producers = await asyncio.gather(*[kafka.get_producer() for _ in range(5)])

    assert len(created) == 1
    assert all(p.started for p in producers)
    await kafka.flush_and_stop()


# --- Cache ---


async def test_cache_outage_is_not_an_error(monkeypatch):
    monkeypatch.setattr(cache, "REDIS_URL", "redis://127.0.0.1:1/0")
    monkeypatch.setattr(cache, "_redis", None)

    await cache.cache_price("AAPL", {"price": 1.0})
    await cache.push_tick_to_stream("AAPL", {"price": "1"})
    await cache.invalidate_subscriptions()
    assert await cache.get_cached_price("AAPL") is None
    assert await cache.ping() is False
    await cache.close_redis()


# --- Ingest ---


@pytest.fixture
def sinks(monkeypatch):
    """Fresh ingest queues with in-memory destinations."""
    stored, cached = [], {}

    async def store(items):
        stored.extend(items)

    async def fake_cache_price(symbol, data):
        cached[symbol] = data

    async def nothing(*args):
        pass

    monkeypatch.setattr(ingest, "write_ticks_batch", store)
    monkeypatch.setattr(ingest, "write_bars_batch", store)
    monkeypatch.setattr(ingest, "publish_tick", nothing)
    monkeypatch.setattr(ingest, "publish_bar", nothing)
    monkeypatch.setattr(ingest, "cache_price", fake_cache_price)
    monkeypatch.setattr(ingest, "push_tick_to_stream", nothing)
    fresh = ingest.Sinks()
    monkeypatch.setattr(ingest, "sinks", fresh)
    return fresh, stored, cached


@pytest.mark.parametrize("slow", ["publish_tick", "cache_price", "write_ticks_batch"])
async def test_a_hung_destination_delays_neither_the_feed_nor_the_others(
    sinks, monkeypatch, slow
):
    queues, stored, cached = sinks
    published = []

    async def publish(event):
        published.append(event)

    async def hang(*args):
        await asyncio.sleep(60)

    monkeypatch.setattr(ingest, "publish_tick", publish)
    monkeypatch.setattr(ingest, slow, hang)
    queues.start()

    started = asyncio.get_running_loop().time()
    for _ in range(100):
        await ingest.on_tick(tick())
    assert asyncio.get_running_loop().time() - started < 0.5

    await asyncio.sleep(0.7)
    if slow != "write_ticks_batch":
        assert len(stored) == 100
    if slow != "publish_tick":
        assert len(published) == 100
    if slow != "cache_price":
        assert cached["AAPL"]["source"] == "mock"

    for queue in (queues.ticks, queues.bars, queues.kafka, queues.cache):
        queue._task.cancel()


async def test_events_reach_every_destination_on_shutdown(sinks):
    queues, stored, cached = sinks
    bar = mock_daily_bars(["AAPL"], AssetClass.EQUITY, days=1)[0]
    queues.start()

    await ingest.on_tick(tick())
    await ingest.on_bar(bar)
    await queues.close()

    assert len(stored) == 2
    assert "AAPL" in cached
    assert queues.kafka.pending == 0


async def test_ticks_without_a_price_are_ignored(sinks):
    queues, _, _ = sinks
    await ingest.on_tick(tick().model_copy(update={"price": Decimal("0")}))
    assert queues.ticks.pending == queues.kafka.pending == 0


async def test_failed_backfills_are_retried_for_those_symbols_only(monkeypatch):
    attempts = []

    async def load(symbols):
        attempts.append(symbols)
        failing = ["MSFT"] if len(attempts) < 3 else []
        return ingest.Symbols(failing, [])

    monkeypatch.setattr(ingest, "_load_history", load)
    monkeypatch.setattr(ingest, "BACKFILL_RETRY_SECONDS", 0.01)

    await ingest.backfill(ingest.Symbols(["AAPL", "MSFT"], []), asyncio.Event())

    assert [a.equity for a in attempts] == [["AAPL", "MSFT"], ["MSFT"], ["MSFT"]]


async def test_backfill_gives_up_eventually(monkeypatch):
    attempts = []

    async def load(symbols):
        attempts.append(symbols)
        raise ConnectionError("provider down")

    monkeypatch.setattr(ingest, "_load_history", load)
    monkeypatch.setattr(ingest, "BACKFILL_RETRY_SECONDS", 0.001)

    await ingest.backfill(ingest.Symbols(["AAPL"], []), asyncio.Event())

    assert len(attempts) == ingest.BACKFILL_ATTEMPTS


async def test_live_backfill_skips_todays_daily_bar(monkeypatch):
    from ingest.src import historical

    calls = []

    async def fetch(symbols, **kwargs):
        calls.append(kwargs)
        return historical.Backfill(1, [])

    monkeypatch.setattr(ingest, "USE_MOCK", False)
    monkeypatch.setattr(historical, "fetch_equity_bars", fetch)

    failed = await ingest._load_history(ingest.Symbols(["AAPL"], []))

    daily, minutes = calls
    midnight = minutes["start"] + timedelta(days=1)
    assert (midnight.hour, midnight.minute, midnight.second) == (0, 0, 0)
    assert daily["end"] < midnight
    assert minutes["timeframe"] == "1m"
    assert failed == ingest.Symbols([], [])


async def test_new_subscriptions_are_streamed_without_a_restart(monkeypatch):
    rows, started, backfilled = [], [], []
    stop = asyncio.Event()

    async def subscriptions():
        return list(rows)

    async def feeds(symbols, stop_event):
        started.append(symbols)
        await stop_event.wait()

    async def fake_backfill(symbols, stop_event):
        backfilled.append(symbols)

    monkeypatch.setattr(ingest, "EQUITY_SYMS", ["AAPL"])
    monkeypatch.setattr(ingest, "CRYPTO_SYMS", [])
    monkeypatch.setattr(ingest, "POLL_SECONDS", 0.01)
    monkeypatch.setattr(ingest, "USE_MOCK", True)
    monkeypatch.setattr(ingest, "query_active_subscriptions", subscriptions)
    monkeypatch.setattr(ingest, "run_mock_feeds", feeds)
    monkeypatch.setattr(ingest, "backfill", fake_backfill)

    task = asyncio.create_task(ingest.supervise(stop))
    await asyncio.sleep(0.05)
    rows.append({"symbol": "NVDA", "asset_class": "equity"})
    await asyncio.sleep(0.05)
    stop.set()
    await asyncio.wait_for(task, 2)

    assert [s.equity for s in started] == [["AAPL"], ["AAPL", "NVDA"]]
    assert [s.equity for s in backfilled] == [["AAPL"], ["NVDA"]]


async def test_a_crashing_feed_takes_its_siblings_with_it(monkeypatch):
    cancelled = []

    async def crash(*args):
        await asyncio.sleep(0.01)
        raise RuntimeError("feed bug")

    async def forever(*args):
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            cancelled.append(True)
            raise

    monkeypatch.setattr("ingest.src.mock_feed.run_mock_equity_feed", crash)
    monkeypatch.setattr("ingest.src.mock_feed.run_mock_crypto_feed", forever)
    monkeypatch.setattr("ingest.src.mock_feed.run_mock_bar_feed", forever)

    with pytest.raises(ExceptionGroup):
        await ingest.run_mock_feeds(ingest.Symbols([], []), asyncio.Event())

    assert len(cancelled) == 3


@pytest.mark.parametrize(
    "setting, alpaca_key, polygon_key, expected",
    [
        ("auto", "a", "p", "alpaca"),
        ("auto", "", "p", "polygon"),
        ("auto", "", "", "alpaca"),
        ("polygon", "a", "p", "polygon"),
    ],
)
def test_only_one_equity_provider_is_used(
    monkeypatch, setting, alpaca_key, polygon_key, expected
):
    monkeypatch.setattr(ingest, "EQUITY_PROVIDER", setting)
    monkeypatch.setenv("ALPACA_API_KEY", alpaca_key)
    monkeypatch.setenv("POLYGON_API_KEY", polygon_key)
    assert ingest.equity_provider() == expected


def test_mock_history_is_stable_and_well_formed():
    first = mock_daily_bars(["AAPL"], AssetClass.EQUITY, days=30)
    again = mock_daily_bars(["AAPL"], AssetClass.EQUITY, days=30)

    assert first == again
    assert len(first) == 30
    for bar in first:
        assert bar.low <= min(bar.open, bar.close)
        assert bar.high >= max(bar.open, bar.close)
