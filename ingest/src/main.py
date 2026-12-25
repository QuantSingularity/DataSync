"""
DataSync - Ingest Service Main
Runs the WebSocket feeds and historical backfill for every subscribed symbol,
writes to TimescaleDB and Redis, and publishes to Kafka.

The streamed symbols are the DEFAULT_*_SYMBOLS plus every active subscription.
Subscriptions are polled, so changes take effect without a restart.
"""

import asyncio
import logging
import os
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from functools import partial
from typing import List, NamedTuple, Optional, Set, Union

from prometheus_client import start_http_server

from common.config import env_bool, env_list, env_secret
from common.runtime import (
    ThrottledLogger,
    configure_logging,
    install_signal_handlers,
    sleep_or_stop,
)
from ingest.src import metrics
from kafka_producer.src.producer import flush_and_stop, publish_bar, publish_tick
from normalize.src.models import (
    AssetClass,
    NormalizedBar,
    NormalizedTick,
    Timeframe,
)
from store.src.batch import BatchWriter
from store.src.cache import cache_price, close_redis, push_tick_to_stream
from store.src.timescale import (
    close_pool,
    get_pool,
    query_active_subscriptions,
    write_bars_batch,
    write_ticks_batch,
)

logger = logging.getLogger("datasync.ingest")
_log = ThrottledLogger(logger)

USE_MOCK = env_bool("USE_MOCK_FEEDS", True)
EQUITY_SYMS = env_list("DEFAULT_EQUITY_SYMBOLS", "AAPL,MSFT,GOOGL,AMZN,TSLA,SPY,QQQ")
CRYPTO_SYMS = env_list("DEFAULT_CRYPTO_SYMBOLS", "BTC/USD,ETH/USD,SOL/USD")
EQUITY_PROVIDER = os.getenv("EQUITY_FEED_PROVIDER", "auto").strip().lower()
POLL_SECONDS = float(os.getenv("SUBSCRIPTION_POLL_SECONDS", "15"))
METRICS_PORT = int(os.getenv("METRICS_PORT", "9100"))
BACKFILL_ATTEMPTS = 6
BACKFILL_RETRY_SECONDS = 30.0
REPAIR_DELAY_SECONDS = 60.0

_repairs: Set[asyncio.Task] = set()


class Symbols(NamedTuple):
    equity: List[str]
    crypto: List[str]


# --- Sinks ---
#
# A feed handler only queues. Each destination drains its own queue, so a slow or
# unreachable one never delays the feed or the other destinations.

Event = Union[NormalizedTick, NormalizedBar]


@contextmanager
def _counting_errors(sink: str):
    try:
        yield
    except Exception:
        metrics.SINK_ERRORS.labels(sink).inc()
        raise


async def _store_ticks(ticks: List[NormalizedTick]) -> None:
    with _counting_errors("ticks"):
        await write_ticks_batch(ticks)


async def _store_bars(bars: List[NormalizedBar]) -> None:
    with _counting_errors("bars"):
        await write_bars_batch(bars)


async def _publish_events(events: List[Event]) -> None:
    with _counting_errors("kafka"):
        for event in events:
            if isinstance(event, NormalizedTick):
                await publish_tick(event)
            else:
                await publish_bar(event)


async def _cache_ticks(ticks: List[NormalizedTick]) -> None:
    for tick in ticks:
        at = tick.time.isoformat()
        cached = await cache_price(
            tick.symbol,
            {
                "price": float(tick.price),
                "bid": None if tick.bid is None else float(tick.bid),
                "ask": None if tick.ask is None else float(tick.ask),
                "time": at,
                "source": tick.source.value,
            },
        )
        streamed = await push_tick_to_stream(
            tick.symbol,
            {"price": str(tick.price), "symbol": tick.symbol, "time": at},
        )
        if cached is False or streamed is False:
            metrics.SINK_ERRORS.labels("cache").inc()


def _sink(name: str, write, **options) -> BatchWriter:
    return BatchWriter(
        write, name=name, on_drop=metrics.DROPPED.labels(name).inc, **options
    )


class Sinks:
    def __init__(self):
        self.ticks = _sink("ticks", _store_ticks)
        self.bars = _sink("bars", _store_bars)
        # One event per write, so a retry never republishes ones already sent.
        self.kafka = _sink("kafka", _publish_events, max_batch=1)
        # Old prices are worthless, so the cache queue is kept short.
        self.cache = _sink("cache", _cache_ticks, max_batch=1, max_pending=1000)

    def start(self) -> None:
        for sink in (self.ticks, self.bars, self.kafka, self.cache):
            sink.start()

    async def close(self) -> None:
        """
        Drain the database first. The limits, plus closing the clients, fit in
        the 30s stop_grace_period set in docker-compose.yml.
        """
        await asyncio.gather(self.ticks.close(12), self.bars.close(12))
        await asyncio.gather(self.kafka.close(4), self.cache.close(4))


sinks = Sinks()


# --- Event handlers ---


async def on_tick(tick: NormalizedTick) -> None:
    if tick.price <= 0:
        return  # an empty quote carries no price
    metrics.TICKS.labels(tick.source.value).inc()
    sinks.ticks.add(tick)
    sinks.kafka.add(tick)
    sinks.cache.add(tick)


async def on_bar(bar: NormalizedBar) -> None:
    metrics.BARS.labels(bar.source.value).inc()
    sinks.bars.add(bar)
    sinks.kafka.add(bar)


# --- Feeds ---


async def resolve_symbols() -> Symbols:
    """Default symbols plus every active subscription."""
    equity, crypto = dict.fromkeys(EQUITY_SYMS), dict.fromkeys(CRYPTO_SYMS)
    for row in await query_active_subscriptions():
        if row["asset_class"] == AssetClass.EQUITY.value:
            equity[row["symbol"]] = None
        elif row["asset_class"] == AssetClass.CRYPTO.value:
            crypto[row["symbol"]] = None
    return Symbols(sorted(equity), sorted(crypto))


def equity_provider() -> str:
    """
    One equity provider at a time: streaming the same symbols from two sources
    would store every trade twice and make bars overwrite each other.
    """
    if EQUITY_PROVIDER in {"alpaca", "polygon"}:
        return EQUITY_PROVIDER
    if not env_secret("ALPACA_API_KEY") and env_secret("POLYGON_API_KEY"):
        return "polygon"
    return "alpaca"


async def run_mock_feeds(symbols: Symbols, stop: asyncio.Event) -> None:
    from ingest.src.mock_feed import (
        run_mock_bar_feed,
        run_mock_crypto_feed,
        run_mock_equity_feed,
    )

    # A TaskGroup cancels the other feeds if one crashes, so that the supervisor
    # never restarts them alongside survivors.
    async with asyncio.TaskGroup() as group:
        group.create_task(run_mock_equity_feed(symbols.equity, on_tick, stop))
        group.create_task(run_mock_crypto_feed(symbols.crypto, on_tick, stop))
        group.create_task(
            run_mock_bar_feed(symbols.equity, AssetClass.EQUITY, on_bar, stop)
        )
        group.create_task(
            run_mock_bar_feed(symbols.crypto, AssetClass.CRYPTO, on_bar, stop)
        )


async def run_live_feeds(symbols: Symbols, stop: asyncio.Event) -> None:
    from ingest.src.alpaca_client import AlpacaStreamClient
    from ingest.src.polygon_client import PolygonStreamClient

    if equity_provider() == "polygon":
        equity = PolygonStreamClient(symbols.equity, on_tick, on_bar, stop)
    else:
        equity = AlpacaStreamClient(
            symbols.equity, AssetClass.EQUITY, on_tick, on_bar, stop
        )
    crypto = AlpacaStreamClient(
        symbols.crypto, AssetClass.CRYPTO, on_tick, on_bar, stop
    )
    from ingest.src.historical import fetch_crypto_bars, fetch_equity_bars

    equity.on_gap = partial(_schedule_repair, fetch_equity_bars, symbols.equity)
    crypto.on_gap = partial(_schedule_repair, fetch_crypto_bars, symbols.crypto)
    async with asyncio.TaskGroup() as group:
        group.create_task(equity.run())
        group.create_task(crypto.run())


async def _repair_gap(fetch, symbols: List[str], lost_at: datetime) -> None:
    """Reload the minute bars missed while a feed was disconnected."""
    # Let the minute in which the feed returned finish first.
    await asyncio.sleep(REPAIR_DELAY_SECONDS)
    try:
        # The margin covers the time it takes to notice a dead connection.
        result = await fetch(
            symbols,
            timeframe=Timeframe.ONE_MIN,
            start=lost_at - timedelta(minutes=2),
        )
        if result.failed:
            logger.error("Could not repair bars for %s", ", ".join(result.failed))
    except Exception as exc:
        logger.error("Gap repair failed: %s", exc)


def _schedule_repair(fetch, symbols: List[str], lost_at: datetime) -> None:
    if not symbols:
        return
    task = asyncio.create_task(_repair_gap(fetch, symbols, lost_at))
    _repairs.add(task)
    task.add_done_callback(_repairs.discard)


async def _load_history(symbols: Symbols) -> Symbols:
    """One backfill attempt. Returns the symbols that failed."""
    if USE_MOCK:
        from ingest.src.mock_feed import mock_daily_bars

        await write_bars_batch(
            mock_daily_bars(symbols.equity, AssetClass.EQUITY)
            + mock_daily_bars(symbols.crypto, AssetClass.CRYPTO)
        )
        return Symbols([], [])

    from ingest.src.historical import fetch_crypto_bars, fetch_equity_bars

    midnight = datetime.now(timezone.utc).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    failed = []
    for fetch, wanted in (
        (fetch_equity_bars, symbols.equity),
        (fetch_crypto_bars, symbols.crypto),
    ):
        if not wanted:
            failed.append([])
            continue
        # Completed days only: a daily bar for today would be out of date at once.
        # Today's is built from minute bars, loaded from yesterday so that the
        # newest days are complete even before their daily bar is available.
        daily = await fetch(wanted, end=midnight - timedelta(seconds=1))
        minutes = await fetch(
            wanted, timeframe=Timeframe.ONE_MIN, start=midnight - timedelta(days=1)
        )
        failed.append(sorted(set(daily.failed) | set(minutes.failed)))
    return Symbols(*failed)


async def backfill(symbols: Symbols, stop: asyncio.Event) -> None:
    """Load history for newly added symbols, retrying the ones that fail."""
    delay = BACKFILL_RETRY_SECONDS
    for attempt in range(1, BACKFILL_ATTEMPTS + 1):
        try:
            symbols = await _load_history(symbols)
        except Exception as exc:
            logger.error("Historical backfill failed: %s", exc)
        else:
            if not (symbols.equity or symbols.crypto):
                return
        if attempt == BACKFILL_ATTEMPTS or await sleep_or_stop(stop, delay):
            break
        delay = min(delay * 2, 600)
    logger.error(
        "No history for %s; restart to try again",
        ", ".join(symbols.equity + symbols.crypto),
    )


async def supervise(stop: asyncio.Event) -> None:
    """Keep the feeds running for the current symbols until asked to stop."""
    run_feeds = run_mock_feeds if USE_MOCK else run_live_feeds
    current: Optional[Symbols] = None
    feeds: Optional[asyncio.Task] = None
    backfills: Set[asyncio.Task] = set()

    try:
        while not stop.is_set():
            try:
                wanted = await asyncio.wait_for(resolve_symbols(), 10)
            except Exception as exc:
                _log.error("symbols", "Could not read subscriptions: %s", exc)
                wanted = current or Symbols(EQUITY_SYMS, CRYPTO_SYMS)

            crashed = bool(feeds and feeds.done() and feeds.exception())
            if crashed:
                logger.error("Feeds stopped unexpectedly: %s", feeds.exception())

            if wanted != current or crashed:
                logger.info("Streaming %s", ", ".join(wanted.equity + wanted.crypto))
                await _cancel(feeds)
                feeds = asyncio.create_task(run_feeds(wanted, stop))

                previous = current or Symbols([], [])
                added = Symbols(
                    [s for s in wanted.equity if s not in previous.equity],
                    [s for s in wanted.crypto if s not in previous.crypto],
                )
                if added.equity or added.crypto:
                    # Backfill alongside the live feeds rather than before them.
                    task = asyncio.create_task(backfill(added, stop))
                    backfills.add(task)
                    task.add_done_callback(backfills.discard)
                current = wanted

            await sleep_or_stop(stop, POLL_SECONDS)
    finally:
        for task in [feeds, *backfills, *_repairs]:
            await _cancel(task)


async def _cancel(task: Optional[asyncio.Task]) -> None:
    if task is None:
        return
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


async def _wait_for_database(stop: asyncio.Event) -> bool:
    while not stop.is_set():
        try:
            await get_pool()
            return True
        except Exception as exc:
            logger.warning("Database not ready: %s", exc)
            await sleep_or_stop(stop, 3)
    return False


async def main() -> None:
    configure_logging()
    stop = asyncio.Event()
    install_signal_handlers(stop)
    logger.info("DataSync Ingest Service starting (mock feeds: %s)", USE_MOCK)
    start_http_server(METRICS_PORT)

    try:
        if await _wait_for_database(stop):
            sinks.start()
            await supervise(stop)
    finally:
        await sinks.close()
        await flush_and_stop()
        await close_redis()
        await close_pool()
        logger.info("Ingest service stopped")


if __name__ == "__main__":
    asyncio.run(main())
