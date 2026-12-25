"""
DataSync - Alternative Data Pipeline
Ingests: news sentiment (NewsAPI), social volume (mock), and crypto market
metrics (CoinGecko, stored as the "onchain" data type).
All data is normalized to NormalizedAltData, published to Kafka and stored in
TimescaleDB. Mock data is only generated while USE_MOCK_FEEDS is true.
"""

import asyncio
import logging
import os
import random
import re
from datetime import datetime, timezone
from typing import Awaitable, Callable, List

import httpx
from prometheus_client import Counter, start_http_server

from common.config import env_bool, env_list, env_secret
from common.runtime import configure_logging, install_signal_handlers, sleep_or_stop
from kafka_producer.src.producer import flush_and_stop, publish_alt_data
from normalize.src.models import AltDataType, NormalizedAltData
from store.src.timescale import close_pool, write_alt_data

logger = logging.getLogger("datasync.alt-data")

USE_MOCK = env_bool("USE_MOCK_FEEDS", True)
NEWS_API_KEY = env_secret("NEWS_API_KEY")
NEWS_INTERVAL_MINS = int(os.getenv("NEWS_FETCH_INTERVAL_MINUTES", "15"))
COINGECKO_BASE = os.getenv("COINGECKO_BASE_URL", "https://api.coingecko.com/api/v3")
COINGECKO_INTERVAL = int(os.getenv("COINGECKO_FETCH_INTERVAL_MINUTES", "5"))
SOCIAL_INTERVAL_S = 300
METRICS_PORT = int(os.getenv("METRICS_PORT", "9101"))

EQUITY_SYMBOLS = env_list("DEFAULT_EQUITY_SYMBOLS", "AAPL,MSFT,GOOGL,TSLA")
CRYPTO_SYMBOLS = env_list("DEFAULT_CRYPTO_SYMBOLS", "BTC/USD,ETH/USD,SOL/USD")

# CoinGecko coin IDs for the crypto symbols
COINGECKO_COINS = {
    "BTC/USD": "bitcoin",
    "ETH/USD": "ethereum",
    "SOL/USD": "solana",
}

ITEMS = Counter("datasync_alt_items_total", "Alternative data items", ["data_type"])
ERRORS = Counter("datasync_alt_errors_total", "Failed writes", ["sink"])


# --- Simple sentiment scorer ---

# Inflections are listed explicitly: crude suffix stripping would also match
# unrelated words.
POSITIVE_WORDS = frozenset("""
    surge surges surged surging  gain gains gained gaining
    rise rises rose risen rising  soar soars soared soaring
    rally rallies rallied rallying  beat beats beating
    profit profits profitable  growth grow grows grew growing
    bullish  upgrade upgrades upgraded  record records
    strong stronger strongest  positive
""".split())

NEGATIVE_WORDS = frozenset("""
    fall falls fell fallen falling  drop drops dropped dropping
    plunge plunges plunged plunging  crash crashes crashed crashing
    loss losses lose loses lost  miss misses missed
    weak weaker weakest weakness  bearish  downgrade downgrades downgraded
    cut cuts cutting  decline declines declined declining
    negative  risk risks
""".split())


def _simple_sentiment(text: str) -> float:
    """Score text sentiment from -1.0 to +1.0 using keyword matching."""
    words = re.findall(r"[a-z]+", text.lower())
    pos = sum(1 for w in words if w in POSITIVE_WORDS)
    neg = sum(1 for w in words if w in NEGATIVE_WORDS)
    total = pos + neg
    if total == 0:
        return 0.0
    return round((pos - neg) / total, 4)


# --- News sentiment ---


async def fetch_news_sentiment(symbols: List[str]) -> List[NormalizedAltData]:
    """
    Fetch news for equity symbols from NewsAPI and score sentiment.
    Without NEWS_API_KEY, returns mock data in mock mode and nothing otherwise.
    """
    results = []

    if not NEWS_API_KEY:
        if not USE_MOCK:
            logger.warning("NEWS_API_KEY not set - skipping news sentiment")
            return results
        for symbol in symbols:
            score = round(random.uniform(-0.5, 0.8), 4)
            alt = NormalizedAltData(
                time=datetime.now(timezone.utc),
                data_type=AltDataType.NEWS_SENTIMENT,
                source="newsapi-mock",
                symbol=symbol,
                score=score,
                payload={
                    "articles": 2,
                    "top_headline": f"Mock news for {symbol}",
                    "sentiment": score,
                },
            )
            results.append(alt)
        return results

    async with httpx.AsyncClient(timeout=30) as client:
        for symbol in symbols:
            try:
                resp = await client.get(
                    "https://newsapi.org/v2/everything",
                    # A header keeps the key out of URLs, logs and error text.
                    headers={"X-Api-Key": NEWS_API_KEY},
                    params={
                        "q": symbol,
                        "language": "en",
                        "sortBy": "publishedAt",
                        "pageSize": 10,
                    },
                )
                resp.raise_for_status()
                data = resp.json()
                articles = data.get("articles", [])

                if not articles:
                    continue

                # Score all headlines and descriptions
                texts = [
                    f"{a.get('title') or ''} {a.get('description') or ''}"
                    for a in articles
                ]
                scores = [_simple_sentiment(t) for t in texts]
                avg_score = sum(scores) / len(scores) if scores else 0.0

                alt = NormalizedAltData(
                    time=datetime.now(timezone.utc),
                    data_type=AltDataType.NEWS_SENTIMENT,
                    source="newsapi",
                    symbol=symbol,
                    score=round(avg_score, 4),
                    volume=float(len(articles)),
                    payload={
                        "articles": len(articles),
                        "top_headline": articles[0].get("title", ""),
                        "avg_score": round(avg_score, 4),
                        "scores": scores[:5],
                    },
                )
                results.append(alt)

            except Exception as e:
                logger.error(f"NewsAPI error for {symbol}: {e}")

    return results


# --- Social volume (mock) ---


async def fetch_social_volume(symbols: List[str]) -> List[NormalizedAltData]:
    """
    Mock social volume. Returns nothing outside mock mode, so that invented
    numbers never sit alongside real data.
    In production, replace with LunarCrush, Santiment, or the X API.
    """
    if not USE_MOCK:
        return []

    results = []
    for symbol in symbols:
        volume = random.randint(100, 50000)
        score = round(random.uniform(-0.3, 0.9), 4)
        alt = NormalizedAltData(
            time=datetime.now(timezone.utc),
            data_type=AltDataType.SOCIAL_VOLUME,
            source="social-mock",
            symbol=symbol,
            score=score,
            volume=float(volume),
            payload={
                "mentions": volume,
                "sentiment": score,
                "platform": "twitter+reddit",
                "change_24h": round(random.uniform(-0.3, 0.5), 4),
            },
        )
        results.append(alt)
    return results


# --- Crypto market metrics (CoinGecko free tier) ---


async def fetch_onchain_metrics(symbols: List[str]) -> List[NormalizedAltData]:
    """Fetch market cap, volume and supply figures from CoinGecko's free API."""
    results = []
    coin_ids = [COINGECKO_COINS[s] for s in symbols if s in COINGECKO_COINS]

    if not coin_ids:
        return results

    async with httpx.AsyncClient(timeout=30) as client:
        try:
            resp = await client.get(
                f"{COINGECKO_BASE}/coins/markets",
                params={
                    "vs_currency": "usd",
                    "ids": ",".join(coin_ids),
                    "order": "market_cap_desc",
                    "per_page": len(coin_ids),
                    "page": 1,
                    "sparkline": "false",
                    "price_change_percentage": "24h,7d",
                },
            )
            resp.raise_for_status()
            coins = resp.json()

            for coin in coins:
                symbol = next(
                    (s for s, cid in COINGECKO_COINS.items() if cid == coin["id"]), None
                )
                if not symbol:
                    continue

                alt = NormalizedAltData(
                    time=datetime.now(timezone.utc),
                    data_type=AltDataType.ONCHAIN,
                    source="coingecko",
                    symbol=symbol,
                    score=None,
                    volume=coin.get("total_volume"),
                    payload={
                        "market_cap": coin.get("market_cap"),
                        "total_volume": coin.get("total_volume"),
                        "price_change_24h": coin.get("price_change_percentage_24h"),
                        "price_change_7d": coin.get(
                            "price_change_percentage_7d_in_currency"
                        ),
                        "circulating_supply": coin.get("circulating_supply"),
                        "max_supply": coin.get("max_supply"),
                        "market_cap_rank": coin.get("market_cap_rank"),
                        "ath": coin.get("ath"),
                        "ath_change_percentage": coin.get("ath_change_percentage"),
                    },
                )
                results.append(alt)

        except httpx.HTTPStatusError as e:
            if e.response.status_code == 429:
                logger.warning("CoinGecko rate limit hit - skipping cycle")
            else:
                logger.error(f"CoinGecko error: {e}")
        except Exception as e:
            logger.error(f"CoinGecko fetch error: {e}")

    return results


# --- Pipeline runner ---


async def _process(items: List[NormalizedAltData]) -> None:
    for alt in items:
        ITEMS.labels(alt.data_type.value).inc()
        # Independent sinks: a Kafka outage must not stop the database write.
        results = await asyncio.gather(
            publish_alt_data(alt), write_alt_data(alt), return_exceptions=True
        )
        for sink, result in zip(("kafka", "database"), results):
            if isinstance(result, Exception):
                ERRORS.labels(sink).inc()
                logger.error(
                    "%s write failed [%s]: %s", sink, alt.data_type.value, result
                )


async def _run_pipeline(
    name: str,
    fetch: Callable[[], Awaitable[List[NormalizedAltData]]],
    interval_s: float,
    stop: asyncio.Event,
) -> None:
    while not stop.is_set():
        try:
            items = await fetch()
            await _process(items)
            logger.info("%s pipeline: processed %d items", name, len(items))
        except Exception as e:
            logger.error("%s pipeline error: %s", name, e)
        await sleep_or_stop(stop, interval_s)


async def main() -> None:
    configure_logging()
    stop = asyncio.Event()
    install_signal_handlers(stop)
    logger.info("DataSync Alt-Data Pipeline starting...")
    start_http_server(METRICS_PORT)

    try:
        await asyncio.gather(
            _run_pipeline(
                "News",
                lambda: fetch_news_sentiment(EQUITY_SYMBOLS),
                NEWS_INTERVAL_MINS * 60,
                stop,
            ),
            _run_pipeline(
                "Social",
                lambda: fetch_social_volume(EQUITY_SYMBOLS + CRYPTO_SYMBOLS),
                SOCIAL_INTERVAL_S,
                stop,
            ),
            _run_pipeline(
                "Market metrics",
                lambda: fetch_onchain_metrics(CRYPTO_SYMBOLS),
                COINGECKO_INTERVAL * 60,
                stop,
            ),
        )
    finally:
        await flush_and_stop()
        await close_pool()


if __name__ == "__main__":
    asyncio.run(main())
