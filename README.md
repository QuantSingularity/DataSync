# DataSync

**Unified market data layer for equities and crypto.**

DataSync streams real-time and historical market data, publishes normalized
events to Kafka, stores ticks and OHLCV bars in TimescaleDB, and serves them
through a REST API with Redis caching. It runs out of the box with mock data, so
no API keys are needed to try it.

| Capability       | Details                                                      |
| ---------------- | ------------------------------------------------------------ |
| Market data      | Trades, quotes and bars from Alpaca, Polygon or a mock feed  |
| Alternative data | News sentiment, social volume and crypto market figures      |
| Streaming        | Kafka topics for events, Redis Streams per symbol            |
| Storage          | TimescaleDB hypertables, with coarser bars rolled up on read |
| Access           | REST API with optional API key authentication                |
| Operations       | Prometheus metrics, Docker Compose, CI/CD on GitHub Actions  |

## Contents

- [Architecture](#architecture)
- [Quick Start](#quick-start)
- [Configuration](#configuration)
- [Security](#security)
- [API Reference](#api-reference)
- [Streaming](#streaming)
- [Data Sources](#data-sources)
- [Storage](#storage)
- [Monitoring](#monitoring)
- [Development](#development)
- [CI/CD](#cicd)
- [Integrating With Other Services](#integrating-with-other-services)
- [License](#license)

---

## Architecture

```mermaid
flowchart LR
    market(["Market feeds<br/>Alpaca, Polygon, Mock"])
    altsrc(["Alternative data<br/>NewsAPI, CoinGecko,<br/>social mock"])
    ingest["Ingest service<br/>normalize and queue"]
    alt["Alt-data pipeline<br/>fetch and score"]
    redis[("Redis<br/>cache, streams")]
    tsdb[("TimescaleDB<br/>history")]
    kafka[["Kafka<br/>event topics"]]
    api["REST API<br/>port 8000"]
    clients(["API clients"])
    consumers(["Stream consumers"])

    market --> ingest
    altsrc --> alt
    ingest --> redis & tsdb & kafka
    alt --> tsdb & kafka
    redis <--> api
    tsdb <--> api
    api <--> clients
    kafka --> consumers

    classDef edge fill:#1f6feb,stroke:#58a6ff,color:#fff
    class market,altsrc,clients,consumers edge
```

### Components

| Component         | Role                                                      | Code                |
| ----------------- | --------------------------------------------------------- | ------------------- |
| Ingest service    | Connects to market feeds, normalizes and stores events    | `ingest/`           |
| Alt-data pipeline | Fetches news, social and market figures on a schedule     | `alt_data/`         |
| REST API          | Serves prices, bars, ticks, alternative data              | `api/`              |
| TimescaleDB       | Keeps ticks, bars, alternative data and subscriptions     | `store/`, `infra/`  |
| Redis             | Caches API responses and holds recent ticks per symbol    | `store/`            |
| Kafka             | Delivers normalized events to downstream services         | `kafka_producer/`   |
| Prometheus        | Collects metrics from the API and both ingestion services | `infra/prometheus/` |

The ingest service also reads active subscriptions from TimescaleDB to decide
which symbols to stream.

### Reliability

| Situation                   | Behaviour                                                            |
| --------------------------- | -------------------------------------------------------------------- |
| One destination is slow     | Each has its own queue, so the feeds and other destinations carry on |
| A queue fills up            | The oldest entries are dropped and counted                           |
| A batch has an invalid row  | Only that row is dropped, the rest are written                       |
| A database statement stalls | It times out after 30 seconds and is retried                         |
| A feed disconnects          | It reconnects with backoff and reloads missed minute bars over REST  |
| Kafka cannot deliver        | The failure is logged and counted, not resent                        |
| The service shuts down      | Each queue gets a few seconds to drain                               |

Queues are held in memory: anything still queued is lost if the process is
killed. Ticks sent while a feed is disconnected are not recovered.

---

## Quick Start

Requires Docker with Compose.

```bash
git clone https://github.com/QuantSingularity/DataSync.git
cd DataSync
make up    # creates .env with mock feeds and a new API_KEY
```

Data requests need that key:

```bash
export API_KEY=$(sed -n 's/^API_KEY=//p' .env)
```

| Service            | Address                    |
| ------------------ | -------------------------- |
| API docs (Swagger) | http://localhost:8000/docs |
| Prometheus         | http://localhost:9090      |
| TimescaleDB        | localhost:5432             |
| Kafka              | localhost:9092             |
| Redis              | localhost:6379             |

In mock mode, `MOCK_HISTORY_DAYS` of daily bars are generated at startup, then
live ticks and minute bars follow.

| Command       | What it does                          |
| ------------- | ------------------------------------- |
| `make up`     | Builds and starts the full stack      |
| `make ps`     | Shows container status                |
| `make logs`   | Follows the logs of all services      |
| `make smoke`  | Checks a running stack end to end     |
| `make down`   | Stops the containers                  |
| `make down-v` | Stops the containers and deletes data |

---

## Configuration

Settings live in `.env`. The values below are those in `.env.example`.

### Feeds and symbols

| Variable                    | Default                             | Purpose                               |
| --------------------------- | ----------------------------------- | ------------------------------------- |
| `USE_MOCK_FEEDS`            | `true`                              | Generate data instead of calling APIs |
| `MOCK_FEED_INTERVAL_MS`     | `500`                               | Delay between mock ticks              |
| `MOCK_HISTORY_DAYS`         | `90`                                | Days of mock daily history            |
| `EQUITY_FEED_PROVIDER`      | `auto`                              | `alpaca`, `polygon` or `auto`         |
| `DEFAULT_EQUITY_SYMBOLS`    | `AAPL,MSFT,GOOGL,AMZN,TSLA,SPY,QQQ` | Equities always streamed              |
| `DEFAULT_CRYPTO_SYMBOLS`    | `BTC/USD,ETH/USD,SOL/USD`           | Crypto pairs always streamed          |
| `SUBSCRIPTION_POLL_SECONDS` | `15`                                | How often subscriptions are checked   |
| `HISTORICAL_LOOKBACK_DAYS`  | `365`                               | Daily history loaded in live mode     |

### Provider credentials

| Variable                           | Default | Purpose                                     |
| ---------------------------------- | ------- | ------------------------------------------- |
| `ALPACA_API_KEY`                   | empty   | Alpaca key (free at alpaca.markets)         |
| `ALPACA_SECRET_KEY`                | empty   | Alpaca secret                               |
| `ALPACA_FEED`                      | `iex`   | `iex` (free) or `sip` (paid)                |
| `POLYGON_API_KEY`                  | empty   | Polygon key (WebSocket needs a paid plan)   |
| `NEWS_API_KEY`                     | empty   | NewsAPI key (the free plan has a daily cap) |
| `NEWS_FETCH_INTERVAL_MINUTES`      | `120`   | How often news is fetched                   |
| `COINGECKO_FETCH_INTERVAL_MINUTES` | `5`     | How often crypto market figures are fetched |

### Infrastructure and application

| Variable                  | Default           | Purpose                                 |
| ------------------------- | ----------------- | --------------------------------------- |
| `POSTGRES_USER`           | `datasync`        | Database user                           |
| `POSTGRES_PASSWORD`       | `datasync_secret` | Database password                       |
| `POSTGRES_DB`             | `datasync`        | Database name                           |
| `REDIS_PASSWORD`          | `datasync_redis`  | Redis password                          |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:29092`     | Kafka brokers                           |
| `CACHE_TTL_SECONDS`       | `60`              | Cache for prices and bars without `to`  |
| `BARS_CACHE_TTL_SECONDS`  | `300`             | Cache for bar requests with `to`        |
| `BIND_ADDRESS`            | `127.0.0.1`       | Address the ports are published on      |
| `API_KEY`                 | generated         | Required in `X-API-Key`                 |
| `ALLOW_UNAUTHENTICATED`   | `false`           | `true` runs without a key when unset    |
| `CORS_ALLOW_ORIGINS`      | empty             | Browser origins allowed to call the API |
| `LOG_LEVEL`               | `INFO`            | Logging level                           |

Passwords are placed inside connection URLs, so avoid the characters
`@ : / ? #`.

---

## Security

Every published port listens on `127.0.0.1` by default. Before exposing the
stack:

| Step | Action                                         | Notes                                             |
| ---- | ---------------------------------------------- | ------------------------------------------------- |
| 1    | Keep `API_KEY` set                             | Send it in the `X-API-Key` header                 |
| 2    | Change `POSTGRES_PASSWORD`, `REDIS_PASSWORD`   | PostgreSQL reads its password only on first start |
| 3    | Set `BIND_ADDRESS` and put TLS in front of API | The stack does not terminate TLS                  |
| 4    | Keep Kafka and Prometheus private              | Neither has authentication in this setup          |

`/health`, `/metrics`, `/docs`, `/redoc` and `/openapi.json` stay open without a
key. With no `API_KEY` and `ALLOW_UNAUTHENTICATED` off, data routes answer 503.

---

## API Reference

| Method   | Endpoint              | Description                       |
| -------- | --------------------- | --------------------------------- |
| `GET`    | `/bars/{symbol}`      | Historical OHLCV bars             |
| `GET`    | `/ticks/{symbol}`     | Raw ticks                         |
| `GET`    | `/price/{symbol}`     | Latest price, from Redis first    |
| `GET`    | `/alt-data/{symbol}`  | Alternative data                  |
| `GET`    | `/symbols`            | All symbols that have stored data |
| `POST`   | `/subscriptions`      | Register interest in a symbol     |
| `GET`    | `/subscriptions`      | List subscriptions                |
| `DELETE` | `/subscriptions/{id}` | Deactivate a subscription         |
| `GET`    | `/health`             | Database and cache status         |
| `GET`    | `/metrics`            | Prometheus metrics                |

Crypto symbols contain a slash. Both `/price/BTC/USD` and `/price/BTC%2FUSD`
work.

```bash
curl -H "X-API-Key: $API_KEY" "http://localhost:8000/price/AAPL"
curl -H "X-API-Key: $API_KEY" "http://localhost:8000/bars/AAPL?timeframe=1d"
curl -H "X-API-Key: $API_KEY" "http://localhost:8000/bars/BTC%2FUSD?timeframe=1h"
```

### Historical bars

```
GET /bars/{symbol}?timeframe=1d&from=2024-01-01T00:00:00Z&to=2024-01-31T00:00:00Z&limit=500
```

| Parameter   | Default     | Accepted values                     |
| ----------- | ----------- | ----------------------------------- |
| `timeframe` | `1d`        | `1m` `5m` `15m` `1h` `4h` `1d` `1w` |
| `from`      | 30 days ago | ISO8601 datetime (UTC if no offset) |
| `to`        | now         | ISO8601 datetime (UTC if no offset) |
| `limit`     | `500`       | 1 to 5000                           |

In a URL, write a `+00:00` offset as `%2B00:00`, or use `Z`.

The response holds the most recent `limit` bars in the range, oldest first.

| Topic             | Behaviour                                                             |
| ----------------- | --------------------------------------------------------------------- |
| Rolling up        | Missing `5m` to `1d` bars are built from minute bars, `1w` from daily |
| Current period    | Always rolled up, so `1d` includes today                              |
| Day boundaries    | Rolled up days and weeks follow UTC and include extended hours        |
| Today in live     | Minute bars are loaded back to yesterday at startup                   |
| Today in mock     | Minute bars begin at startup                                          |
| Mock and real     | Once a symbol has real bars, its mock bars are no longer returned     |
| Caching with `to` | Up to `BARS_CACHE_TTL_SECONDS` old                                    |
| Caching otherwise | Up to `CACHE_TTL_SECONDS` old                                         |

### Ticks and latest price

| Endpoint          | Parameters            | Notes                                              |
| ----------------- | --------------------- | -------------------------------------------------- |
| `/ticks/{symbol}` | `from`, `to`, `limit` | Last hour by default, `limit` 1000, at most 10,000 |
| `/price/{symbol}` | none                  | Falls back to the latest stored tick if not cached |

### Alternative data

```
GET /alt-data/{symbol}?data_type=news_sentiment&limit=20
```

| `data_type`      | Source                                  |
| ---------------- | --------------------------------------- |
| `news_sentiment` | NewsAPI, scored by keywords             |
| `social_volume`  | Mock (replace with a real provider)     |
| `onchain`        | CoinGecko market cap, volume and supply |

### Subscriptions

```bash
curl -X POST http://localhost:8000/subscriptions \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"service_name": "algo-trader", "symbol": "NVDA", "asset_class": "equity"}'
```

| Field          | Description                               |
| -------------- | ----------------------------------------- |
| `service_name` | Name of the service asking for the symbol |
| `symbol`       | For example `NVDA` or `BTC/USD`           |
| `asset_class`  | `equity` or `crypto`                      |

The ingest service streams the default symbols plus every active subscription.
When that set changes, it restarts the feeds and backfills history for new
symbols. The alternative data pipeline uses only the default symbols.

---

## Streaming

### Kafka topics

| Topic                   | Content                               | Partitions |
| ----------------------- | ------------------------------------- | ---------- |
| `market.ticks.equities` | Equity trades, quotes and bars        | 4          |
| `market.ticks.crypto`   | Crypto trades, quotes and bars        | 4          |
| `market.ticks.options`  | Reserved, no options feed yet         | 2          |
| `datasync.alt-data`     | News, social and market figure events | 2          |

The message key is the symbol (alternative data without one is keyed by its
type). Bars share the tick topics, so filter on `event_type`.

### Replicated Kafka

The default stack has one broker and one copy of each topic. To survive the loss
of a broker, run three with three copies:

```bash
docker compose -f docker-compose.yml -f docker-compose.ha.yml up -d --build
```

Writes then need two brokers, so one can be down. All three run on one machine
and share one ZooKeeper, so this does not protect against losing the machine.
Topics that already exist keep their single copy: on an existing stack, run
`docker compose down -v` first, which deletes all stored data.

| `event_type` | Main fields                                           |
| ------------ | ----------------------------------------------------- |
| `tick`       | `price`, `size`, `bid`, `ask`                         |
| `bar`        | `timeframe`, `open`, `high`, `low`, `close`, `volume` |
| `alt_data`   | `data_type`, `source`, `score`, `volume`, `payload`   |

Example tick:

```json
{
  "event_type": "tick",
  "time": "2024-01-15T14:30:00.123456+00:00",
  "symbol": "AAPL",
  "asset_class": "equity",
  "source": "alpaca",
  "price": "185.42",
  "size": "100",
  "bid": "185.40",
  "ask": "185.44",
  "bid_size": "200",
  "ask_size": "150",
  "conditions": ["@", "I"],
  "exchange": "C",
  "tape": "C",
  "extra": {}
}
```

### Redis keys

| Key pattern                                       | Lifetime                 | Content            |
| ------------------------------------------------- | ------------------------ | ------------------ |
| `datasync:price:{SYMBOL}`                         | `CACHE_TTL_SECONDS`      | Latest tick price  |
| `datasync:bars:{SYMBOL}:{tf}:{from}:{to}:{limit}` | Same as for bar requests | Bar series         |
| `datasync:subscriptions:{active or all}`          | 60s, cleared on changes  | Subscription lists |
| `datasync:stream:{SYMBOL}`                        | Last 1000 entries        | Redis Stream       |

---

## Data Sources

| Source      | Data                                     | Credentials                           |
| ----------- | ---------------------------------------- | ------------------------------------- |
| Alpaca      | Equity and crypto trades, quotes, bars   | `ALPACA_API_KEY`, `ALPACA_SECRET_KEY` |
| Polygon.io  | Equity trades, quotes, minute aggregates | `POLYGON_API_KEY`                     |
| Mock feed   | Random walk prices and daily history     | None                                  |
| NewsAPI     | News sentiment for equity symbols        | `NEWS_API_KEY`                        |
| CoinGecko   | Crypto market cap, volume and supply     | None (rate limited)                   |
| Social mock | Mention volume and sentiment             | None                                  |

| Rule                | Detail                                                               |
| ------------------- | -------------------------------------------------------------------- |
| One equity provider | Only one streams at a time, so trades are not stored twice           |
| `auto` provider     | Picks Alpaca unless only a Polygon key is set                        |
| History             | In live mode it comes from Alpaca, so it needs Alpaca keys           |
| Invented data       | Mock news and social figures appear only while `USE_MOCK_FEEDS=true` |

All feeds are converted to the same Pydantic models in
`normalize/src/models.py`:

| Model               | Produced by                            |
| ------------------- | -------------------------------------- |
| `NormalizedTick`    | Alpaca and Polygon adapters, mock feed |
| `NormalizedBar`     | Alpaca and Polygon adapters, mock feed |
| `NormalizedAltData` | Alt-data pipeline                      |

---

## Storage

The schema is in `infra/timescaledb/init.sql`.

| Object          | Type                 | Content                                    |
| --------------- | -------------------- | ------------------------------------------ |
| `ticks`         | Hypertable           | Trades and quotes                          |
| `bars`          | Hypertable           | OHLCV bars                                 |
| `alt_data`      | Hypertable           | Alternative data with a JSON payload       |
| `subscriptions` | Table                | Symbols requested by downstream services   |
| `ticks_1m`      | Continuous aggregate | One minute bars from ticks, for direct SQL |

### Upgrading an existing installation

`init.sql` runs only on an empty database volume. It is safe to run again, so
apply it by hand to pick up schema changes:

```bash
docker compose exec -T timescaledb psql -U datasync -d datasync < infra/timescaledb/init.sql
```

Compose keeps ZooKeeper data in a volume. If the Kafka broker reports a cluster
id mismatch after upgrading, remove the `kafka_data` volume.

---

## Monitoring

| Service  | Metrics address |
| -------- | --------------- |
| API      | `:8000/metrics` |
| Ingest   | `:9100/metrics` |
| Alt-data | `:9101/metrics` |

| Metric                                   | Meaning                                  |
| ---------------------------------------- | ---------------------------------------- |
| `datasync_ticks_total`                   | Ticks received, by source                |
| `datasync_bars_total`                    | Bars received, by source                 |
| `datasync_alt_items_total`               | Alternative data items, by type          |
| `datasync_sink_errors_total`             | Failed writes in the ingest service      |
| `datasync_alt_errors_total`              | Failed writes in the alt-data pipeline   |
| `datasync_dropped_total`                 | Events a destination gave up on          |
| `datasync_kafka_delivery_failures_total` | Messages queued for Kafka, not delivered |

---

## Development

### Project structure

| Path                  | Contents                                         |
| --------------------- | ------------------------------------------------ |
| `common/`             | Configuration and service lifecycle helpers      |
| `normalize/src/`      | Canonical models and feed adapters               |
| `ingest/src/`         | Feed clients, supervisor, backfill and mock feed |
| `alt_data/src/`       | News, social and CoinGecko pipeline              |
| `kafka_producer/src/` | Async Kafka publisher                            |
| `store/src/`          | TimescaleDB access, write queues, Redis cache    |
| `api/src/`            | FastAPI app, API key check, subscriptions        |
| `infra/`              | Database schema and Prometheus configuration     |
| `scripts/`            | End to end smoke test                            |
| `tests/`              | Unit and integration tests                       |
| `.github/`            | CI/CD workflow and Dependabot                    |

### Tests and lint

```bash
pip install -r requirements-dev.txt
pytest
make lint
```

| Test type   | Needs                                     | Run with                        |
| ----------- | ----------------------------------------- | ------------------------------- |
| Unit        | Nothing                                   | `pytest`                        |
| Integration | TimescaleDB (with `init.sql`) and Redis   | `pytest` with the two variables |
| End to end  | The running Compose stack with mock feeds | `make smoke`                    |

Integration tests are skipped unless both variables are set. Use a disposable
database:

```bash
export TEST_DATABASE_URL=postgresql://datasync:datasync_secret@localhost:5432/datasync
export TEST_REDIS_URL=redis://:datasync_redis@localhost:6379/15
pytest
```

---

## CI/CD

`.github/workflows/cicd.yml` runs on pull requests, on pushes to `main`,
`develop` and version tags, and weekly.

| Job         | What it does                                                     |
| ----------- | ---------------------------------------------------------------- |
| `lint`      | Black, autoflake, pyflakes, Prettier                             |
| `config`    | Workflow, shell and Dockerfile linting, Compose and Prometheus   |
| `security`  | Dependency audit, static analysis (Bandit), committed secrets    |
| `codeql`    | CodeQL analysis (public repositories only)                       |
| `test`      | Unit and integration tests on PostgreSQL 15 and 16, 80% coverage |
| `images`    | Builds the three images and fails on fixable critical CVEs       |
| `smoke`     | Starts the full stack, including Kafka, and runs the smoke test  |
| `ci-passed` | Succeeds only if nothing above failed                            |

Require the `CI passed` check in the branch protection rules for `main`.

---

## Integrating With Other Services

DataSync feeds Nexon (0.1) and other downstream services. Register the symbols
you need over HTTP, then consume events from Kafka:

```python
import asyncio
import json

import httpx
from aiokafka import AIOKafkaConsumer


async def register(symbols: list, service: str, api_key: str = ""):
    headers = {"X-API-Key": api_key} if api_key else {}
    async with httpx.AsyncClient(headers=headers) as client:
        for symbol in symbols:
            response = await client.post(
                "http://datasync-api:8000/subscriptions",
                json={
                    "service_name": service,
                    "symbol": symbol,
                    "asset_class": "equity",
                },
            )
            response.raise_for_status()


async def consume():
    consumer = AIOKafkaConsumer(
        "market.ticks.equities",
        bootstrap_servers="kafka:29092",
        group_id="my-algo",
    )
    await consumer.start()
    try:
        async for message in consumer:
            event = json.loads(message.value)
            if event["event_type"] == "tick":
                print(f"{event['symbol']} @ {event['price']}")
    finally:
        await consumer.stop()


async def main():
    await register(["NVDA"], "my-algo")
    await consume()


asyncio.run(main())
```

---

## License

Released under the [MIT License](LICENSE).
