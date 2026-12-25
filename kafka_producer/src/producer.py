"""
DataSync - Kafka Producer
Publishes NormalizedTick, NormalizedBar and NormalizedAltData events.
Topics:
  market.ticks.equities
  market.ticks.crypto
  market.ticks.options
  datasync.alt-data
"""

import asyncio
import json
import logging
import os
import time
from typing import Any, Optional

from aiokafka import AIOKafkaProducer
from prometheus_client import Counter

from common.runtime import ThrottledLogger
from normalize.src.models import (
    AssetClass,
    NormalizedAltData,
    NormalizedBar,
    NormalizedTick,
)

logger = logging.getLogger("datasync.kafka-producer")
_log = ThrottledLogger(logger)

DELIVERY_FAILURES = Counter(
    "datasync_kafka_delivery_failures_total",
    "Messages accepted by the client but not delivered",
)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
TOPIC_EQUITIES = os.getenv("KAFKA_TOPIC_EQUITIES", "market.ticks.equities")
TOPIC_CRYPTO = os.getenv("KAFKA_TOPIC_CRYPTO", "market.ticks.crypto")
TOPIC_OPTIONS = os.getenv("KAFKA_TOPIC_OPTIONS", "market.ticks.options")
TOPIC_ALTDATA = os.getenv("KAFKA_TOPIC_ALTDATA", "datasync.alt-data")

# After a failed connection, fail fast for this long instead of making every
# event wait for another bootstrap attempt.
RECONNECT_COOLDOWN_S = 5.0

ASSET_TOPIC_MAP = {
    AssetClass.EQUITY: TOPIC_EQUITIES,
    AssetClass.CRYPTO: TOPIC_CRYPTO,
    AssetClass.OPTION: TOPIC_OPTIONS,
}

_producer: Optional[AIOKafkaProducer] = None
_lock = asyncio.Lock()
_retry_after = 0.0


class KafkaUnavailable(ConnectionError):
    """Raised while the producer is waiting before its next connection attempt."""


def _serialize_key(key: Any) -> bytes:
    return key if isinstance(key, bytes) else str(key).encode("utf-8")


def _serialize_value(value: Any) -> bytes:
    return json.dumps(value, default=str).encode("utf-8")


async def get_producer() -> AIOKafkaProducer:
    """The shared, started producer. A failed start is discarded and retried."""
    global _producer, _retry_after
    if _producer is not None:
        return _producer

    async with _lock:
        if _producer is not None:
            return _producer
        if time.monotonic() < _retry_after:
            raise KafkaUnavailable("Kafka is unavailable, waiting before retrying")

        producer = AIOKafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_serializer=_serialize_value,
            key_serializer=_serialize_key,
            compression_type="gzip",
            acks="all",
            max_batch_size=16384,
            linger_ms=5,
            request_timeout_ms=10_000,
        )
        try:
            await producer.start()
        except BaseException:
            _retry_after = time.monotonic() + RECONNECT_COOLDOWN_S
            await producer.stop()
            raise

        _producer = producer
        logger.info("Kafka producer started - bootstrap: %s", KAFKA_BOOTSTRAP)
        return _producer


def _report_delivery(future: asyncio.Future) -> None:
    if not future.cancelled() and future.exception() is not None:
        DELIVERY_FAILURES.inc()
        _log.error("delivery", "Kafka delivery failed: %s", future.exception())


async def _publish(topic: str, key: bytes, value: dict) -> None:
    producer = await get_producer()
    # send() only enqueues; the returned future carries the delivery result.
    delivery = await producer.send(topic, key=key, value=value)
    if asyncio.isfuture(delivery):
        delivery.add_done_callback(_report_delivery)


async def publish_tick(tick: NormalizedTick) -> None:
    """Publish a normalized tick to the topic for its asset class."""
    topic = ASSET_TOPIC_MAP.get(tick.asset_class, TOPIC_EQUITIES)
    await _publish(topic, tick.kafka_key(), tick.to_kafka_value())


async def publish_bar(bar: NormalizedBar) -> None:
    """Publish a normalized bar to the topic for its asset class."""
    topic = ASSET_TOPIC_MAP.get(bar.asset_class, TOPIC_EQUITIES)
    await _publish(topic, bar.symbol.encode(), bar.model_dump(mode="json"))


async def publish_alt_data(alt: NormalizedAltData) -> None:
    """Publish alternative data to the alt-data topic."""
    key = alt.symbol or alt.data_type.value
    await _publish(TOPIC_ALTDATA, key.encode(), alt.model_dump(mode="json"))


async def flush_and_stop() -> None:
    global _producer, _lock, _retry_after
    producer, _producer = _producer, None
    _lock = asyncio.Lock()
    _retry_after = 0.0
    if producer is None:
        return
    try:
        await asyncio.wait_for(producer.flush(), timeout=5)
    except Exception as exc:
        logger.error("Could not flush Kafka producer: %s", exc)
    await producer.stop()
    logger.info("Kafka producer stopped")
