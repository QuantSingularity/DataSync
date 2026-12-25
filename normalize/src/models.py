"""
DataSync Normalize
==================
Canonical Pydantic models for all market data events.
All sources (Alpaca, Polygon, mock) emit the same schema.
"""

from __future__ import annotations

import re
from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum
from typing import Any, Dict, List, Optional

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)


# Asset classes
class AssetClass(str, Enum):
    EQUITY = "equity"
    CRYPTO = "crypto"
    OPTION = "option"


# Data sources
class DataSource(str, Enum):
    ALPACA = "alpaca"
    POLYGON = "polygon"
    MOCK = "mock"


# Timeframes for OHLCV bars
class Timeframe(str, Enum):
    ONE_MIN = "1m"
    FIVE_MIN = "5m"
    FIFTEEN_MIN = "15m"
    ONE_HOUR = "1h"
    FOUR_HOUR = "4h"
    ONE_DAY = "1d"
    ONE_WEEK = "1w"


# --- Canonical Tick ---


class NormalizedTick(BaseModel):
    """
    Canonical tick event emitted to Kafka and stored in TimescaleDB.
    All feed adapters (Alpaca, Polygon, mock) produce this exact schema.
    """

    event_type: str = "tick"
    time: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    symbol: str
    asset_class: AssetClass
    source: DataSource

    # Price fields
    price: Decimal
    size: Optional[Decimal] = None

    # Quote fields (optional - not all feeds provide both sides)
    bid: Optional[Decimal] = None
    ask: Optional[Decimal] = None
    bid_size: Optional[Decimal] = None
    ask_size: Optional[Decimal] = None

    # Metadata
    conditions: List[str] = []
    exchange: Optional[str] = None
    tape: Optional[str] = None
    extra: Dict[str, Any] = {}

    @field_validator("symbol")
    @classmethod
    def normalize_symbol(cls, v: str) -> str:
        return v.upper().strip()

    @field_validator("conditions", mode="before")
    @classmethod
    def coerce_conditions(cls, v):
        # Some feeds (e.g. Polygon) send condition codes as integers, but the
        # canonical schema is a list of strings. Coerce every element to str.
        if v is None:
            return []
        # Polygon quotes send a single code rather than a list.
        if isinstance(v, (str, int)):
            v = [v]
        return [str(x) for x in v]

    @field_validator("time", mode="before")
    @classmethod
    def ensure_tz(cls, v) -> datetime:
        if isinstance(v, str):
            v = datetime.fromisoformat(v.replace("Z", "+00:00"))
        if isinstance(v, datetime) and v.tzinfo is None:
            v = v.replace(tzinfo=timezone.utc)
        return v

    def kafka_key(self) -> bytes:
        return self.symbol.encode()

    def to_kafka_value(self) -> Dict[str, Any]:
        return self.model_dump(mode="json")


# --- Canonical OHLCV Bar ---


class NormalizedBar(BaseModel):
    """Canonical OHLCV (candlestick) bar."""

    event_type: str = "bar"
    time: datetime
    symbol: str
    asset_class: AssetClass
    timeframe: Timeframe
    source: DataSource

    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Optional[Decimal] = None
    trade_count: Optional[int] = None
    vwap: Optional[Decimal] = None

    @field_validator("symbol")
    @classmethod
    def normalize_symbol(cls, v: str) -> str:
        return v.upper().strip()

    @field_validator("time", mode="before")
    @classmethod
    def ensure_tz(cls, v) -> datetime:
        if isinstance(v, str):
            v = datetime.fromisoformat(v.replace("Z", "+00:00"))
        if isinstance(v, datetime) and v.tzinfo is None:
            v = v.replace(tzinfo=timezone.utc)
        return v


# --- Alt Data ---


class AltDataType(str, Enum):
    NEWS_SENTIMENT = "news_sentiment"
    SOCIAL_VOLUME = "social_volume"
    ONCHAIN = "onchain"


class NormalizedAltData(BaseModel):
    """
    Canonical alternative data event.
    Covers: news sentiment, social volume, on-chain metrics.
    """

    event_type: str = "alt_data"
    time: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    data_type: AltDataType
    source: str
    symbol: Optional[str] = None

    # Sentiment score: -1.0 (very negative) to +1.0 (very positive)
    score: Optional[float] = None
    # Volume count (mentions, transactions, etc.)
    volume: Optional[float] = None

    # Full raw payload
    payload: Dict[str, Any] = {}

    @field_validator("time", mode="before")
    @classmethod
    def ensure_tz(cls, v) -> datetime:
        if isinstance(v, str):
            v = datetime.fromisoformat(v.replace("Z", "+00:00"))
        if isinstance(v, datetime) and v.tzinfo is None:
            v = v.replace(tzinfo=timezone.utc)
        return v


# --- Subscription ---


# Symbols are forwarded to upstream feeds, where one malformed entry can make a
# provider reject the whole subscribe request. Validate them at the edge.
SYMBOL_PATTERNS = {
    AssetClass.EQUITY: re.compile(r"[A-Z][A-Z0-9.\-]{0,9}"),
    AssetClass.CRYPTO: re.compile(r"[A-Z0-9]{2,10}/[A-Z0-9]{3,5}"),
}


class SubscriptionRequest(BaseModel):
    service_name: str = Field(min_length=1, max_length=64)
    symbol: str
    asset_class: AssetClass

    model_config = {"use_enum_values": True}

    @field_validator("symbol")
    @classmethod
    def normalize_symbol(cls, v: str) -> str:
        return v.upper().strip()

    @model_validator(mode="after")
    def check_symbol(self) -> "SubscriptionRequest":
        pattern = SYMBOL_PATTERNS.get(self.asset_class)
        if pattern is None:
            raise ValueError("option feeds are not supported yet")
        if not pattern.fullmatch(self.symbol):
            raise ValueError(
                f"'{self.symbol}' is not a valid {self.asset_class} symbol"
            )
        return self


class SubscriptionResponse(BaseModel):
    id: int
    service_name: str
    symbol: str
    asset_class: str
    is_active: bool
    subscribed_at: datetime

    model_config = ConfigDict(from_attributes=True)
