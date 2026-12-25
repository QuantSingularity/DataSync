"""
DataSync - Alpaca WebSocket Client
Connects to Alpaca's live data streams for equities and crypto.
Does nothing when API keys are not set.
"""

import asyncio
import json
import logging
import os
from typing import Callable, List

import websockets

from common.config import env_secret
from ingest.src.streaming import HANDSHAKE_TIMEOUT_S, AuthError, ReconnectingClient
from normalize.src.alpaca_adapter import (
    alpaca_bar_to_bar,
    alpaca_quote_to_tick,
    alpaca_trade_to_tick,
)
from normalize.src.models import AssetClass, Timeframe

ALPACA_KEY = env_secret("ALPACA_API_KEY")
ALPACA_SECRET = env_secret("ALPACA_SECRET_KEY")
ALPACA_FEED = os.getenv("ALPACA_FEED", "iex")
EQUITY_STREAM_URL = os.getenv(
    "ALPACA_STREAM_URL", "wss://stream.data.alpaca.markets/v2"
)
CRYPTO_STREAM_URL = os.getenv(
    "ALPACA_CRYPTO_STREAM_URL", "wss://stream.data.alpaca.markets/v1beta3/crypto/us"
)


class AlpacaStreamClient(ReconnectingClient):
    """
    Alpaca market data WebSocket client.
    Subscribes to trades, quotes, and bars for a list of symbols.
    Messages are normalized and forwarded to the on_tick/on_bar callbacks.
    """

    name = "Alpaca"
    logger = logging.getLogger("datasync.ingest.alpaca")

    def __init__(
        self,
        symbols: List[str],
        asset_class: AssetClass,
        on_tick: Callable,
        on_bar: Callable,
        stop_event: asyncio.Event,
    ):
        super().__init__(stop_event)
        self.symbols = symbols
        self.asset_class = asset_class
        self.on_tick = on_tick
        self.on_bar = on_bar
        self.stream_url = (
            CRYPTO_STREAM_URL
            if asset_class == AssetClass.CRYPTO
            else f"{EQUITY_STREAM_URL}/{ALPACA_FEED}"
        )

    async def run(self) -> None:
        if not ALPACA_KEY or not ALPACA_SECRET:
            self.logger.warning("Alpaca API keys not set - skipping live feed")
            return
        if self.symbols:
            await self._run_forever()

    async def _connect(self) -> None:
        self.logger.info("Connecting to Alpaca stream: %s", self.stream_url)
        async with websockets.connect(self.stream_url, ping_interval=20) as ws:
            await ws.send(
                json.dumps(
                    {"action": "auth", "key": ALPACA_KEY, "secret": ALPACA_SECRET}
                )
            )
            await asyncio.wait_for(self._await_auth(ws), HANDSHAKE_TIMEOUT_S)
            self.logger.info("Alpaca authenticated")
            self._connected()

            await ws.send(
                json.dumps(
                    {
                        "action": "subscribe",
                        "trades": self.symbols,
                        "quotes": self.symbols,
                        "bars": self.symbols,
                    }
                )
            )

            async for raw in ws:
                if self.stop_event.is_set():
                    break
                await self._dispatch(raw)

    @staticmethod
    async def _await_auth(ws) -> None:
        """
        Wait for the explicit "authenticated" reply.

        Alpaca greets every connection with a "success / connected" message, so
        a success message alone says nothing about the credentials.
        """
        while True:
            for msg in _as_list(json.loads(await ws.recv())):
                if msg.get("T") == "error":
                    raise AuthError(
                        f"Alpaca auth failed: {msg.get('code')} {msg.get('msg')}"
                    )
                if msg.get("T") == "success" and msg.get("msg") == "authenticated":
                    return

    async def _dispatch(self, raw: str) -> None:
        try:
            messages = _as_list(json.loads(raw))
        except ValueError as exc:
            self.logger.warning("Ignoring malformed Alpaca frame: %s", exc)
            return
        # One bad message must not discard the rest of its frame.
        for msg in messages:
            try:
                await self._handle(msg)
            except Exception as exc:
                self.logger.warning("Error handling Alpaca message: %s", exc)

    async def _handle(self, msg: dict) -> None:
        kind = msg.get("T", "")
        if kind == "t":
            await self.on_tick(alpaca_trade_to_tick(msg, self.asset_class))
        elif kind == "q":
            await self.on_tick(alpaca_quote_to_tick(msg, self.asset_class))
        elif kind == "b":
            bar = alpaca_bar_to_bar(msg, self.asset_class, Timeframe.ONE_MIN)
            await self.on_bar(bar)
        elif kind == "error":
            self.logger.error(
                "Alpaca error %s: %s", msg.get("code"), msg.get("msg", "unknown")
            )


def _as_list(payload) -> list:
    return payload if isinstance(payload, list) else [payload]
