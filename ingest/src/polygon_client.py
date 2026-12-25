"""
DataSync - Polygon.io WebSocket Client
Connects to Polygon's stocks WebSocket feed for equities.
"""

import asyncio
import json
import logging
import os
from typing import Callable, List

import websockets

from common.config import env_secret
from ingest.src.streaming import HANDSHAKE_TIMEOUT_S, AuthError, ReconnectingClient
from normalize.src.models import Timeframe
from normalize.src.polygon_adapter import (
    polygon_agg_to_bar,
    polygon_quote_to_tick,
    polygon_trade_to_tick,
)

POLYGON_KEY = env_secret("POLYGON_API_KEY")
POLYGON_STREAM_URL = os.getenv("POLYGON_STREAM_URL", "wss://socket.polygon.io/stocks")


class PolygonStreamClient(ReconnectingClient):
    """
    Polygon.io WebSocket client for equities.
    Subscribes to trades (T), quotes (Q), and per-minute aggregates (AM).
    """

    name = "Polygon"
    logger = logging.getLogger("datasync.ingest.polygon")

    def __init__(
        self,
        symbols: List[str],
        on_tick: Callable,
        on_bar: Callable,
        stop_event: asyncio.Event,
    ):
        super().__init__(stop_event)
        self.symbols = symbols
        self.on_tick = on_tick
        self.on_bar = on_bar

    async def run(self) -> None:
        if not POLYGON_KEY:
            self.logger.warning("Polygon API key not set - skipping live feed")
            return
        if self.symbols:
            await self._run_forever()

    async def _connect(self) -> None:
        self.logger.info("Connecting to Polygon stream: %s", POLYGON_STREAM_URL)
        async with websockets.connect(POLYGON_STREAM_URL, ping_interval=20) as ws:
            await ws.send(json.dumps({"action": "auth", "params": POLYGON_KEY}))
            await asyncio.wait_for(self._await_auth(ws), HANDSHAKE_TIMEOUT_S)
            self._connected()

            subscriptions = ",".join(
                f"{channel}.{symbol}"
                for symbol in self.symbols
                for channel in ("T", "Q", "AM")
            )
            await ws.send(json.dumps({"action": "subscribe", "params": subscriptions}))
            self.logger.info("Polygon subscribed to %d symbols", len(self.symbols))

            async for raw in ws:
                if self.stop_event.is_set():
                    break
                await self._dispatch(raw)

    @staticmethod
    async def _await_auth(ws) -> None:
        while True:
            for msg in _as_list(json.loads(await ws.recv())):
                status = msg.get("status")
                if status == "auth_success":
                    return
                if status == "auth_failed":
                    raise AuthError(f"Polygon auth failed: {msg.get('message')}")

    async def _dispatch(self, raw: str) -> None:
        try:
            messages = _as_list(json.loads(raw))
        except ValueError as exc:
            self.logger.warning("Ignoring malformed Polygon frame: %s", exc)
            return
        for msg in messages:
            try:
                await self._handle(msg)
            except Exception as exc:
                self.logger.warning("Error handling Polygon message: %s", exc)

    async def _handle(self, msg: dict) -> None:
        event = msg.get("ev", "")
        if event == "T":
            await self.on_tick(polygon_trade_to_tick(msg))
        elif event == "Q":
            await self.on_tick(polygon_quote_to_tick(msg))
        elif event == "AM":
            await self.on_bar(polygon_agg_to_bar(msg, Timeframe.ONE_MIN))
        elif event == "status" and msg.get("status") == "error":
            self.logger.error("Polygon error: %s", msg.get("message"))


def _as_list(payload) -> list:
    return payload if isinstance(payload, list) else [payload]
