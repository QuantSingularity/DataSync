"""Feed handshakes, reconnects and message formats as the providers send them."""

import asyncio
import json
from contextlib import asynccontextmanager
from decimal import Decimal

import pytest
import websockets

from common.config import env_list, env_secret
from ingest.src import alpaca_client, polygon_client, streaming
from ingest.src.streaming import AuthError
from normalize.src.alpaca_adapter import alpaca_quote_to_tick
from normalize.src.models import AssetClass
from normalize.src.polygon_adapter import polygon_agg_to_bar, polygon_quote_to_tick


@asynccontextmanager
async def server(handler):
    async with websockets.serve(handler, "127.0.0.1", 0) as ws_server:
        port = ws_server.sockets[0].getsockname()[1]
        yield f"ws://127.0.0.1:{port}"


def replies_after_auth(greeting, reply):
    async def handler(ws):
        await ws.send(json.dumps([greeting]))
        await ws.recv()
        await ws.send(json.dumps([reply]))
        await ws.wait_closed()

    return handler


async def test_alpaca_rejected_credentials_raise(monkeypatch):
    """The "connected" greeting must not be mistaken for a successful login."""
    monkeypatch.setattr(alpaca_client, "ALPACA_KEY", "bad")
    monkeypatch.setattr(alpaca_client, "ALPACA_SECRET", "bad")
    handler = replies_after_auth(
        {"T": "success", "msg": "connected"},
        {"T": "error", "code": 402, "msg": "auth failed"},
    )
    client = alpaca_client.AlpacaStreamClient(
        ["AAPL"], AssetClass.EQUITY, None, None, asyncio.Event()
    )
    async with server(handler) as url:
        client.stream_url = url
        with pytest.raises(AuthError, match="402"):
            await client._connect()


async def test_polygon_rejected_credentials_raise(monkeypatch):
    handler = replies_after_auth(
        {"ev": "status", "status": "connected"},
        {"ev": "status", "status": "auth_failed", "message": "bad key"},
    )
    monkeypatch.setattr(polygon_client, "POLYGON_KEY", "bad")
    client = polygon_client.PolygonStreamClient(["AAPL"], None, None, asyncio.Event())
    async with server(handler) as url:
        monkeypatch.setattr(polygon_client, "POLYGON_STREAM_URL", url)
        with pytest.raises(AuthError, match="bad key"):
            await client._connect()


async def test_reconnect_backs_off_even_after_a_clean_close(monkeypatch):
    delays = []
    stop = asyncio.Event()

    async def fake_sleep(event, seconds):
        delays.append(seconds)
        if len(delays) == 8:
            event.set()
        return event.is_set()

    class ClosingClient(streaming.ReconnectingClient):
        async def _connect(self):
            return None

    monkeypatch.setattr(streaming, "sleep_or_stop", fake_sleep)
    await asyncio.wait_for(ClosingClient(stop)._run_forever(), 2)
    assert delays == [1, 2, 4, 8, 16, 32, 60, 60]


async def test_one_bad_message_does_not_drop_its_frame():
    ticks = []

    async def on_tick(tick):
        ticks.append(tick)

    client = alpaca_client.AlpacaStreamClient(
        ["AAPL"], AssetClass.EQUITY, on_tick, None, asyncio.Event()
    )
    await client._dispatch(
        json.dumps([{"T": "t"}, {"T": "t", "S": "AAPL", "p": 1, "s": 1}])
    )
    assert len(ticks) == 1


def test_polygon_quote_with_a_single_condition_code():
    tick = polygon_quote_to_tick(
        {
            "ev": "Q",
            "sym": "MSFT",
            "bx": 4,
            "bp": 114.125,
            "bs": 100,
            "ax": 7,
            "ap": 114.128,
            "as": 160,
            "c": 0,
            "t": 1536036818784,
            "z": 3,
        }
    )
    assert tick.conditions == ["0"]
    assert tick.price == Decimal("114.1265")
    assert tick.tape == "3"


def test_polygon_vwap_is_not_the_accumulated_volume():
    bar = polygon_agg_to_bar(
        {
            "ev": "AM",
            "sym": "GTE",
            "v": 4110,
            "av": 9470157,
            "vw": 0.4488,
            "o": 0.4488,
            "c": 0.4486,
            "h": 0.4489,
            "l": 0.4486,
            "s": 1610144640000,
        }
    )
    assert bar.vwap == Decimal("0.4488")


def test_empty_side_of_a_quote_is_not_a_zero_price():
    tick = alpaca_quote_to_tick(
        {"T": "q", "S": "AAPL", "bp": 0, "bs": 0, "ap": 185.44, "as": 100},
        AssetClass.EQUITY,
    )
    assert tick.bid is None and tick.bid_size is None
    assert tick.price == Decimal("185.44")


def test_placeholder_secrets_count_as_unset(monkeypatch):
    monkeypatch.setenv("KEY", "your_newsapi_key")
    assert env_secret("KEY") == ""
    monkeypatch.setenv("KEY", " abc123 ")
    assert env_secret("KEY") == "abc123"


def test_symbol_lists_are_cleaned(monkeypatch):
    monkeypatch.setenv("SYMS", " aapl, MSFT,,aapl ")
    assert env_list("SYMS", "") == ["AAPL", "MSFT"]


async def test_a_reconnect_reports_the_gap(monkeypatch):
    gaps, connections = [], []
    stop = asyncio.Event()

    async def no_wait(event, seconds):
        return event.is_set()

    class Client(streaming.ReconnectingClient):
        async def _connect(self):
            connections.append(1)
            self._connected()
            if len(connections) == 2:
                stop.set()

    monkeypatch.setattr(streaming, "sleep_or_stop", no_wait)
    client = Client(stop)
    client.on_gap = gaps.append
    await asyncio.wait_for(client._run_forever(), 2)

    assert len(gaps) == 1
