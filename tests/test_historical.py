"""REST backfill: pagination, empty results and per-symbol failures."""

import httpx
import pytest

from ingest.src import historical


def bar(price):
    return {"t": "2026-01-05T05:00:00Z", "o": price, "h": price, "l": price, "c": price}


@pytest.fixture
def backfill(monkeypatch):
    """Route the Alpaca client to a handler and collect what would be stored."""
    stored = []

    def use(handler):
        client = httpx.AsyncClient

        async def write(bars):
            stored.extend(bars)
            return len(bars)

        monkeypatch.setattr(historical, "ALPACA_KEY", "key")
        monkeypatch.setattr(historical, "ALPACA_SECRET", "secret")
        monkeypatch.setattr(historical, "write_bars_batch", write)
        monkeypatch.setattr(
            historical.httpx,
            "AsyncClient",
            lambda **kw: client(transport=httpx.MockTransport(handler), **kw),
        )
        return stored

    return use


async def test_all_pages_are_fetched(backfill):
    def handler(request):
        if "page_token" in request.url.params:
            return httpx.Response(200, json={"bars": {"AAPL": [bar(2)]}})
        return httpx.Response(
            200, json={"bars": {"AAPL": [bar(1)]}, "next_page_token": "next"}
        )

    stored = backfill(handler)

    assert await historical.fetch_equity_bars(["AAPL"]) == (2, [])
    assert [b.open for b in stored] == [1, 2]


async def test_one_failing_symbol_does_not_stop_the_rest(backfill):
    def handler(request):
        symbol = request.url.params["symbols"]
        if symbol == "DOWN":
            raise httpx.ConnectError("unreachable", request=request)
        if symbol == "EMPTY":
            return httpx.Response(200, json={"bars": None})
        if symbol == "DENIED":
            return httpx.Response(403, json={})
        return httpx.Response(200, json={"bars": {symbol: [bar(3)]}})

    stored = backfill(handler)

    total = await historical.fetch_equity_bars(["DOWN", "EMPTY", "DENIED", "MSFT"])

    assert total == (1, ["DOWN", "DENIED"])
    assert [b.symbol for b in stored] == ["MSFT"]


async def test_nothing_is_requested_without_keys(monkeypatch):
    monkeypatch.setattr(historical, "ALPACA_KEY", "")
    assert await historical.fetch_crypto_bars(["BTC/USD"]) == (0, [])
