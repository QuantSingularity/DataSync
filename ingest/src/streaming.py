"""Connection lifecycle shared by the WebSocket feed clients."""

import asyncio
import logging
from datetime import datetime, timezone
from typing import Callable, Optional

from common.runtime import sleep_or_stop

INITIAL_BACKOFF_S = 1.0
MAX_BACKOFF_S = 60.0
HANDSHAKE_TIMEOUT_S = 10.0


class AuthError(ConnectionError):
    """The provider rejected the credentials."""


class ReconnectingClient:
    """
    Keeps a feed connected until stopped.

    Subclasses implement _connect(), call _connected() once authenticated, and
    return when the server closes the stream. Every reconnect waits, with the
    delay doubling until a connection succeeds again. After a reconnect, on_gap
    is told when the previous connection was lost.
    """

    name = "feed"
    logger = logging.getLogger("datasync.ingest")

    def __init__(self, stop_event: asyncio.Event):
        self.stop_event = stop_event
        self._backoff = INITIAL_BACKOFF_S
        self.on_gap: Optional[Callable[[datetime], None]] = None
        self._live = False
        self._lost_at: Optional[datetime] = None

    def _connected(self) -> None:
        self._backoff = INITIAL_BACKOFF_S
        self._live = True
        if self._lost_at and self.on_gap:
            self.on_gap(self._lost_at)
        self._lost_at = None

    async def _connect(self) -> None:
        raise NotImplementedError

    async def _run_forever(self) -> None:
        while not self.stop_event.is_set():
            try:
                await self._connect()
                if not self.stop_event.is_set():
                    self.logger.warning("%s stream closed by server", self.name)
            except Exception as exc:
                self.logger.error("%s stream error: %s", self.name, exc)

            if self._live:
                self._live = False
                self._lost_at = datetime.now(timezone.utc)

            self.logger.info("Reconnecting to %s in %.0fs", self.name, self._backoff)
            if await sleep_or_stop(self.stop_event, self._backoff):
                return
            self._backoff = min(self._backoff * 2, MAX_BACKOFF_S)
