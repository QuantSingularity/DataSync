"""Lifecycle and logging helpers for long running services."""

import asyncio
import logging
import os
import signal
import time
from typing import Dict, Tuple

LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s - %(message)s"


def configure_logging() -> None:
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format=LOG_FORMAT)
    # httpx logs full request URLs at INFO, which can include query secrets.
    logging.getLogger("httpx").setLevel(logging.WARNING)


async def sleep_or_stop(stop: asyncio.Event, seconds: float) -> bool:
    """Sleep for up to `seconds`. Returns True as soon as `stop` is set."""
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except asyncio.TimeoutError:
        return False
    return True


def install_signal_handlers(stop: asyncio.Event) -> None:
    """Turn SIGINT and SIGTERM (docker stop) into a graceful shutdown."""
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError):
            # Not available on Windows event loops or outside the main thread.
            pass


class ThrottledLogger:
    """
    Log a recurring failure at most once per interval.

    A dependency outage can otherwise produce thousands of identical lines a
    minute on a busy feed.
    """

    def __init__(self, logger: logging.Logger, interval_s: float = 10.0):
        self._logger = logger
        self._interval_s = interval_s
        self._state: Dict[str, Tuple[float, int]] = {}

    def error(self, key: str, message: str, *args: object) -> None:
        now = time.monotonic()
        last, suppressed = self._state.get(key, (float("-inf"), 0))
        if now - last < self._interval_s:
            self._state[key] = (last, suppressed + 1)
            return
        if suppressed:
            message = f"{message} ({suppressed} similar errors suppressed)"
        self._logger.error(message, *args)
        self._state[key] = (now, 0)
