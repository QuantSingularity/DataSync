"""
Buffered writes.

Items are queued and written by a background task, either when a batch fills or
after a short interval, so that producers never wait for the destination.
"""

import asyncio
import logging
from collections import deque
from typing import Awaitable, Callable, Generic, List, Optional, TypeVar

from common.runtime import ThrottledLogger

logger = logging.getLogger("datasync.store.batch")

T = TypeVar("T")


def _is_bad_data(exc: Exception) -> bool:
    """True when retrying the same rows can never succeed."""
    sqlstate = getattr(exc, "sqlstate", None) or ""
    # 22 is a data exception and 23 an integrity violation. asyncpg raises a
    # ValueError subclass when it cannot encode an argument.
    return isinstance(exc, ValueError) or sqlstate[:2] in {"22", "23"}


class BatchWriter(Generic[T]):
    """
    Collects items and hands them to `write` in batches.

    Failed batches are kept and retried. The buffer is bounded, so a long outage
    drops the oldest items instead of exhausting memory. Items still buffered
    are lost if the process is killed without a chance to call close().
    """

    def __init__(
        self,
        write: Callable[[List[T]], Awaitable[object]],
        max_batch: int = 500,
        interval_s: float = 0.5,
        max_pending: int = 50_000,
        on_drop: Optional[Callable[[int], None]] = None,
        name: str = "batch",
    ):
        self._write = write
        self._name = name
        self._max_batch = max_batch
        self._interval_s = interval_s
        self._max_pending = max_pending
        self._on_drop = on_drop
        self._pending: deque = deque()
        self._wake = asyncio.Event()
        self._flush_lock = asyncio.Lock()
        self._task: Optional[asyncio.Task] = None
        self._closing = False
        self._log = ThrottledLogger(logger)

    @property
    def pending(self) -> int:
        return len(self._pending)

    def start(self) -> None:
        self._closing = False
        self._task = asyncio.create_task(self._run())

    def add(self, item: T) -> None:
        self._pending.append(item)
        self._trim()
        if len(self._pending) >= self._max_batch:
            self._wake.set()

    async def close(self, timeout: float = 10.0) -> None:
        """
        Stop the background task and write what is still queued, retrying until
        `timeout` so that shutdown can never hang on a stalled destination.
        """
        self._closing = True
        self._wake.set()
        try:
            await asyncio.wait_for(self._drain(), timeout)
        except asyncio.TimeoutError:
            pass
        self._task = None
        if self._pending:
            logger.error(
                "Shutting down with %d unwritten %s items",
                len(self._pending),
                self._name,
            )

    async def _drain(self) -> None:
        if self._task:
            await self._task
        while not await self.flush():
            await asyncio.sleep(min(self._interval_s, 0.5))

    async def flush(self) -> bool:
        """Write all buffered items. Returns False if the sink is unavailable."""
        async with self._flush_lock:
            while self._pending:
                size = min(self._max_batch, len(self._pending))
                batch = [self._pending.popleft() for _ in range(size)]
                try:
                    await self._write(batch)
                except asyncio.CancelledError:
                    self._requeue(batch)
                    raise
                except Exception as exc:
                    if _is_bad_data(exc):
                        if await self._write_individually(batch):
                            continue
                        return False
                    self._requeue(batch)
                    self._log.error(
                        "write", "%s write failed, will retry: %s", self._name, exc
                    )
                    return False
        return True

    async def _write_individually(self, batch: List[T]) -> bool:
        """
        Save the good rows of a batch that contains an unwritable one. Only
        unwritable rows are dropped; any other failure queues the rest again.
        """
        for index, item in enumerate(batch):
            try:
                await self._write([item])
            except asyncio.CancelledError:
                self._requeue(batch[index:])
                raise
            except Exception as exc:
                if not _is_bad_data(exc):
                    self._requeue(batch[index:])
                    self._log.error(
                        "write", "%s write failed, will retry: %s", self._name, exc
                    )
                    return False
                self._log.error(
                    "row", "Dropping unwritable %s item: %s", self._name, exc
                )
                self._dropped(1)
        return True

    def _requeue(self, items: List[T]) -> None:
        self._pending.extendleft(reversed(items))
        self._trim()

    def _trim(self) -> None:
        overflow = len(self._pending) - self._max_pending
        if overflow > 0:
            for _ in range(overflow):
                self._pending.popleft()
            self._log.error(
                "overflow", "%s buffer full, dropping oldest items", self._name
            )
            self._dropped(overflow)

    def _dropped(self, count: int) -> None:
        if self._on_drop:
            self._on_drop(count)

    async def _run(self) -> None:
        while not self._closing:
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=self._interval_s)
            except asyncio.TimeoutError:
                pass
            self._wake.clear()
            if not await self.flush() and not self._closing:
                await asyncio.sleep(self._interval_s)
