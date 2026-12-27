"""Helpers: job creation, invariant checks and a TCP proxy that breaks connections."""

import asyncio
import contextlib
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable
from typing import Any
from urllib.parse import urlsplit

from jobforge.broker import Broker, Enqueued

PLACE = {
    "ready": "ready",
    "scheduled": "scheduled",
    "retrying": "retrying",
    "running": "leased",
    "dead": "dead",
    "completed": "done",
}


async def add(broker: Broker, **overrides: Any) -> Enqueued:
    values: dict[str, Any] = {
        "job_id": uuid.uuid4().hex,
        "nonce": uuid.uuid4().hex,
        "name": "test",
        "payload": "{}",
        "priority": 5,
        "max_retries": 3,
        "crash_limit": 3,
        "timeout_ms": 60_000,
    }
    return await broker.enqueue(**(values | overrides))


async def eventually(
    check: Callable[[], Awaitable[bool]], within: float = 90.0, every: float = 0.05
) -> None:
    """Wait for a condition. The limit only stops a hanging test; it measures nothing."""
    deadline = time.monotonic() + within
    while not await check():
        assert time.monotonic() < deadline, "condition not reached in time"
        await asyncio.sleep(every)


async def assert_each_job_in_one_place(broker: Broker, job_ids: Iterable[str]) -> None:
    """The hash says where a job is; it must be there and nowhere else."""
    members = {
        zset: set(await broker.redis.zrange(f"{broker.root}/{zset}", 0, -1))
        for zset in PLACE.values()
    }
    for job_id in job_ids:
        state = (await broker.job(job_id)).get("state")
        found = [zset for zset, ids in members.items() if job_id in ids]
        assert state is not None and found == [PLACE[state]], f"{job_id}: {state=} {found=}"


class FaultProxy:
    """Sits between a client and Redis and misbehaves on demand."""

    def __init__(self, target_url: str) -> None:
        parts = urlsplit(target_url)
        self._target = (parts.hostname or "127.0.0.1", parts.port or 6379)
        self._path = parts.path
        self._writers: set[asyncio.StreamWriter] = set()
        self.swallow_replies = 0
        """How many upcoming script calls are executed by Redis but never answered."""
        self.down = False
        self.swallowed = 0

    @property
    def url(self) -> str:
        return f"redis://127.0.0.1:{self._port}{self._path}"

    async def cut(self) -> None:
        """Drop every connection and refuse new ones until ``down`` is reset."""
        self.down = True
        for writer in list(self._writers):
            writer.close()

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if self.down:
            writer.close()
            return
        upstream_reader, upstream_writer = await asyncio.open_connection(*self._target)
        if self.down:  # the outage began while this connection was being set up
            writer.close()
            upstream_writer.close()
            return
        self._writers |= {writer, upstream_writer}
        drop = False

        async def forward() -> None:
            nonlocal drop
            while data := await reader.read(65536):
                if self.swallow_replies and b"EVALSHA" in data:
                    self.swallow_replies -= 1
                    drop = True
                upstream_writer.write(data)
                await upstream_writer.drain()

        async def back() -> None:
            while data := await upstream_reader.read(65536):
                if drop:
                    self.swallowed += 1
                    return  # Redis has executed the command; the client never hears of it
                writer.write(data)
                await writer.drain()

        tasks = [asyncio.create_task(forward()), asyncio.create_task(back())]
        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            for end in (writer, upstream_writer):
                self._writers.discard(end)
                end.close()

    @contextlib.asynccontextmanager
    async def running(self) -> AsyncIterator["FaultProxy"]:
        server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        self._port = server.sockets[0].getsockname()[1]
        try:
            yield self
        finally:
            await self.cut()
            server.close()
