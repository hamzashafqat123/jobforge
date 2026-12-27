"""Where the tests get their Redis from.

JOBFORGE_TEST_REDIS_URL set    -> that server (CI: a real redis:7)
JOBFORGE_TEST_REDIS_URL unset  -> an emulator (fakeredis) in a separate process

JOBFORGE_TEST_STALLS=1 freezes the test process for up to 0.8 s again and again, as an
overloaded CI machine would. The suite has to pass like that too.
"""

import asyncio
import contextlib
import os
import random
import subprocess
import sys
import time
import uuid
from collections.abc import AsyncIterator, Iterator

import pytest
import redis as sync_redis

from jobforge import Forge
from jobforge.broker import Broker, connect
from jobforge.demo.launcher import free_port, wait_for_port

REAL_URL = os.environ.get("JOBFORGE_TEST_REDIS_URL")


def pytest_report_header() -> str:
    if not REAL_URL:
        return "redis: EMULATOR (fakeredis). Set JOBFORGE_TEST_REDIS_URL to test a real server."
    version = sync_redis.Redis.from_url(REAL_URL).info("server")["redis_version"]
    return f"redis: real server, version {version}, at {REAL_URL}"


@pytest.fixture(autouse=True)
async def stalls() -> AsyncIterator[None]:
    async def freeze_now_and_then() -> None:
        while True:
            await asyncio.sleep(random.uniform(0.05, 0.5))
            time.sleep(random.uniform(0.1, 0.8))  # noqa: ASYNC251 - blocks everything

    if not os.environ.get("JOBFORGE_TEST_STALLS"):
        yield
        return
    task = asyncio.create_task(freeze_now_and_then())
    yield
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


@pytest.fixture(scope="session")
def redis_url() -> Iterator[str]:
    if REAL_URL:
        yield REAL_URL
        return
    port = free_port()
    process = subprocess.Popen([sys.executable, "-m", "jobforge", "dev-redis", "--port", str(port)])
    try:
        wait_for_port(port)
        yield f"redis://127.0.0.1:{port}/0"
    finally:
        process.terminate()
        process.wait()


@pytest.fixture
def queue(redis_url: str) -> Iterator[str]:
    """A queue of its own for each test. Only that queue's keys are removed afterwards."""
    name = f"test-{uuid.uuid4().hex[:12]}"
    yield name
    with sync_redis.Redis.from_url(redis_url) as client:
        for key in client.scan_iter(match=f"jobforge:{{{name}}}*", count=1000):
            client.delete(key)


@pytest.fixture
async def broker(redis_url: str, queue: str) -> AsyncIterator[Broker]:
    client = connect(redis_url)
    yield Broker(client, queue)
    await client.aclose()


@pytest.fixture
async def forge(redis_url: str, queue: str) -> AsyncIterator[Forge]:
    forge = Forge(redis_url, queue=queue)
    yield forge
    await forge.close()
