"""Things only a real Redis server does: run out of memory, and restart with its data."""

import asyncio
import os
import subprocess

import pytest
from redis.exceptions import RedisError, ResponseError

from jobforge import Forge, JobContext
from jobforge.broker import Broker, Verdict
from tests.conftest import REAL_URL
from tests.support import add, assert_each_job_in_one_place, eventually
from tests.test_worker import Item, working

RESTART = os.environ.get("JOBFORGE_TEST_REDIS_RESTART")


@pytest.mark.skipif(not REAL_URL, reason="the emulator has no memory limit")
async def test_full_redis_refuses_new_jobs_but_loses_none(broker: Broker) -> None:
    """A script must not stop halfway when memory runs out. Redis refuses a script's first
    write if it needs memory, and lets a script that has already written run to its end."""
    ids = [(await add(broker)).job_id for _ in range(3)]
    await broker.redis.config_set("maxmemory", 1)
    try:
        with pytest.raises(ResponseError, match="maxmemory"):
            await add(broker, job_id="refused", unique_key="u")
        done, failed, back = await broker.claim("w", 60_000, 3)
        assert await broker.complete(done) is Verdict.OK
        assert await broker.fail(failed, "x") is Verdict.OK
        assert await broker.handback(back) is Verdict.OK
        await assert_each_job_in_one_place(broker, ids)
    finally:
        await broker.redis.config_set("maxmemory", 0)
    assert (await broker.stats()).unaccounted == 0
    assert (await add(broker, job_id="refused", unique_key="u")).created


@pytest.mark.skipif(
    not RESTART, reason="needs JOBFORGE_TEST_REDIS_RESTART, a command that restarts real Redis"
)
async def test_jobs_survive_a_redis_restart(forge: Forge) -> None:
    @forge.task("t")
    async def handler(ctx: JobContext, item: Item) -> None:
        await asyncio.sleep(0.1)

    ids = [(await handler.enqueue(Item(n=n))).job_id for n in range(100)]
    async with working(forge, lease=2, concurrency=4):
        await asyncio.sleep(0.5)
        assert RESTART is not None
        await asyncio.to_thread(subprocess.run, RESTART, shell=True, check=True)

        async def finished() -> bool:
            try:
                return (await forge.broker.stats()).completed == 100
            except RedisError:
                return False

        await eventually(finished, within=120)
    stats = await forge.broker.stats()
    assert (stats.accepted, stats.unaccounted) == (100, 0)
    await assert_each_job_in_one_place(forge.broker, ids)
