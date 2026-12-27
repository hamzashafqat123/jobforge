"""Redis does what it was told, but the worker or client never hears about it."""

import asyncio
from collections.abc import AsyncIterator

import pytest

from jobforge import Forge, JobContext
from jobforge.broker import Broker, Verdict
from tests.support import FaultProxy, add, assert_each_job_in_one_place, eventually
from tests.test_worker import Item, reached, working


@pytest.fixture
async def proxy(redis_url: str) -> AsyncIterator[FaultProxy]:
    async with FaultProxy(redis_url).running() as proxy:
        yield proxy


@pytest.fixture
async def shaky(proxy: FaultProxy, queue: str) -> AsyncIterator[Forge]:
    """A forge that reaches Redis through the proxy; ``broker`` is the direct line."""
    forge = Forge(proxy.url, queue=queue)
    # Load every script, or the reply that gets lost might only be "script unknown, send it".
    for script in forge.broker._scripts.values():
        await forge.broker.redis.script_load(script.script)
    yield forge
    await forge.close()


async def test_enqueue_whose_reply_was_lost_adds_one_job(
    shaky: Forge, proxy: FaultProxy, broker: Broker
) -> None:
    proxy.swallow_replies = 1
    result = await add(shaky.broker, unique_key="u")
    assert proxy.swallowed == 1
    assert result.created  # not "duplicate": the job in the way is this very one
    assert (await broker.stats()).accepted == 1


async def test_completion_whose_reply_was_lost_counts_once(
    shaky: Forge, proxy: FaultProxy, broker: Broker
) -> None:
    await add(broker)
    (lease,) = await shaky.broker.claim("w", 60_000, 1)
    proxy.swallow_replies = 1
    assert await shaky.broker.complete(lease) is Verdict.ALREADY
    assert (await broker.stats()).completed == 1


async def test_claim_whose_reply_was_lost_is_recovered(
    shaky: Forge, proxy: FaultProxy, broker: Broker
) -> None:
    # max_retries=0 and crash_limit=1: any blame at all would bury the job unrun.
    await add(broker, max_retries=0, crash_limit=1)
    proxy.swallow_replies = 1
    assert await shaky.broker.claim("w", 50, 1) == []  # the retry finds an empty queue
    assert (await broker.stats()).running == 1

    async def back() -> bool:
        return (await broker.reap()) == (1, 0)

    await eventually(back)
    assert (await broker.stats()).ready == 1


async def test_job_that_finishes_during_an_outage_is_reported_afterwards(
    shaky: Forge, proxy: FaultProxy, broker: Broker
) -> None:
    runs = []

    @shaky.task("t")
    async def handler(ctx: JobContext, item: Item) -> None:
        runs.append(ctx.fence)
        await proxy.cut()

    await handler.enqueue(Item())
    async with working(shaky, lease=600):
        await asyncio.sleep(2)
        assert (await broker.stats()).running == 1
        proxy.down = False
        await eventually(reached(Forge(broker.redis, queue=broker.queue), completed=1))
    assert len(runs) == 1


async def test_outage_longer_than_the_lease_loses_nothing(
    shaky: Forge, proxy: FaultProxy, broker: Broker
) -> None:
    """Every lease has run out when Redis comes back. A job may run again (ReapGate makes that
    rare, and has its own test), but the records must show each one completed once."""
    may_finish = asyncio.Event()

    @shaky.task("t", crash_limit=1000)
    async def handler(ctx: JobContext, item: Item) -> None:
        await may_finish.wait()

    ids = [(await handler.enqueue(Item(n=n))).job_id for n in range(10)]
    direct = Forge(broker.redis, queue=broker.queue)
    async with working(shaky, lease=1.5):
        await eventually(reached(direct, running=10))
        await proxy.cut()

        async def all_leases_ran_out() -> bool:
            seconds, _ = await broker.redis.time()
            return await broker.redis.zcount(f"{broker.root}/leased", seconds * 1000, "+inf") == 0

        await eventually(all_leases_ran_out)
        proxy.down = False
        may_finish.set()
        await eventually(reached(direct, completed=10))
    assert (await broker.stats()).unaccounted == 0
    await assert_each_job_in_one_place(broker, ids)
