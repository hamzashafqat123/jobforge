"""One worker inside the test process, running real handlers."""

import asyncio
import contextlib
import threading
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from pydantic import BaseModel

from jobforge import Backoff, Forge, JobContext, LeaseLost, PermanentFailure, Worker
from jobforge.broker import Lease
from jobforge.worker import ReapGate
from tests.support import add, eventually

FAST = Backoff(base=0.02, cap=0.05)


class Item(BaseModel):
    n: int = 0


@contextlib.asynccontextmanager
async def working(forge: Forge, **options: Any) -> AsyncIterator[Worker]:
    worker = Worker(forge, **({"poll": 0.02, "lease": 60.0} | options))
    running = asyncio.create_task(worker.run())
    try:
        yield worker
    finally:
        worker.stop()
        await asyncio.wait_for(running, 90)


def reached(forge: Forge, **expected: int) -> Any:
    async def check() -> bool:
        stats = await forge.broker.stats()
        return all(getattr(stats, name) == value for name, value in expected.items())

    return check


async def test_runs_jobs_within_the_concurrency_limit(forge: Forge) -> None:
    running = peak = 0
    seen = []
    three_at_once = asyncio.Barrier(3)  # opens only if three handlers really overlap

    @forge.task("t")
    async def handler(ctx: JobContext, item: Item) -> None:
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        await three_at_once.wait()
        seen.append(item.n)
        running -= 1

    for n in range(21):
        await handler.enqueue(Item(n=n))
    async with working(forge, concurrency=3):
        await eventually(reached(forge, completed=21))
    assert sorted(seen) == list(range(21))
    assert peak == 3


async def test_failing_job_is_retried_then_succeeds(forge: Forge) -> None:
    attempts = []

    @forge.task("t", backoff=FAST)
    async def handler(ctx: JobContext, item: Item) -> None:
        attempts.append(ctx.failures)
        if ctx.failures < 2:
            raise RuntimeError("not yet")

    await handler.enqueue(Item())
    async with working(forge):
        await eventually(reached(forge, completed=1))
    assert attempts == [0, 1, 2]


async def test_permanent_failure_and_unknown_task_and_bad_payload(forge: Forge) -> None:
    @forge.task("t", backoff=FAST)
    async def handler(ctx: JobContext, item: Item) -> None:
        raise PermanentFailure("no such customer")

    await handler.enqueue(Item())
    await add(forge.broker, name="t", payload='{"n":"abc"}')
    await add(forge.broker, name="unknown", max_retries=0)
    async with working(forge):
        await eventually(reached(forge, dead=3))
    errors = sorted(job.error for job in await forge.broker.dead())
    assert errors[0].startswith("PermanentFailure: no such customer")
    assert errors[1].startswith("no handler registered")
    assert errors[2].startswith("payload rejected")


async def test_validation_error_inside_a_handler_is_an_ordinary_failure(forge: Forge) -> None:
    @forge.task("t", backoff=FAST)
    async def handler(ctx: JobContext, item: Item) -> None:
        if ctx.failures == 0:
            Item.model_validate({"n": "a bad reply from some API"})

    await handler.enqueue(Item())
    async with working(forge):
        await eventually(reached(forge, completed=1))


async def test_timeout_cancels_the_handler_and_counts_as_a_failure(forge: Forge) -> None:
    cancelled = asyncio.Event()

    @forge.task("t", timeout=0.1, max_retries=0)
    async def handler(ctx: JobContext, item: Item) -> None:
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            cancelled.set()
            return  # swallowing the cancellation must not look like success

    await handler.enqueue(Item())
    async with working(forge):
        await eventually(reached(forge, dead=1))
    assert cancelled.is_set()
    assert "timed out" in (await forge.broker.dead())[0].error


def test_reaping_waits_after_an_outage() -> None:
    gate = ReapGate(silence=10, hold=15, now=100)
    assert gate.contact(101)
    assert gate.contact(111)  # a gap of 10 is still normal
    assert not gate.contact(131)  # 20 without contact: leases ran out, their owners may live
    assert not gate.contact(140)
    assert gate.contact(146)


async def test_long_job_keeps_its_lease_by_renewing(forge: Forge) -> None:
    lease = 0.9
    leased = f"{forge.broker.root}/leased"

    @forge.task("t", crash_limit=1000)
    async def handler(ctx: JobContext, item: Item) -> None:
        # Return only once this very run has been renewed far past its first lease. If the
        # machine stalls and the lease is lost, the job starts over and gets another chance.
        first = await forge.broker.redis.zscore(leased, ctx.job_id)
        assert first is not None
        while (await forge.broker.redis.zscore(leased, ctx.job_id) or 0) < first + 1500:  # noqa: ASYNC110
            await asyncio.sleep(0.05)

    job = await handler.enqueue(Item())
    async with working(forge, lease=lease):
        await eventually(reached(forge, completed=1))
    fields = await forge.broker.job(job.job_id)
    assert fields["settled"] == fields["fence"]


async def test_worker_that_froze_is_fenced_off(forge: Forge) -> None:
    """The handler blocks the whole event loop past the lease, as a long GC pause would."""
    thieves: list[Lease] = []

    async def steal() -> None:
        other = Forge(redis_url, queue=forge.broker.queue)
        while not thieves:
            await other.broker.reap()
            thieves.extend(await other.broker.claim("thief", 3_600_000, 1))
            await asyncio.sleep(0.02)
        await other.close()

    @forge.task("t", crash_limit=1000)
    async def handler(ctx: JobContext, item: Item) -> None:
        if not thieves:
            thief = threading.Thread(target=lambda: asyncio.run(steal()))
            thief.start()
            thief.join()  # freezes this event loop until the job has a new owner

    kwargs = forge.broker.redis.connection_pool.connection_kwargs
    redis_url = f"redis://{kwargs['host']}:{kwargs['port']}/{kwargs.get('db', 0)}"
    job = await handler.enqueue(Item())
    async with working(forge, lease=0.3):

        async def refused() -> bool:
            return (await forge.broker.stats()).fenced_off > 0

        await eventually(refused)
        fields = await forge.broker.job(job.job_id)
        assert (fields["state"], fields["worker"]) == ("running", "thief")
        await forge.broker.complete(thieves[0])
    assert (await forge.broker.stats()).completed == 1


async def test_losing_the_lease_cancels_the_handler(forge: Forge) -> None:
    stopped = asyncio.Event()

    @forge.task("t", crash_limit=1000)
    async def handler(ctx: JobContext, item: Item) -> None:
        if ctx.crashes:
            return
        try:
            while True:  # keep the lease run out until somebody reaps it
                await forge.broker.redis.zadd(
                    f"{forge.broker.root}/leased", {ctx.job_id: 0}, xx=True
                )
                await asyncio.sleep(0.02)
        finally:
            stopped.set()

    await handler.enqueue(Item())
    async with working(forge, lease=0.6):
        await asyncio.wait_for(stopped.wait(), 90)
        await eventually(reached(forge, completed=1))


async def test_shutdown_lets_running_jobs_finish(forge: Forge) -> None:
    started = asyncio.Event()

    @forge.task("t")
    async def handler(ctx: JobContext, item: Item) -> None:
        started.set()
        await asyncio.sleep(0.3)

    await handler.enqueue(Item())
    async with working(forge, grace=60):
        await started.wait()
    assert (await forge.broker.stats()).completed == 1


async def test_shutdown_hands_back_what_does_not_finish(forge: Forge) -> None:
    started = asyncio.Event()

    @forge.task("t")
    async def handler(ctx: JobContext, item: Item) -> None:
        started.set()
        await asyncio.Event().wait()  # never finishes, so only a hand-back can end this

    job = await handler.enqueue(Item())
    async with working(forge, grace=0.1):
        await started.wait()
    fields = await forge.broker.job(job.job_id)
    assert (fields["state"], fields["failures"], fields["crashes"]) == ("ready", "0", "0")


async def test_handler_that_ignores_shutdown_keeps_its_lease(forge: Forge) -> None:
    started, release = asyncio.Event(), asyncio.Event()

    @forge.task("t")
    async def handler(ctx: JobContext, item: Item) -> None:
        started.set()
        while not release.is_set():
            with contextlib.suppress(asyncio.CancelledError):
                await release.wait()

    job = await handler.enqueue(Item())
    async with working(forge, grace=0.05, cancel_grace=0.1):
        await started.wait()
    # Not handed back: another worker must not start while this copy is still running.
    assert (await forge.broker.job(job.job_id))["state"] == "running"
    release.set()


async def test_scheduled_job_runs_after_its_time(forge: Forge) -> None:
    async def redis_now() -> datetime:
        seconds, micros = await forge.broker.redis.time()
        return datetime.fromtimestamp(seconds, UTC) + timedelta(microseconds=micros)

    ran_at: list[datetime] = []

    @forge.task("t")
    async def handler(ctx: JobContext, item: Item) -> None:
        ran_at.append(await redis_now())

    due = await redis_now() + timedelta(seconds=0.5)
    await handler.enqueue(Item(), run_at=due)
    async with working(forge):
        await eventually(reached(forge, completed=1))
    assert ran_at[0] >= due


async def test_once_runs_the_effect_once_across_retries(forge: Forge) -> None:
    charges = []

    @forge.task("t", backoff=FAST)
    async def handler(ctx: JobContext, item: Item) -> None:
        async def charge() -> dict[str, int]:
            charges.append(1)
            return {"receipt": 7}

        assert await ctx.once(f"charge-{item.n}", charge) == {"receipt": 7}
        if ctx.failures < 2:
            raise RuntimeError("fails after the charge")

    await handler.enqueue(Item())
    async with working(forge):
        await eventually(reached(forge, completed=1))
    assert len(charges) == 1


async def test_once_refuses_a_worker_that_lost_its_job(forge: Forge) -> None:
    await add(forge.broker)
    (lease,) = await forge.broker.claim("w", 1, 1)
    await asyncio.sleep(0.01)
    await forge.broker.reap()

    async def effect() -> None:
        pytest.fail("must not run")

    with pytest.raises(LeaseLost):
        await JobContext(lease=lease, broker=forge.broker).once("k", effect)


async def test_registration_and_enqueue_are_validated(forge: Forge) -> None:
    @forge.task("t")
    async def handler(ctx: JobContext, item: Item) -> None: ...

    with pytest.raises(ValueError, match="already"):
        forge.task("t")(handler.handler)
    with pytest.raises(TypeError, match="async"):
        forge.task("sync")(lambda ctx, item: None)  # type: ignore[arg-type,return-value]
    with pytest.raises(ValueError, match="time zone"):
        await handler.enqueue(Item(), run_at=datetime(2030, 1, 1))
    with pytest.raises(ValueError, match="not both"):
        await handler.enqueue(Item(), run_at=datetime.now(UTC), delay=timedelta(1))
    with pytest.raises(ValueError, match="priority"):
        await handler.enqueue(Item(), priority=10)
    with pytest.raises(ValueError, match="job_id"):
        await handler.enqueue(Item(), job_id="a\tb")
    assert (await forge.broker.stats()).accepted == 0
