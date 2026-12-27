"""Many clients at once, each on its own connection."""

import asyncio
import random

from jobforge.broker import Broker, Verdict, connect
from tests.support import add, assert_each_job_in_one_place


async def test_parallel_claims_never_share_a_job(broker: Broker) -> None:
    ids = {(await add(broker)).job_id for _ in range(200)}

    async def claimer(name: str) -> list[tuple[str, int]]:
        got = []
        while leases := await broker.claim(name, 60_000, random.randint(1, 7)):
            got += [(lease.job_id, lease.fence) for lease in leases]
        return got

    batches = await asyncio.gather(*(claimer(f"w{n}") for n in range(12)))
    claims = [claim for batch in batches for claim in batch]
    assert len(claims) == 200
    assert {job_id for job_id, _ in claims} == ids
    assert len({fence for _, fence in claims}) == 200


async def test_complete_fail_reap_and_reclaim_racing_on_one_job(broker: Broker) -> None:
    """The old owner reports in two ways while its lease is reaped and the job is claimed again.
    Whatever the order, the job is accounted for and at most one old report is accepted."""
    for _ in range(40):
        job = await add(broker, max_retries=5, crash_limit=100)
        (old,) = await broker.claim("old", 1, 1)
        await broker.extend(old, 1, starting=True)
        await asyncio.sleep(0.003)

        async def reap_and_claim() -> object:
            await broker.reap()
            return await broker.claim("new", 60_000, 1)

        calls = [broker.complete(old), broker.fail(old, "x"), broker.extend(old, 1)]
        random.shuffle(calls)
        *_, claimed = await asyncio.gather(*calls, reap_and_claim())
        await assert_each_job_in_one_place(broker, [job.job_id])
        fields = await broker.job(job.job_id)
        if claimed:
            assert fields["fence"] == str(claimed[0].fence) != str(old.fence)
            assert await broker.complete(claimed[0]) is Verdict.OK
        elif fields["state"] == "retrying":
            assert fields["failures"] == "1"
            await broker.redis.zrem(f"{broker.root}/retrying", job.job_id)  # out of the way
        elif fields["state"] == "running":
            await broker.complete(old)  # the renewal won; finish it


async def test_many_clients_enqueue_the_same_unique_job(redis_url: str, queue: str) -> None:
    clients = [connect(redis_url) for _ in range(8)]
    results = await asyncio.gather(*(add(Broker(c, queue), unique_key="u") for c in clients))
    assert sum(result.created for result in results) == 1
    assert len({result.job_id for result in results}) == 1
    await asyncio.gather(*(client.aclose() for client in clients))
