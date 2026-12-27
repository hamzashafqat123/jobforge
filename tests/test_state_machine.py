"""The Lua scripts, called directly. A 1 ms lease stands in for a worker that went silent."""

import asyncio
import time

import pytest

from jobforge.broker import Broker, Lease, Verdict
from tests.support import add, assert_each_job_in_one_place, eventually


async def claim_one(broker: Broker, lease_ms: int = 60_000, worker: str = "w") -> Lease:
    (lease,) = await broker.claim(worker, lease_ms, 1)
    return lease


async def lose_lease(broker: Broker, *, started: bool = True) -> Lease:
    lease = await claim_one(broker, 1)
    if started:
        assert await broker.extend(lease, 1, starting=True) is Verdict.OK
    await asyncio.sleep(0.01)
    assert sum(await broker.reap()) == 1
    return lease


async def test_happy_path(broker: Broker) -> None:
    job = await add(broker, payload='{"n":1}')
    lease = await claim_one(broker)
    assert (lease.job_id, lease.payload) == (job.job_id, '{"n":1}')
    assert await broker.complete(lease) is Verdict.OK
    stats = await broker.stats()
    assert (stats.accepted, stats.completed, stats.unaccounted, stats.per_minute) == (1, 1, 0, 1)
    await assert_each_job_in_one_place(broker, [job.job_id])


async def test_priority_first_then_arrival_order(broker: Broker) -> None:
    ids = [(await add(broker, priority=p)).job_id for p in (5, 9, 5, 0, 9)]
    leases = await broker.claim("w", 60_000, 10)
    assert [lease.job_id for lease in leases] == [ids[i] for i in (1, 4, 0, 2, 3)]


# Fencing


async def test_stale_worker_can_change_nothing(broker: Broker) -> None:
    await add(broker)
    old = await lose_lease(broker)
    new = await claim_one(broker)
    assert new.job_id == old.job_id
    assert new.fence > old.fence
    before = await broker.job(new.job_id)

    assert await broker.complete(old) is Verdict.STALE
    assert await broker.fail(old, "late") is Verdict.STALE
    assert await broker.handback(old) is Verdict.STALE
    assert await broker.extend(old, 60_000) is Verdict.STALE

    assert await broker.job(new.job_id) == before
    assert (await broker.stats()).fenced_off == 2
    assert await broker.complete(new) is Verdict.OK


async def test_stale_worker_is_refused_while_the_job_waits_for_a_new_owner(broker: Broker) -> None:
    await add(broker)
    old = await lose_lease(broker)
    assert await broker.complete(old) is Verdict.STALE
    assert (await broker.stats()).ready == 1


async def test_stale_renewal_does_not_shorten_the_new_lease(broker: Broker) -> None:
    await add(broker)
    old = await lose_lease(broker)
    await claim_one(broker)
    assert await broker.extend(old, 1) is Verdict.STALE
    await asyncio.sleep(0.01)
    assert await broker.reap() == (0, 0)


async def test_expired_but_not_reaped_lease_still_counts(broker: Broker) -> None:
    # Nobody else has been given the job, so finishing late is harmless.
    await add(broker)
    lease = await claim_one(broker, 1)
    await asyncio.sleep(0.01)
    assert await broker.complete(lease) is Verdict.OK
    assert await broker.reap() == (0, 0)


async def test_repeated_reports_are_recognised(broker: Broker) -> None:
    await add(broker)
    lease = await claim_one(broker)
    assert await broker.fail(lease, "x") is Verdict.OK
    assert await broker.fail(lease, "x") is Verdict.ALREADY
    assert (await broker.job(lease.job_id))["failures"] == "1"

    await eventually(lambda: _promoted(broker))
    second = await claim_one(broker)
    assert await broker.complete(second) is Verdict.OK
    assert await broker.complete(second) is Verdict.ALREADY
    assert (await broker.stats()).completed == 1


async def _promoted(broker: Broker) -> bool:
    return await broker.promote() == 1


async def test_retry_cannot_undo_a_completion(broker: Broker) -> None:
    await add(broker)
    old = await lose_lease(broker)
    new = await claim_one(broker)
    assert await broker.complete(new) is Verdict.OK
    assert await broker.fail(old, "timed out") is Verdict.STALE
    assert (await broker.job(new.job_id))["state"] == "completed"
    assert (await broker.stats()).retrying == 0


async def test_fence_rises_even_after_the_counter_was_lost(broker: Broker) -> None:
    # What a restart from an older snapshot looks like.
    await add(broker)
    await add(broker)
    first = await claim_one(broker)
    await broker.redis.delete(f"{broker.root}/fence")

    # A restart takes time. The emulator's clock moves in steps of several milliseconds on
    # Windows, so without this both claims can fall on the same instant.
    async def clock_moved_on() -> bool:
        seconds, micros = await broker.redis.time()
        return int(seconds) * 1_000_000 + int(micros) > first.fence

    await eventually(clock_moved_on)
    second = await claim_one(broker)
    assert second.fence > first.fence


async def test_fence_rises_when_the_redis_clock_steps_back(broker: Broker) -> None:
    await add(broker)
    ahead = time.time_ns() // 1000 + 3_600_000_000
    await broker.redis.set(f"{broker.root}/fence", ahead)
    assert (await claim_one(broker)).fence == ahead + 1


# Failure and crash accounting


async def test_retries_then_dead(broker: Broker) -> None:
    job = await add(broker, max_retries=1)
    for expected in ("retrying", "dead"):
        await broker.fail(await claim_one(broker), "boom")
        assert (await broker.job(job.job_id))["state"] == expected
        if expected == "retrying":
            await eventually(lambda: _promoted(broker))
    (dead,) = await broker.dead()
    assert (dead.job_id, dead.error, dead.failures) == (job.job_id, "boom", 2)
    await assert_each_job_in_one_place(broker, [job.job_id])


async def test_permanent_failure_skips_retries(broker: Broker) -> None:
    await add(broker, max_retries=9)
    await broker.fail(await claim_one(broker), "bad input", permanent=True)
    assert (await broker.stats()).dead == 1


async def test_lost_worker_does_not_use_up_a_retry(broker: Broker) -> None:
    job = await add(broker, max_retries=0)
    await lose_lease(broker)
    fields = await broker.job(job.job_id)
    assert (fields["state"], fields["failures"], fields["crashes"]) == ("ready", "0", "1")


async def test_job_that_keeps_killing_workers_is_buried(broker: Broker) -> None:
    job = await add(broker, crash_limit=3)
    for _ in range(3):
        await lose_lease(broker)
    (dead,) = await broker.dead()
    assert dead.job_id == job.job_id
    assert "lost 3 times" in dead.error


async def test_claim_that_never_started_is_not_blamed_on_the_job(broker: Broker) -> None:
    job = await add(broker, crash_limit=1, max_retries=0)
    for _ in range(5):
        await lose_lease(broker, started=False)
    fields = await broker.job(job.job_id)
    assert (fields["state"], fields["crashes"]) == ("ready", "0")


async def test_handback_keeps_place_and_costs_nothing(broker: Broker) -> None:
    first, second = await add(broker), await add(broker)
    await broker.handback(await claim_one(broker))
    leases = await broker.claim("w", 60_000, 2)
    assert [lease.job_id for lease in leases] == [first.job_id, second.job_id]
    assert (leases[0].failures, leases[0].crashes) == (0, 0)


async def test_replay_starts_over(broker: Broker) -> None:
    job = await add(broker, max_retries=0)
    await broker.fail(await claim_one(broker), "boom")
    assert await broker.replay(job.job_id) == "ok"
    assert await broker.replay(job.job_id) == "not_dead"
    lease = await claim_one(broker)
    assert (lease.job_id, lease.failures) == (job.job_id, 0)
    await broker.complete(lease)
    assert (await broker.stats()).unaccounted == 0


# Scheduling


async def test_scheduled_job_is_never_early(broker: Broker) -> None:
    job = await add(broker, delay_ms=300)
    created = int((await broker.job(job.job_id))["created_at"])
    await eventually(lambda: _promoted(broker), every=0.002)
    seconds, micros = await broker.redis.time()
    assert seconds * 1000 + micros / 1000 >= created + 300


async def test_future_job_is_not_promoted(broker: Broker) -> None:
    await add(broker, delay_ms=3_600_000)
    assert await broker.promote() == 0
    assert (await broker.stats()).scheduled == 1


async def test_jobs_overdue_after_downtime_all_run_once_in_due_order(broker: Broker) -> None:
    ids = [(await add(broker, delay_ms=3_600_000)).job_id for _ in range(4)]
    # Move three due times into the past: they came due while nobody was there to promote.
    past = {ids[0]: 3000, ids[1]: 1000, ids[2]: 2000}
    await broker.redis.zadd(f"{broker.root}/scheduled", past)
    assert await broker.promote(limit=2) == 2
    assert await broker.promote(limit=2) == 1
    leases = await broker.claim("w", 60_000, 10)
    assert [lease.job_id for lease in leases] == [ids[1], ids[2], ids[0]]
    assert (await broker.stats()).scheduled == 1


async def test_run_at_in_the_past_means_now(broker: Broker) -> None:
    await add(broker, run_at_ms=1)
    assert (await broker.stats()).ready == 1


# Enqueue and unique jobs


async def test_repeating_an_enqueue_request_adds_one_job(broker: Broker) -> None:
    first = await add(broker, job_id="a", nonce="n1", unique_key="u")
    again = await add(broker, job_id="a", nonce="n1", unique_key="u")
    other = await add(broker, job_id="a", nonce="n2")
    assert (first.status, again.status, other.status) == ("created", "created", "exists")
    assert (await broker.stats()).accepted == 1


async def test_unique_job_blocks_a_second_until_it_ends(broker: Broker) -> None:
    first = await add(broker, unique_key="report")
    assert await add(broker, unique_key="report") == type(first)(first.job_id, "duplicate")
    lease = await claim_one(broker)
    assert not (await add(broker, unique_key="report")).created
    await broker.complete(lease)
    assert (await add(broker, unique_key="report")).created


async def test_unique_key_is_free_again_after_a_poison_job(broker: Broker) -> None:
    await add(broker, unique_key="u", crash_limit=1)
    await lose_lease(broker)
    assert (await add(broker, unique_key="u")).created


async def test_unique_key_stays_taken_while_a_crashed_job_waits(broker: Broker) -> None:
    await add(broker, unique_key="u")
    await lose_lease(broker)
    assert not (await add(broker, unique_key="u")).created


async def test_refused_enqueue_leaves_no_unique_lock(broker: Broker) -> None:
    await add(broker, job_id="taken")
    assert (await add(broker, job_id="taken", unique_key="u")).status == "exists"
    assert (await add(broker, unique_key="u")).created


async def test_unique_key_of_a_vanished_job_heals(broker: Broker) -> None:
    await broker.redis.set(f"{broker.root}/unique/u", "no-such-job")
    assert (await add(broker, unique_key="u")).created


async def test_replay_does_not_break_uniqueness(broker: Broker) -> None:
    job = await add(broker, unique_key="u", max_retries=0)
    await broker.fail(await claim_one(broker), "boom")
    await add(broker, unique_key="u")
    assert await broker.replay(job.job_id) == "conflict"
    await broker.complete(await claim_one(broker))
    assert await broker.replay(job.job_id) == "ok"
    assert (await add(broker, unique_key="u")).status == "duplicate"


# Housekeeping


async def test_history_is_trimmed_without_leaking_hashes(broker: Broker) -> None:
    ids = [(await add(broker)).job_id for _ in range(5)]
    for _ in ids:
        await broker.complete(await claim_one(broker), keep=2)
    left = [job_id for job_id in ids if await broker.job(job_id)]
    assert len(left) == 2
    stats = await broker.stats()
    assert (stats.completed, stats.unaccounted) == (5, 0)


async def test_late_report_does_not_recreate_a_trimmed_job(broker: Broker) -> None:
    await add(broker)
    old = await lose_lease(broker)
    await broker.complete(await claim_one(broker), keep=0)
    assert await broker.complete(old) is Verdict.STALE
    assert await broker.fail(old, "x") is Verdict.STALE
    assert await broker.job(old.job_id) == {}


async def test_stats_show_a_job_that_vanished(broker: Broker) -> None:
    job = await add(broker)
    await broker.redis.delete(f"{broker.root}/job/{job.job_id}")  # an evicting Redis would
    assert await broker.claim("w", 1000, 1) == []
    assert (await broker.stats()).unaccounted == 1


async def test_reaper_leaves_finished_jobs_alone(broker: Broker) -> None:
    job = await add(broker)
    await broker.complete(await claim_one(broker))
    await broker.redis.zadd(f"{broker.root}/leased", {job.job_id: 0})  # a damaged index
    assert await broker.reap() == (0, 0)
    assert (await broker.job(job.job_id))["state"] == "completed"
    assert (await broker.stats()).running == 0


async def test_scripts_survive_a_script_flush(broker: Broker) -> None:
    await add(broker)
    await broker.redis.script_flush()
    assert await broker.claim("w", 1000, 1)


async def test_results_are_stored_once(broker: Broker) -> None:
    await add(broker)
    lease = await claim_one(broker)
    assert await broker.recall(lease, "k") == ("miss", None)
    assert await broker.remember("k", "1", 60_000) == "1"
    assert await broker.remember("k", "2", 60_000) == "1"
    assert await broker.recall(lease, "k") == ("hit", "1")


@pytest.mark.parametrize("name", ["", "a b", "a{b}", "x" * 101])
async def test_queue_names_are_checked(broker: Broker, name: str) -> None:
    with pytest.raises(ValueError, match="queue"):
        Broker(broker.redis, name)
