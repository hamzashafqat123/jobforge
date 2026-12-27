"""The guarantee: killed workers lose no accepted job, and a stale worker completes nothing.

Real worker processes are killed without warning at random moments while they work through at
least 300 jobs. Some handlers also freeze their process for longer than the lease and then
carry on, which is how a worker that believes it still owns a job comes about.

Nothing here depends on speed. A slow machine means more expired leases and more repeats, which
at-least-once delivery allows. The records are checked, not the timing. The run goes on, with
more jobs if need be, until the required kills and stale reports have really happened.
"""

import asyncio
import collections
import json
import os
import random
import subprocess
import time

import pytest

from jobforge.broker import Broker, Stats
from jobforge.demo.supervisor import interrupt, own_group, worker_command
from tests.support import add, assert_each_job_in_one_place, eventually

pytestmark = pytest.mark.kill

LEASE = 1.0
WORKERS = 3
KILLS = 12
MIX = {"work": 240, "doomed": 45, "freeze": 15}
TOP_UP = {"work": 20, "freeze": 2}
GIVE_UP_AFTER = 600  # seconds; only there to end a run that hangs


def spawn(redis_url: str, queue: str, **options: str) -> subprocess.Popen[bytes]:
    env = os.environ | {
        "JOBFORGE_REDIS_URL": redis_url,
        "JOBFORGE_QUEUE": queue,
        "KILL_TEST_LEASE": str(LEASE),
    }
    settings = {"concurrency": "4", "lease": str(LEASE), "keep": "10000"} | options
    flags = [part for name, value in settings.items() for part in (f"--{name}", value)]
    return subprocess.Popen(
        worker_command("tests.kill_app:forge", *flags, "--log-level", "CRITICAL"),
        env=env,
        **own_group(),
    )


async def submit(broker: Broker, mix: dict[str, int]) -> dict[str, str]:
    """Enqueue jobs in random order. Returns the task name of each job id."""
    names = [name for name, count in mix.items() for _ in range(count)]
    random.shuffle(names)
    accepted = {}
    for name in names:
        retries = 1 if name == "doomed" else 5
        job = await add(broker, name=name, max_retries=retries, crash_limit=1000)
        accepted[job.job_id] = name
    return accepted


async def check_records(broker: Broker, accepted: dict[str, str]) -> int:
    """Check the outcome of every job. Returns how many ran more than once."""
    # 1. Nothing is lost: every accepted job ended, and ended the right way, once.
    stats = await broker.stats()
    assert stats.accepted == len(accepted)
    assert stats.unaccounted == 0
    for job_id, name in accepted.items():
        state = (await broker.job(job_id))["state"]
        assert state == ("dead" if name == "doomed" else "completed"), (name, job_id)
    assert stats.completed == sum(name != "doomed" for name in accepted.values())
    await assert_each_job_in_one_place(broker, accepted)

    # 2. Nothing stale: the journal knows every token a job was started under. The one that
    #    completed it must be the last, and that very run must have reached its end.
    started: dict[str, list[int]] = collections.defaultdict(list)
    ended = set()
    for line in await broker.redis.lrange(f"{broker.root}/journal", 0, -1):
        job_id, fence, what = line.split()
        if what == "start":
            started[job_id].append(int(fence))
        else:
            ended.add((job_id, int(fence)))
    for job_id, name in accepted.items():
        if name == "doomed":
            continue
        completed_by = int((await broker.job(job_id))["settled"])
        assert completed_by == max(started[job_id]), f"stale completion of {job_id}"
        assert (job_id, completed_by) in ended
    return sum(len(tokens) > 1 for tokens in started.values())


def finished(stats: Stats) -> bool:
    return stats.completed + stats.dead >= stats.accepted


async def test_no_job_is_lost_and_no_stale_worker_completes_one(
    broker: Broker, redis_url: str
) -> None:
    accepted = await submit(broker, MIX)
    workers = [spawn(redis_url, broker.queue) for _ in range(WORKERS)]
    kills = 0
    deadline = time.monotonic() + GIVE_UP_AFTER
    try:
        while True:
            stats = await broker.stats()
            assert time.monotonic() < deadline, f"stuck: {stats}"
            # The run only means something once kills and freezes have really cost leases.
            proven = kills >= KILLS and stats.expired_leases > 0 and stats.fenced_off > 0
            if finished(stats):
                if proven:
                    break
                accepted |= await submit(broker, TOP_UP)
            elif kills < KILLS and stats.running > 0:
                await asyncio.sleep(random.uniform(0.2, 1.0))
                victim = random.randrange(WORKERS)
                workers[victim].kill()  # TerminateProcess on Windows, SIGKILL elsewhere
                workers[victim].wait()
                # Counts only if jobs were running at that moment.
                kills += (await broker.stats()).running > 0
                workers[victim] = spawn(redis_url, broker.queue)
            else:
                await asyncio.sleep(0.1)
    finally:
        for process in workers:
            process.kill()
        for process in workers:
            process.wait()

    repeated = await check_records(broker, accepted)
    summary = {
        "jobs": len(accepted),
        "kills": kills,
        "jobs_run_more_than_once": repeated,
        "expired_leases": stats.expired_leases,
        "fenced_off": stats.fenced_off,
    }
    print("kill test:", json.dumps(summary))


async def test_stalled_workers_finish_each_job_once_in_the_records(
    broker: Broker, redis_url: str
) -> None:
    """No kills here. Every job stalls its whole worker for two lease lengths."""
    accepted = await submit(broker, {"freeze": 8})
    workers = [spawn(redis_url, broker.queue) for _ in range(2)]
    try:

        async def all_done() -> bool:
            return finished(await broker.stats())

        await eventually(all_done, within=GIVE_UP_AFTER)
    finally:
        for process in workers:
            process.kill()
        for process in workers:
            process.wait()
    await check_records(broker, accepted)


async def test_graceful_shutdown_of_a_worker_process(broker: Broker, redis_url: str) -> None:
    ids = [(await add(broker, name="endless", priority=9)).job_id]
    ids += [(await add(broker, name="work")).job_id for _ in range(40)]
    process = spawn(redis_url, broker.queue, grace="1", lease="600")
    try:

        async def busy() -> bool:
            assert process.poll() is None
            return (await broker.stats()).completed > 0

        await eventually(busy)
        assert (await broker.job(ids[0]))["state"] == "running"
        interrupt(process)
        assert await asyncio.to_thread(process.wait, 120) == 0
    finally:
        process.kill()
        process.wait()
    stats = await broker.stats()
    assert stats.running == 0  # finished or handed back; nothing waits for a lease to run out
    assert stats.ready + stats.completed == len(ids)
    endless = await broker.job(ids[0])
    assert (endless["state"], endless["failures"], endless["crashes"]) == ("ready", "0", "0")
    await assert_each_job_in_one_place(broker, ids)
