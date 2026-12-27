"""Measures the queue's own overhead with handlers that do nothing.

    python benchmarks/throughput.py --url redis://127.0.0.1:6379/0

One process holds the client and the worker. Use a real Redis; the emulator's numbers say
nothing about the queue.
"""

import argparse
import asyncio
import statistics
import time
import uuid

from pydantic import BaseModel

from jobforge import Forge, JobContext, Worker


class Stamp(BaseModel):
    sent: float = 0.0


async def main(url: str, jobs: int, concurrency: int) -> None:
    forge = Forge(url, queue=f"bench-{uuid.uuid4().hex[:8]}")
    waits: list[float] = []
    finished = asyncio.Event()
    expected = jobs

    @forge.task("noop")
    async def noop(ctx: JobContext, stamp: Stamp) -> None:
        waits.append(time.perf_counter() - stamp.sent)
        if len(waits) == expected:
            finished.set()

    info = await forge.broker.redis.info("server")
    print(f"redis {info['redis_version']}, {jobs} jobs, concurrency {concurrency}")

    begun = time.perf_counter()
    for start in range(0, jobs, concurrency):
        batch = range(start, min(start + concurrency, jobs))
        await asyncio.gather(*(noop.enqueue(Stamp()) for _ in batch))
    print(f"enqueue          {jobs / (time.perf_counter() - begun):8.0f} jobs/s")

    worker = Worker(forge, concurrency=concurrency)
    begun = time.perf_counter()
    running = asyncio.create_task(worker.run())
    while (await forge.broker.stats()).completed < jobs:  # noqa: ASYNC110
        await asyncio.sleep(0.02)
    print(f"process          {jobs / (time.perf_counter() - begun):8.0f} jobs/s")

    waits.clear()
    expected = 200
    finished.clear()
    for _ in range(expected):
        await noop.enqueue(Stamp(sent=time.perf_counter()))
        await asyncio.sleep(0.03)
    await finished.wait()
    cuts = statistics.quantiles(waits, n=100)
    print(f"wait when idle   p50 {cuts[49] * 1000:.0f} ms, p95 {cuts[94] * 1000:.0f} ms")

    worker.stop()
    await running
    keys = [key async for key in forge.broker.redis.scan_iter(f"{forge.broker.root}/*", 1000)]
    for start in range(0, len(keys), 500):
        await forge.broker.redis.delete(*keys[start : start + 500])
    await forge.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="redis://127.0.0.1:6379/0")
    parser.add_argument("--jobs", type=int, default=5000)
    parser.add_argument("--concurrency", type=int, default=20)
    options = parser.parse_args()
    asyncio.run(main(options.url, options.jobs, options.concurrency))
