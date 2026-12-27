"""Tasks run by the worker processes in the kill test.

Each handler writes to a journal: which job, under which token, and whether it reached the end.
"""

import asyncio
import os
import random
import time

from pydantic import BaseModel

from jobforge import Backoff, Forge, JobContext

QUEUE = os.environ["JOBFORGE_QUEUE"]
LEASE = float(os.environ["KILL_TEST_LEASE"])
forge = Forge(os.environ["JOBFORGE_REDIS_URL"], queue=QUEUE)
redis = forge.broker.redis
JOURNAL = f"{forge.broker.root}/journal"


class Empty(BaseModel):
    pass


async def journal(ctx: JobContext, what: str) -> None:
    await redis.rpush(JOURNAL, f"{ctx.job_id} {ctx.fence} {what}")


@forge.task("work", crash_limit=1000)
async def work(ctx: JobContext, _: Empty) -> None:
    await journal(ctx, "start")
    await asyncio.sleep(random.uniform(0.05, 0.3))
    await journal(ctx, "end")


@forge.task("doomed", max_retries=1, crash_limit=1000, backoff=Backoff(base=0.1, cap=0.2))
async def doomed(ctx: JobContext, _: Empty) -> None:
    await journal(ctx, "start")
    await asyncio.sleep(random.uniform(0.02, 0.1))
    raise RuntimeError("always")


@forge.task("freeze", crash_limit=1000)
async def freeze(ctx: JobContext, _: Empty) -> None:
    """Stops the whole process past its lease once, then carries on as if nothing happened."""
    await journal(ctx, "start")
    if await redis.set(f"{forge.broker.root}/frozen/{ctx.job_id}", 1, nx=True):
        time.sleep(LEASE * 2)  # noqa: ASYNC251 - the point of this task
    await journal(ctx, "end")


@forge.task("endless", crash_limit=1000)
async def endless(ctx: JobContext, _: Empty) -> None:
    await asyncio.Event().wait()
