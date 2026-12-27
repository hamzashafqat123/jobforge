"""The demo's tasks: one that works, one that fails, and two that kill their worker."""

import asyncio
import os
import random

from pydantic import BaseModel

from jobforge.backoff import Backoff
from jobforge.cli import redis_url
from jobforge.forge import Forge, JobContext

forge = Forge(redis_url(), queue=os.environ.get("JOBFORGE_QUEUE", "default"))


class Note(BaseModel):
    number: int = 0


@forge.task("demo.succeed", crash_limit=20)
async def succeed(ctx: JobContext, note: Note) -> None:
    await asyncio.sleep(random.uniform(0.5, 2.0))


@forge.task("demo.fail", max_retries=2, crash_limit=20, backoff=Backoff(base=2, cap=10))
async def fail(ctx: JobContext, note: Note) -> None:
    await asyncio.sleep(0.3)
    raise RuntimeError("the outside service said no")


@forge.task("demo.crash_once")
async def crash_once(ctx: JobContext, note: Note) -> None:
    """Takes its worker down the first time. The next worker finishes the job."""
    await asyncio.sleep(0.5)
    if ctx.crashes == 0:
        os._exit(1)  # no cleanup, no goodbye: the same as a power cut to the process


@forge.task("demo.crash_always", crash_limit=3)
async def crash_always(ctx: JobContext, note: Note) -> None:
    """Never works. After three lost workers the queue stops trying."""
    await asyncio.sleep(0.5)
    os._exit(1)


BUTTONS = {
    "succeed": succeed,
    "fail": fail,
    "crash_once": crash_once,
    "crash_always": crash_always,
}
