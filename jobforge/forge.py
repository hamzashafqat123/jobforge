"""Public API: register tasks, enqueue jobs, and what a handler gets to work with."""

import inspect
import json
import math
import re
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, get_type_hints

from pydantic import BaseModel
from redis.asyncio import Redis

from jobforge.backoff import Backoff
from jobforge.broker import Broker, Enqueued, Lease, connect
from jobforge.errors import LeaseLost

type Handler[P: BaseModel] = Callable[["JobContext", P], Awaitable[None]]


@dataclass(frozen=True, slots=True)
class JobContext:
    """Passed to every handler as its first argument."""

    lease: Lease
    broker: Broker = field(repr=False)

    @property
    def job_id(self) -> str:
        return self.lease.job_id

    @property
    def fence(self) -> int:
        """Rises every time the job changes hands. Send it along with writes to a store that
        can reject an older token than the last one it saw."""
        return self.lease.fence

    @property
    def failures(self) -> int:
        """How often this job has raised or timed out before."""
        return self.lease.failures

    @property
    def crashes(self) -> int:
        """How often a worker was lost while running this job."""
        return self.lease.crashes

    async def once(
        self,
        key: str,
        effect: Callable[[], Awaitable[Any]],
        *,
        ttl: timedelta = timedelta(days=7),
    ) -> Any:
        """Run ``effect`` unless a result is already stored under ``key``; return the result.

        This makes a repeat unlikely, not impossible. If the worker dies after the effect and
        before its result is stored, the next attempt runs the effect again. Give the outside
        system the same key, so that it can recognise the repeat. The result must be JSON.
        """
        ttl_ms = math.ceil(ttl.total_seconds() * 1000)
        if ttl_ms < 1:
            raise ValueError("ttl must be positive")
        outcome, stored = await self.broker.recall(self.lease, key)
        if stored is not None:
            return json.loads(stored)
        if outcome == "stale":
            raise LeaseLost(f"job {self.job_id} was given to another worker")
        result = json.dumps(await effect())
        return json.loads(await self.broker.remember(key, result, ttl_ms))


@dataclass(frozen=True, slots=True)
class Task[P: BaseModel]:
    """A registered handler together with its delivery settings."""

    name: str
    model: type[P]
    handler: Handler[P]
    broker: Broker = field(repr=False)
    max_retries: int
    crash_limit: int
    timeout: float
    priority: int
    backoff: Backoff

    async def enqueue(
        self,
        payload: P,
        *,
        delay: timedelta | None = None,
        run_at: datetime | None = None,
        priority: int | None = None,
        unique_key: str | None = None,
        job_id: str | None = None,
    ) -> Enqueued:
        """Hand a job to the queue. Once this returns, the queue is responsible for it.

        If it raises a connection error, the job may or may not have been accepted. Pass your
        own ``job_id`` when you need to call again without risking a second job.
        """
        if delay is not None and run_at is not None:
            raise ValueError("give either delay or run_at, not both")
        if delay is not None and delay < timedelta(0):
            raise ValueError("delay cannot be negative")
        if run_at is not None and run_at.tzinfo is None:
            raise ValueError("run_at needs a time zone")
        if unique_key == "":
            raise ValueError("unique_key cannot be empty")
        if job_id is not None and not re.fullmatch(r"[!-~]{1,200}", job_id):
            raise ValueError("job_id takes up to 200 printable ASCII characters, no spaces")
        if not isinstance(payload, self.model):
            raise TypeError(f"{self.name} takes a {self.model.__name__}")
        return await self.broker.enqueue(
            job_id=job_id or uuid.uuid4().hex,
            nonce=uuid.uuid4().hex,
            name=self.name,
            payload=payload.model_dump_json(),
            priority=_check_priority(self.priority if priority is None else priority),
            max_retries=self.max_retries,
            crash_limit=self.crash_limit,
            timeout_ms=math.ceil(self.timeout * 1000),
            run_at_ms=math.ceil(run_at.timestamp() * 1000) if run_at else 0,
            delay_ms=math.ceil(delay.total_seconds() * 1000) if delay else 0,
            unique_key=unique_key or "",
        )


class Forge:
    """A queue plus the tasks that run on it."""

    def __init__(self, redis: str | Redis, *, queue: str = "default") -> None:
        client = connect(redis) if isinstance(redis, str) else redis
        self.broker = Broker(client, queue)
        self.tasks: dict[str, Task[Any]] = {}

    def task[P: BaseModel](
        self,
        name: str,
        *,
        max_retries: int = 5,
        crash_limit: int = 5,
        timeout: float = 60.0,
        priority: int = 5,
        backoff: Backoff | None = None,
    ) -> Callable[[Handler[P]], Task[P]]:
        """Register ``async def handler(context, payload)``.

        The payload type is read from the annotation of the second parameter.
        """
        if not re.fullmatch(r"[A-Za-z0-9_.:-]{1,100}", name):
            raise ValueError("task names use letters, digits and '_.:-'")
        if name in self.tasks:
            raise ValueError(f"task {name!r} is already registered")
        if max_retries < 0 or crash_limit < 1 or timeout <= 0:
            raise ValueError("need max_retries >= 0, crash_limit >= 1 and timeout > 0")
        _check_priority(priority)

        def register(handler: Handler[P]) -> Task[P]:
            task: Task[P] = Task(
                name=name,
                model=_payload_model(handler),
                handler=handler,
                broker=self.broker,
                max_retries=max_retries,
                crash_limit=crash_limit,
                timeout=timeout,
                priority=priority,
                backoff=backoff or Backoff(),
            )
            self.tasks[name] = task
            return task

        return register

    async def close(self) -> None:
        await self.broker.redis.aclose()


def _check_priority(priority: int) -> int:
    if not 0 <= priority <= 9:
        raise ValueError("priority goes from 0 (last) to 9 (first)")
    return priority


def _payload_model(handler: Callable[..., Any]) -> Any:
    if not inspect.iscoroutinefunction(handler):
        # A blocking handler would stop lease renewal for every job in the worker.
        raise TypeError("handlers must be async; wrap blocking work in asyncio.to_thread")
    parameters = list(inspect.signature(handler).parameters)
    model = get_type_hints(handler).get(parameters[1]) if len(parameters) == 2 else None
    if not (inspect.isclass(model) and issubclass(model, BaseModel)):
        raise TypeError("a handler takes (context, payload) with a pydantic model as payload")
    return model
