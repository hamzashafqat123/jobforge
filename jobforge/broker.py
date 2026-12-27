"""Python side of the queue's state machine.

Every method runs exactly one Lua script from ``lua/``. The rules live there; this module only
converts types. Read ``lua/_common.lua`` first.
"""

import re
from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum
from importlib.resources import files
from typing import Any, cast

from redis.asyncio import BlockingConnectionPool, Redis
from redis.asyncio.retry import Retry
from redis.backoff import ExponentialBackoff
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

_SCRIPTS = [
    "enqueue",
    "claim",
    "extend",
    "complete",
    "fail",
    "handback",
    "reap",
    "promote",
    "replay",
    "recall",
    "remember",
    "stats",
]


class Verdict(StrEnum):
    OK = "ok"
    ALREADY = "already"
    """Our own earlier call went through; only its reply was lost."""
    STALE = "stale"
    """Another worker holds the job now. Nothing was changed."""


@dataclass(frozen=True, slots=True)
class Lease:
    """One job in the hands of one worker, identified by its fencing token."""

    job_id: str
    fence: int
    name: str
    payload: str
    failures: int
    crashes: int
    timeout: float


@dataclass(frozen=True, slots=True)
class Enqueued:
    job_id: str
    status: str
    """``created``, ``duplicate`` (a unique job is pending) or ``exists`` (the id is taken)."""

    @property
    def created(self) -> bool:
        return self.status == "created"


@dataclass(frozen=True, slots=True)
class Stats:
    ready: int
    scheduled: int
    retrying: int
    running: int
    dead: int
    accepted: int
    completed: int
    failed_attempts: int
    expired_leases: int
    fenced_off: int
    per_bucket: list[int]
    """Completions per five seconds over the last two minutes, oldest first."""

    @property
    def unaccounted(self) -> int:
        """Accepted jobs that are in no state at all. Anything but zero is a lost job."""
        waiting = self.ready + self.scheduled + self.retrying
        return self.accepted - self.completed - waiting - self.running - self.dead

    @property
    def per_minute(self) -> int:
        return sum(self.per_bucket[-12:])


@dataclass(frozen=True, slots=True)
class DeadJob:
    job_id: str
    name: str
    payload: str
    error: str
    failures: int
    crashes: int
    died_at_ms: int


@dataclass(frozen=True, slots=True)
class Event:
    at_ms: int
    what: str
    fence: str
    job_id: str
    name: str
    detail: str


def connect(url: str) -> Redis:
    """Open a client that waits for a free connection and retries short network faults.

    Retrying blindly is safe here: every script either recognises a repeat (enqueue, extend,
    complete, fail, handback) or leaves work that a later sweep picks up (claim).
    """
    pool = BlockingConnectionPool.from_url(
        url,
        decode_responses=True,
        max_connections=50,
        timeout=10,
        socket_timeout=5,
        socket_connect_timeout=5,
        retry=Retry(ExponentialBackoff(cap=1, base=0.05), 3),
        retry_on_error=[RedisConnectionError, RedisTimeoutError],
    )
    return Redis.from_pool(pool)


class Broker:
    def __init__(self, redis: Redis, queue: str = "default") -> None:
        if not re.fullmatch(r"[A-Za-z0-9_.-]{1,100}", queue):
            raise ValueError("queue names use letters, digits, '_', '.' and '-'")
        self.redis = redis
        self.queue = queue
        self.root = f"jobforge:{{{queue}}}"
        folder = files("jobforge") / "lua"
        common = (folder / "_common.lua").read_text("utf-8")
        self._scripts = {
            name: redis.register_script(common + (folder / f"{name}.lua").read_text("utf-8"))
            for name in _SCRIPTS
        }

    async def _run(self, script: str, *args: str | int) -> Any:
        return await self._scripts[script](keys=[self.root], args=list(args))

    async def enqueue(
        self,
        *,
        job_id: str,
        nonce: str,
        name: str,
        payload: str,
        priority: int,
        max_retries: int,
        crash_limit: int,
        timeout_ms: int,
        run_at_ms: int = 0,
        delay_ms: int = 0,
        unique_key: str = "",
    ) -> Enqueued:
        status, owner = await self._run(
            "enqueue", job_id, nonce, name, payload, priority, max_retries, crash_limit,
            timeout_ms, run_at_ms, delay_ms, unique_key,
        )  # fmt: skip
        return Enqueued(job_id=owner, status=status)

    async def claim(self, worker: str, lease_ms: int, count: int) -> list[Lease]:
        rows = await self._run("claim", worker, lease_ms, count)
        return [
            Lease(
                job_id=job_id,
                fence=int(fence),
                name=name,
                payload=payload,
                failures=int(failures),
                crashes=int(crashes),
                timeout=int(timeout_ms) / 1000,
            )
            for job_id, fence, name, payload, failures, crashes, timeout_ms in rows
        ]

    async def extend(self, lease: Lease, lease_ms: int, *, starting: bool = False) -> Verdict:
        return Verdict(
            await self._run("extend", lease.job_id, lease.fence, lease_ms, int(starting))
        )

    async def complete(self, lease: Lease, *, keep: int = 1000) -> Verdict:
        return Verdict(await self._run("complete", lease.job_id, lease.fence, keep))

    async def fail(
        self, lease: Lease, reason: str, *, delay_ms: int = 0, permanent: bool = False
    ) -> Verdict:
        return Verdict(
            await self._run(
                "fail", lease.job_id, lease.fence, reason[:2000], delay_ms, int(permanent)
            )
        )

    async def handback(self, lease: Lease) -> Verdict:
        return Verdict(await self._run("handback", lease.job_id, lease.fence))

    async def reap(self, limit: int = 100) -> tuple[int, int]:
        """Returns how many expired jobs went back to the queue and how many were buried."""
        returned, buried = await self._run("reap", limit)
        return int(returned), int(buried)

    async def promote(self, limit: int = 100) -> int:
        return int(await self._run("promote", limit))

    async def replay(self, job_id: str) -> str:
        """Returns ``ok``, ``not_dead`` or ``conflict`` (its unique key is in use again)."""
        return str(await self._run("replay", job_id))

    async def recall(self, lease: Lease, name: str) -> tuple[str, str | None]:
        reply: Sequence[str] = await self._run("recall", lease.job_id, lease.fence, name)
        return reply[0], reply[1] if len(reply) > 1 else None

    async def remember(self, name: str, value: str, ttl_ms: int) -> str:
        return str(await self._run("remember", name, value, ttl_ms))

    async def stats(self) -> Stats:
        sizes, flat, buckets = await self._run("stats")
        totals = {k: int(v) for k, v in zip(flat[::2], flat[1::2], strict=True)}
        ready, scheduled, retrying, running, dead = map(int, sizes)
        return Stats(
            ready=ready,
            scheduled=scheduled,
            retrying=retrying,
            running=running,
            dead=dead,
            accepted=totals.get("accepted", 0),
            completed=totals.get("completed", 0),
            failed_attempts=totals.get("failed_attempts", 0),
            expired_leases=totals.get("expired_leases", 0),
            fenced_off=totals.get("fenced_off", 0),
            per_bucket=[int(n) for n in buckets],
        )

    async def dead(self, limit: int = 100) -> list[DeadJob]:
        """The most recently buried jobs."""
        rows = cast(
            list[tuple[str, float]],
            await self.redis.zrange(
                f"{self.root}/dead", 0, max(limit, 1) - 1, desc=True, withscores=True
            ),
        )
        jobs = []
        for job_id, died_at in rows:
            fields = await self.job(job_id)
            if fields.get("state") != "dead":  # replayed between the two reads
                continue
            jobs.append(
                DeadJob(
                    job_id=job_id,
                    name=fields["name"],
                    payload=fields["payload"],
                    error=fields.get("error", ""),
                    failures=int(fields["failures"]),
                    crashes=int(fields["crashes"]),
                    died_at_ms=int(died_at),
                )
            )
        return jobs

    async def dead_ids(self) -> list[str]:
        """Every buried job, oldest first."""
        return cast(list[str], await self.redis.zrange(f"{self.root}/dead", 0, -1))

    async def job(self, job_id: str) -> dict[str, str]:
        """Raw fields of one job; empty if it never existed or was trimmed from history."""
        return cast(dict[str, str], await self.redis.hgetall(f"{self.root}/job/{job_id}"))

    async def events(self, limit: int = 30) -> list[Event]:
        lines = cast(list[str], await self.redis.lrange(f"{self.root}/events", 0, limit - 1))
        events = []
        for line in lines:
            at, what, fence, job_id, name, detail = line.split("\t", 5)
            events.append(Event(int(at), what, fence, job_id, name, detail))
        return events
