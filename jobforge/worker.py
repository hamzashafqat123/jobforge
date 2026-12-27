"""The worker: claims jobs, keeps their leases alive, and reports how they ended.

A worker holds no state that matters. Whatever happens to the process, everything needed to
carry on is in Redis, and the lease decides when somebody else may take over.
"""

import asyncio
import logging
import os
import random
import socket
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from pydantic import ValidationError
from redis.exceptions import RedisError

from jobforge.broker import Lease, Verdict
from jobforge.errors import LeaseLost, PermanentFailure
from jobforge.forge import Forge, Handler, JobContext
from jobforge.logs import log


@dataclass(frozen=True, slots=True)
class _Done:
    pass


@dataclass(frozen=True, slots=True)
class _Failed:
    reason: str
    permanent: bool = False


@dataclass(frozen=True, slots=True)
class _Interrupted:
    """Stopped by shutdown before it finished."""


@dataclass(frozen=True, slots=True)
class _Abandoned:
    """Nothing to report: the lease is gone, or the handler refuses to stop."""

    reason: str


type _Outcome = _Done | _Failed | _Interrupted | _Abandoned


class ReapGate:
    """Decides whether a worker may reap, given when it last reached Redis.

    During an outage leases run out although their workers may be fine. After a silence the
    gate stays shut for a moment, so that those workers can renew first. This only avoids
    needless repeats; correctness never depends on it.
    """

    def __init__(self, *, silence: float, hold: float, now: float) -> None:
        self._silence = silence
        self._hold = hold
        self._last_contact = now
        self._closed_until = now

    def contact(self, now: float) -> bool:
        """Record that Redis answered. Returns whether reaping is allowed now."""
        if now - self._last_contact > self._silence:
            self._closed_until = now + self._hold
        self._last_contact = now
        return now >= self._closed_until


class Worker:
    """Runs the tasks of one ``Forge``.

    concurrency:   jobs in progress at the same time
    lease:         seconds until a silent worker's jobs are given away; renewed at a third of it
    poll:          seconds between looks at an empty queue
    grace:         seconds running jobs get to finish after ``stop``
    cancel_grace:  seconds a cancelled handler gets to clean up
    keep:          number of completed jobs kept as history
    """

    def __init__(
        self,
        forge: Forge,
        *,
        concurrency: int = 10,
        lease: float = 30.0,
        poll: float = 0.2,
        grace: float = 20.0,
        cancel_grace: float = 5.0,
        keep: int = 1000,
    ) -> None:
        if concurrency < 1 or lease <= 0 or poll <= 0 or grace < 0 or keep < 0:
            raise ValueError("concurrency, lease and poll must be positive")
        self.forge = forge
        self.broker = forge.broker
        self.id = f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:6]}"
        self.concurrency = concurrency
        self.lease_ms = max(1, int(lease * 1000))
        self.renew_every = lease / 3
        self.poll = poll
        self.grace = grace
        self.cancel_grace = cancel_grace
        self.keep = keep
        self._active: set[asyncio.Task[None]] = set()
        self._slot_freed = asyncio.Event()
        self._stopping = asyncio.Event()
        self._abort = asyncio.Event()
        self._drained = asyncio.Event()

    def stop(self) -> None:
        """Take no more jobs, let the running ones finish, then return from ``run``."""
        self._stopping.set()

    async def run(self) -> bool:
        """Work until ``stop`` is called. True means every job was finished or handed back."""
        log(logging.INFO, "worker started", worker=self.id, concurrency=self.concurrency)
        async with asyncio.TaskGroup() as group:
            group.create_task(self._maintain())
            await self._claim()
            clean = await self._drain()
            self._drained.set()
        log(logging.INFO, "worker stopped", worker=self.id, clean=clean)
        return clean

    # Loops

    async def _claim(self) -> None:
        trouble = 0
        while not self._stopping.is_set():
            self._slot_freed.clear()
            free = self.concurrency - len(self._active)
            if free == 0:
                await _first(self._slot_freed, self._stopping)
                continue
            try:
                leases = await self.broker.claim(self.id, self.lease_ms, free)
                trouble = 0
            except RedisError as error:
                # A claim whose reply was lost leaves leased jobs nobody works on. They come
                # back when the lease expires.
                trouble += 1
                log(
                    logging.WARNING,
                    "claim failed",
                    worker=self.id,
                    error=f"{type(error).__name__}: {error}",
                )
                await _pause(self._stopping, min(5.0, 0.1 * 2 ** min(trouble, 6)))
                continue
            for lease in leases:
                task = asyncio.create_task(self._process(lease))
                self._active.add(task)
                task.add_done_callback(self._forget)
            if not leases:
                await _pause(self._stopping, self.poll * random.uniform(0.5, 1.0))

    def _forget(self, task: asyncio.Task[None]) -> None:
        self._active.discard(task)
        self._slot_freed.set()

    async def _maintain(self) -> None:
        """Every worker promotes due jobs and reaps expired leases. Both are atomic, so any
        number of workers can do it and there is no special process to keep alive."""
        gate = ReapGate(
            silence=max(self.renew_every, self.poll * 3),
            hold=self.renew_every * 1.5,
            now=time.monotonic(),
        )
        while not self._drained.is_set():
            try:
                await self.broker.promote()
                if gate.contact(time.monotonic()):
                    returned, buried = await self.broker.reap()
                    if returned or buried:
                        log(logging.WARNING, "leases expired", returned=returned, buried=buried)
            except RedisError as error:
                log(
                    logging.WARNING,
                    "maintenance failed",
                    worker=self.id,
                    error=f"{type(error).__name__}: {error}",
                )
            await _pause(self._drained, self.poll)

    async def _drain(self) -> bool:
        if self._active:
            await asyncio.wait(self._active, timeout=self.grace)
        self._abort.set()
        if self._active:
            await asyncio.wait(self._active, timeout=self.cancel_grace * 2)
        return not self._active

    # One job

    async def _process(self, lease: Lease) -> None:
        fields: dict[str, Any] = {
            "worker": self.id,
            "job": lease.job_id,
            "task": lease.name,
            "fence": lease.fence,
        }
        stop_renewing, lost = asyncio.Event(), asyncio.Event()
        renewer: asyncio.Task[None] | None = None
        try:
            # Confirm the lease before touching anything. The claim may have been slow.
            verdict = await self._until_answered(
                lambda: self.broker.extend(lease, self.lease_ms, starting=True)
            )
            if verdict is Verdict.STALE:
                log(logging.WARNING, "lease lost before start", **fields)
                return
            log(logging.INFO, "job started", **fields)
            renewer = asyncio.create_task(self._renew(lease, stop_renewing, lost))
            outcome = await self._execute(lease, lost)
            await self._report(lease, outcome, fields)
        except Exception:
            # A bug in the worker itself. Say nothing to Redis: the lease will expire.
            log(logging.ERROR, "worker error, job left to its lease", exc_info=True, **fields)
        finally:
            stop_renewing.set()
            if renewer is not None:
                await renewer

    async def _renew(self, lease: Lease, stop: asyncio.Event, lost: asyncio.Event) -> None:
        # Runs on the same event loop as the handler on purpose. If the loop is blocked, the
        # worker is not making progress and should not be able to claim otherwise.
        while not await _pause(stop, self.renew_every):
            try:
                if await self.broker.extend(lease, self.lease_ms) is Verdict.STALE:
                    lost.set()
                    return
            except RedisError as error:
                # Keep working: whether the job is still ours is decided by the fence.
                log(
                    logging.WARNING,
                    "renewal failed",
                    job=lease.job_id,
                    error=f"{type(error).__name__}: {error}",
                )

    async def _execute(self, lease: Lease, lost: asyncio.Event) -> _Outcome:
        task = self.forge.tasks.get(lease.name)
        if task is None:
            return _Failed(f"no handler registered for {lease.name!r}")
        try:
            payload = task.model.model_validate_json(lease.payload)
        except ValidationError as error:
            return _Failed(f"payload rejected: {error}", permanent=True)
        context = JobContext(lease=lease, broker=self.broker)
        handler = asyncio.create_task(_call(task.handler, context, payload))
        signals = [asyncio.create_task(event.wait()) for event in (lost, self._abort)]
        try:
            await asyncio.wait(
                {handler, *signals}, timeout=lease.timeout, return_when=asyncio.FIRST_COMPLETED
            )
            if handler.done():
                return _judge(handler, lease)
            # Decided before cancelling. A handler that swallows the cancellation and returns
            # normally has not finished its work, so its return value is not trusted.
            outcome: _Outcome
            if lost.is_set():
                outcome = _Abandoned("lease lost")
            elif self._abort.is_set():
                outcome = _Interrupted()
            else:
                outcome = _Failed(f"timed out after {lease.timeout:g} s")
            handler.cancel()
            await asyncio.wait({handler}, timeout=self.cancel_grace)
            if not handler.done():
                log(logging.ERROR, "handler ignores cancellation", job=lease.job_id)
                if isinstance(outcome, _Interrupted):
                    # Handing it back now would let two copies overlap. The process is about
                    # to exit; the lease keeps others away until then.
                    return _Abandoned("handler still running at shutdown")
            elif not handler.cancelled():
                handler.exception()  # mark as retrieved
            return outcome
        finally:
            for signal in signals:
                signal.cancel()
            if not handler.done():
                handler.cancel()

    async def _report(self, lease: Lease, outcome: _Outcome, fields: dict[str, Any]) -> None:
        match outcome:
            case _Done():
                event, level = "job completed", logging.INFO
                verdict = await self._until_answered(
                    lambda: self.broker.complete(lease, keep=self.keep)
                )
            case _Failed(reason=reason, permanent=permanent):
                event, level = "job failed", logging.WARNING
                fields = {**fields, "error": reason, "failures": lease.failures + 1}
                task = self.forge.tasks.get(lease.name)
                delay = task.backoff.delay(lease.failures + 1) if task else self.poll * 5
                verdict = await self._until_answered(
                    lambda: self.broker.fail(
                        lease, reason, delay_ms=int(delay * 1000), permanent=permanent
                    )
                )
            case _Interrupted():
                event, level = "job handed back", logging.INFO
                verdict = await self._until_answered(lambda: self.broker.handback(lease))
            case _Abandoned(reason=reason):
                log(logging.WARNING, "job abandoned", reason=reason, **fields)
                return
        if verdict is Verdict.STALE:
            log(logging.WARNING, "report refused, job has a new owner", tried=event, **fields)
        else:
            log(level, event, **fields)

    async def _until_answered(self, call: Callable[[], Awaitable[Verdict]]) -> Verdict:
        """Repeat a call until Redis answers it. The scripts recognise repeats, and a repeat
        that arrives after the lease was given away is refused, so this cannot do harm."""
        delay = 0.05
        while True:
            try:
                return await call()
            except RedisError as error:
                log(
                    logging.WARNING,
                    "redis unavailable",
                    worker=self.id,
                    error=f"{type(error).__name__}: {error}",
                )
                await asyncio.sleep(delay * random.uniform(0.5, 1.0))
                delay = min(delay * 2, 2.0)


async def _call(handler: Handler[Any], context: JobContext, payload: Any) -> None:
    await handler(context, payload)


def _judge(handler: asyncio.Task[None], lease: Lease) -> _Outcome:
    if handler.cancelled():
        return _Failed("handler cancelled itself")
    error = handler.exception()
    if error is None:
        return _Done()
    if isinstance(error, LeaseLost):
        return _Abandoned("lease lost")
    log(logging.DEBUG, "handler raised", job=lease.job_id, exc_info=error)
    reason = f"{type(error).__name__}: {error}"
    return _Failed(reason, permanent=isinstance(error, PermanentFailure))


async def _pause(event: asyncio.Event, seconds: float) -> bool:
    """Sleep, but wake as soon as the event is set. Returns whether it is set."""
    try:
        async with asyncio.timeout(seconds):
            await event.wait()
    except TimeoutError:
        pass
    return event.is_set()


async def _first(*events: asyncio.Event) -> None:
    waiters = [asyncio.create_task(event.wait()) for event in events]
    try:
        await asyncio.wait(waiters, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for waiter in waiters:
            waiter.cancel()
