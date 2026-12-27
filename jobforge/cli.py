"""Command line: ``jobforge worker | stats | dead | demo | dev-redis``."""

import argparse
import asyncio
import importlib
import json
import logging
import os
import signal
import sys
from collections.abc import Sequence
from dataclasses import asdict

from redis.exceptions import RedisError

from jobforge.broker import Broker, connect
from jobforge.forge import Forge
from jobforge.logs import configure
from jobforge.worker import Worker

DEFAULT_URL = "redis://127.0.0.1:6379/0"


def redis_url() -> str:
    return os.environ.get("JOBFORGE_REDIS_URL", DEFAULT_URL)


def load_forge(path: str) -> Forge:
    """Import ``package.module:attribute``, looking in the current directory as well."""
    module, separator, attribute = path.partition(":")
    if not separator:
        raise SystemExit(f"--app must look like package.module:forge, got {path!r}")
    sys.path.insert(0, os.getcwd())
    forge = getattr(importlib.import_module(module), attribute, None)
    if not isinstance(forge, Forge):
        raise SystemExit(f"{path} is not a Forge")
    return forge


async def _worker(args: argparse.Namespace) -> int:
    forge = load_forge(args.app)
    worker = Worker(
        forge, concurrency=args.concurrency, lease=args.lease, grace=args.grace, keep=args.keep
    )
    loop = asyncio.get_running_loop()
    # signal.signal rather than loop.add_signal_handler, which Windows does not have.
    for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
        if hasattr(signal, name):
            signal.signal(getattr(signal, name), lambda *_: loop.call_soon_threadsafe(worker.stop))
    if await worker.run():
        await forge.close()
        return 0
    # A handler ignored its cancellation, or Redis never answered. Leave now and let the
    # leases run out; waiting for asyncio to clean up could take forever.
    logging.shutdown()
    os._exit(1)


async def _stats(args: argparse.Namespace) -> int:
    broker = Broker(connect(redis_url()), args.queue)
    try:
        stats = await broker.stats()
        if args.json:
            print(json.dumps({**asdict(stats), "unaccounted": stats.unaccounted}))
            return 0
        rows = {
            "ready": stats.ready,
            "scheduled": stats.scheduled,
            "retrying": stats.retrying,
            "running": stats.running,
            "dead": stats.dead,
            "completed": stats.completed,
            "accepted": stats.accepted,
            "unaccounted": stats.unaccounted,
            "last minute": stats.per_minute,
            "expired leases": stats.expired_leases,
            "fenced off": stats.fenced_off,
        }
        for label, value in rows.items():
            print(f"{label:<15}{value:>10}")
        return 0
    finally:
        await broker.redis.aclose()


async def _dead(args: argparse.Namespace) -> int:
    broker = Broker(connect(redis_url()), args.queue)
    try:
        if args.action == "list":
            jobs = await broker.dead(args.limit)
            for job in jobs:
                reason = job.error.splitlines()[0] if job.error else ""
                print(f"{job.job_id}  {job.name}  failures={job.failures}  "
                      f"crashes={job.crashes}  {reason}")  # fmt: skip
            if not jobs:
                print("no dead jobs")
            return 0
        if args.all:
            ids: list[str] = await broker.dead_ids()
        else:
            ids = args.ids
        if not ids and not args.all:
            print("give one or more job ids, or --all", file=sys.stderr)
            return 2
        refused = 0
        for job_id in ids:
            verdict = await broker.replay(job_id)
            refused += verdict != "ok"
            print(f"{job_id}  {verdict}")
        return 1 if refused else 0
    finally:
        await broker.redis.aclose()


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="jobforge", description="Crash-safe job queue. Set JOBFORGE_REDIS_URL to use Redis."
    )
    commands = parser.add_subparsers(dest="command", required=True)

    worker = commands.add_parser("worker", help="process jobs until interrupted")
    worker.add_argument("--app", required=True, help="where the Forge is, e.g. myapp.jobs:forge")
    worker.add_argument("--concurrency", type=int, default=10)
    worker.add_argument("--lease", type=float, default=30.0, help="seconds")
    worker.add_argument("--grace", type=float, default=20.0, help="seconds to finish on shutdown")
    worker.add_argument("--keep", type=int, default=1000, help="completed jobs kept as history")
    worker.add_argument("--log-level", default="INFO")

    stats = commands.add_parser("stats", help="show the queue")
    stats.add_argument("--json", action="store_true")

    dead = commands.add_parser("dead", help="inspect or replay dead jobs")
    actions = dead.add_subparsers(dest="action", required=True)
    listing = actions.add_parser("list")
    listing.add_argument("--limit", type=int, default=50)
    replay = actions.add_parser("replay")
    replay.add_argument("ids", nargs="*", metavar="job-id")
    replay.add_argument("--all", action="store_true")
    for command in (stats, listing, replay):
        command.add_argument("--queue", default=os.environ.get("JOBFORGE_QUEUE", "default"))

    demo = commands.add_parser("demo", help="dashboard and two workers, no setup needed")
    demo.add_argument("--port", type=int, default=8107)

    dev = commands.add_parser("dev-redis", help="run the in-memory Redis emulator")
    dev.add_argument("--port", type=int, default=6379)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if args.command == "demo":
        from jobforge.demo.launcher import run_demo

        return run_demo(args.port)
    if args.command == "dev-redis":
        from jobforge.devserver import serve

        return serve(args.port)
    if args.command == "worker":
        configure(args.log_level.upper())
        return asyncio.run(_worker(args))
    try:
        return asyncio.run(_stats(args) if args.command == "stats" else _dead(args))
    except RedisError as error:
        print(f"cannot reach Redis at {redis_url()}: {error}", file=sys.stderr)
        return 1
