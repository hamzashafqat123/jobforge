"""``jobforge demo``: everything needed to watch the queue work, in one command."""

import asyncio
import os
import signal
import socket
import subprocess
import sys
import time
from datetime import timedelta

from jobforge.demo.supervisor import Supervisor, own_group, worker_command


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


def wait_for_port(port: int, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while True:
        try:
            socket.create_connection(("127.0.0.1", port), timeout=1).close()
            return
        except OSError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.1)


async def seed() -> None:
    from jobforge.demo.jobs import Note, crash_once, fail, forge, succeed

    if (await forge.broker.stats()).accepted == 0:
        for number in range(30):
            await succeed.enqueue(Note(number=number))
        for number in range(5):
            await succeed.enqueue(Note(number=number), delay=timedelta(seconds=20 + 10 * number))
        await fail.enqueue(Note())
        await crash_once.enqueue(Note())
    await forge.close()


def run_demo(port: int) -> int:
    try:
        import uvicorn
    except ImportError:
        raise SystemExit("the demo needs: pip install jobforge[dashboard,emulator]") from None

    # Uvicorn repeats the signal that stopped it. As KeyboardInterrupt it reaches the cleanup
    # below; the default action would end this process and leave its children running.
    for name in ("SIGTERM", "SIGBREAK"):
        if hasattr(signal, name):
            signal.signal(getattr(signal, name), signal.default_int_handler)

    emulator: subprocess.Popen[bytes] | None = None
    supervisor: Supervisor | None = None
    try:
        if "JOBFORGE_REDIS_URL" not in os.environ:
            redis_port = free_port()
            emulator = subprocess.Popen(
                [sys.executable, "-m", "jobforge", "dev-redis", "--port", str(redis_port)],
                **own_group(),
            )
            wait_for_port(redis_port)
            os.environ["JOBFORGE_REDIS_URL"] = f"redis://127.0.0.1:{redis_port}/0"
        asyncio.run(seed())
        supervisor = Supervisor(
            worker_command(
                "jobforge.demo.jobs:forge",
                "--concurrency", "3", "--lease", "4", "--grace", "5", "--log-level", "WARNING",
            ),
            count=2,
        )  # fmt: skip
        print(f"dashboard on http://127.0.0.1:{port}  (Ctrl+C to stop)", flush=True)
        uvicorn.run(
            "jobforge.dashboard.app:create_app",
            factory=True,
            host="127.0.0.1",
            port=port,
            log_level="warning",
        )
    except KeyboardInterrupt:
        pass
    finally:
        if supervisor is not None:
            supervisor.close()
        if emulator is not None:
            emulator.terminate()
            emulator.wait()
    return 0
