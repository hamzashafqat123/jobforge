"""Keeps N worker processes alive, the way systemd or Kubernetes would."""

import subprocess
import sys
import threading
import time
from typing import Any


def own_group() -> dict[str, Any]:
    """Popen options that put a child in its own process group, so that Ctrl+C in the terminal
    reaches only the parent, which then stops its children in order."""
    if sys.platform == "win32":
        return {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP}
    return {"start_new_session": True}


class Supervisor:
    def __init__(self, command: list[str], count: int, *, restart_after: float = 1.0) -> None:
        self._command = command
        self._restart_after = restart_after
        self._closing = threading.Event()
        self._processes = [self._spawn() for _ in range(count)]
        self._thread = threading.Thread(target=self._watch, daemon=True)
        self._thread.start()

    def _spawn(self) -> subprocess.Popen[bytes]:
        return subprocess.Popen(self._command, **own_group())

    def _watch(self) -> None:
        while not self._closing.wait(0.2):
            for index, process in enumerate(self._processes):
                if process.poll() is not None:
                    print(f"worker {process.pid} died, starting another", flush=True)
                    if self._closing.wait(self._restart_after):
                        return
                    self._processes[index] = self._spawn()

    def close(self, timeout: float = 15.0) -> None:
        self._closing.set()
        self._thread.join()
        for process in self._processes:
            if process.poll() is None:
                interrupt(process)
        deadline = time.monotonic() + timeout
        for process in self._processes:
            try:
                process.wait(max(0.1, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


def interrupt(process: subprocess.Popen[bytes]) -> None:
    """Ask a worker to shut down gracefully."""
    if sys.platform == "win32":
        import signal

        process.send_signal(signal.CTRL_BREAK_EVENT)
    else:
        process.terminate()


def worker_command(app: str, *extra: str) -> list[str]:
    return [sys.executable, "-m", "jobforge", "worker", "--app", app, *extra]
