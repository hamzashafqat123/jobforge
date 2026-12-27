"""The one-command demo, started and stopped the way a visitor would."""

import json
import os
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request

from jobforge.demo.launcher import free_port
from jobforge.demo.supervisor import interrupt, own_group


def test_demo_starts_works_and_stops_cleanly() -> None:
    port = free_port()
    env = {k: v for k, v in os.environ.items() if k != "JOBFORGE_REDIS_URL"}
    process = subprocess.Popen(
        [sys.executable, "-m", "jobforge", "demo", "--port", str(port)],
        env=env,
        **own_group(),
    )
    try:
        deadline = time.monotonic() + 180
        completed = 0
        while completed < 5:
            assert time.monotonic() < deadline
            time.sleep(0.5)
            try:
                url = f"http://127.0.0.1:{port}/api/stats"
                with urllib.request.urlopen(url, timeout=5) as reply:
                    completed = json.load(reply)["completed"]
            except (urllib.error.URLError, TimeoutError):
                continue
        interrupt(process)
        assert process.wait(90) == 0
    finally:
        process.kill()
        process.wait()
    with socket.socket() as probe:
        assert probe.connect_ex(("127.0.0.1", port)) != 0
