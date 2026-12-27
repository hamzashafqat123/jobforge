import json
import os
import subprocess
import sys

from jobforge.broker import Broker
from tests.support import add


def run(redis_url: str, *args: str) -> subprocess.CompletedProcess[str]:
    env = os.environ | {"JOBFORGE_REDIS_URL": redis_url}
    return subprocess.run(
        [sys.executable, "-m", "jobforge", *args], env=env, capture_output=True, text=True
    )


async def test_stats_and_dead_commands(broker: Broker, redis_url: str) -> None:
    job = await add(broker, max_retries=0)
    (lease,) = await broker.claim("w", 60_000, 1)
    await broker.fail(lease, "boom\nsecond line")
    queue = ("--queue", broker.queue)

    stats = json.loads(run(redis_url, "stats", "--json", *queue).stdout)
    assert (stats["accepted"], stats["dead"], stats["unaccounted"]) == (1, 1, 0)
    assert "unaccounted" in run(redis_url, "stats", *queue).stdout

    listing = run(redis_url, "dead", "list", *queue).stdout
    assert job.job_id in listing
    assert "boom" in listing
    assert "second line" not in listing

    assert run(redis_url, "dead", "replay", *queue).returncode == 2
    assert run(redis_url, "dead", "replay", "nope", *queue).returncode == 1
    assert run(redis_url, "dead", "replay", "--all", *queue).returncode == 0
    assert (await broker.stats()).ready == 1
    assert "no dead jobs" in run(redis_url, "dead", "list", *queue).stdout


def test_unreachable_redis_gives_a_short_error() -> None:
    result = run("redis://127.0.0.1:1/0", "stats")
    assert result.returncode == 1
    assert "cannot reach Redis" in result.stderr
    assert "Traceback" not in result.stderr
