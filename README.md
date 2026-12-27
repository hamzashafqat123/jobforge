# JobForge

A background job queue on Redis for Python and asyncio that does not lose jobs when workers die.

[![CI](https://github.com/hamzashafqat123/jobforge/actions/workflows/ci.yml/badge.svg)](https://github.com/hamzashafqat123/jobforge/actions/workflows/ci.yml) [![License: MIT](https://img.shields.io/badge/License-MIT-0e4f4a.svg)](LICENSE)

![JobForge dashboard](docs/screenshot.jpg)

Author: Hamza Shafqat · https://hamza-shafqat.pages.dev

This is a reference implementation, written to show how such a queue works and to prove that it does. It has not been used in production.

**The guarantee:** no accepted job is lost when workers are killed, and a worker that lost a job can never complete it once it was given to another.

## What it does

- Runs typed jobs in the background: now, after a delay or at a set time, with ten priorities.
- Retries failed jobs with exponential backoff and jitter, stops them at a timeout, and keeps the hopeless ones in a dead list from which they can be replayed.
- Survives crashes. A worker holds a job under a lease, and when the lease runs out another worker takes over.
- Keeps unique jobs unique until they end, without a time limit that could run out too early.
- Comes with a worker process, a command line and a small dashboard.

```python
forge = Forge("redis://127.0.0.1:6379/0")


class Welcome(BaseModel):
    user_id: int


@forge.task("mail.welcome", max_retries=5, timeout=30)
async def send_welcome(ctx: JobContext, job: Welcome) -> None: ...


await send_welcome.enqueue(Welcome(user_id=7), delay=timedelta(minutes=5), unique_key="welcome-7")
```

## Why it's interesting

- **Fencing tokens.** A frozen worker looks exactly like a dead one until it wakes up and reports. Every claim carries a higher token than the last, and Redis refuses reports with an old one.
- **No halfway states.** Every change of state is one Lua script, timed by the Redis clock. The core is [`jobforge/lua/`](jobforge/lua): start with [`_common.lua`](jobforge/lua/_common.lua), then `claim.lua`, `complete.lua` and `reap.lua`.
- **Crashes are not failures.** A lost worker does not use up a job's retries. A job that keeps killing workers is still stopped, by a limit of its own.
- **Lost replies are handled.** If the network drops the answer to `enqueue` or `complete`, repeating the call is recognised and counted once.
- **Exact about its limits.** Delivery is at least once, never "exactly once". [docs/IDEMPOTENCY.md](docs/IDEMPOTENCY.md) shows what a handler that charges a card has to do.

## Architecture

```mermaid
flowchart LR
    client[Your app] -->|enqueue| ready
    client -->|delay, run_at| scheduled
    subgraph Redis
        scheduled -->|promote| ready
        ready -->|"claim: lease + token"| leased
        leased -->|complete| done
        leased -->|fail| retrying
        retrying -->|promote| ready
        leased -->|lease ran out: reap| ready
        leased -->|no attempts left| dead
        dead -->|replay| ready
    end
    leased <-->|run, renew, report| workers[Worker processes]
```

Workers are identical and hold nothing that matters. Each one claims jobs, renews its leases, promotes jobs that are due and reaps leases that ran out. There is no scheduler or leader to keep alive.

[docs/DESIGN.md](docs/DESIGN.md) has the data model, a sequence diagram, every failure case and the limits. The decisions are in [docs/adr](docs/adr).

## How I know it works

`tests/test_kill_workers.py` starts three real worker processes on at least 300 jobs and kills one at a random moment, twelve times. Some jobs also freeze their worker for twice the lease and then carry on. Afterwards it checks every job:

- It ended as completed or dead, whichever is right for it, and is in exactly one place.
- The token that completed it is the last one it was started under, taken from a journal the handlers write themselves.

A test that passes proves little until it has been seen to fail, so I broke the mechanisms one at a time (on Redis 6.2):

| Broken on purpose | Result |
|---|---|
| `complete.lua` accepts any token | Kill test fails: jobs were completed and still in the queue, so 300 accepted jobs added up to 316. Four direct tests fail too. |
| Reaper does nothing | Kill test fails: 18 jobs stay "running" for ever. |
| `claim.lua` takes the job without recording a lease | The kill test catches this only by luck: it failed once (3 jobs gone) and passed once, because the worker's next call adds the lease within moments. Two direct tests, one of them with a lost reply, fail every time. |
| Leases are never renewed | The long-job test fails. |
| Reaping starts at once after an outage | The test of that waiting rule fails. |
| A claim that never started counts as a crash | The lost-reply test fails: the job is buried without having run. |
| Token from a plain counter | The lost-counter test fails: a token is handed out twice. |

The kill test ran ten times in a row on real Redis 6.2 and ten times on the emulator, on Windows, without a failure. In each of these runs, 75 to 102 of the 300 jobs ran more than once, and 12 to 35 reports from stale workers were refused.

No test depends on the machine being fast. The whole suite also passed while the test process was frozen for up to 0.8 seconds at a time with every CPU core busy, and it passed on Linux (Ubuntu under WSL, Python 3.14), where workers are stopped with SIGTERM and SIGKILL.

### Which Redis the tests used

| Where | Server | Notes |
|---|---|---|
| Local, default | **Emulator** (fakeredis) | In memory. Runs scripts one at a time, as Redis does. Skips the two tests that need a real server: full memory and restart. |
| Local, also | Real Redis 6.2.14 under WSL | Everything, including a restart of the server in the middle of the work. |
| GitHub Actions | Real `redis:7` | Everything, then again with artificial stalls, nine more kill tests, and the emulator run. |

## Performance

Handlers that do nothing, one process for client and worker, 5,000 jobs, 20 at a time, three runs:

| | Run 1 | Run 2 | Run 3 |
|---|---|---|---|
| Enqueue | 2,643 jobs/s | 3,247 jobs/s | 3,420 jobs/s |
| Process | 1,274 jobs/s | 1,390 jobs/s | 1,322 jobs/s |
| Wait on an idle queue, median | 70 ms | 70 ms | 70 ms |
| Wait on an idle queue, 95th percentile | 151 ms | 171 ms | 171 ms |

Expect these to vary: earlier runs the same day processed only 676 to 781 jobs/s. Other builds were running then, which is the likely reason, but I did not check it.

Measured on a Windows laptop (i5-8250U, 4 cores and 8 threads, 8 GB of RAM), with Redis 6.2.14 under WSL on the same machine:

```
python benchmarks\throughput.py --url redis://127.0.0.1:6399/0
```

Each job costs three round trips to Redis, and safety was chosen over speed. The waiting time comes from polling.

## Tech stack

Python 3.12, asyncio, Redis with Lua, Pydantic, FastAPI for the dashboard. Tests with pytest, checks with Ruff and mypy (strict).

## API overview

The dashboard serves these, with interactive documentation at `/docs`. Errors are `application/problem+json`. There is no login, so keep it on a private network.

| Method | Path | Purpose |
|---|---|---|
| GET | `/` | Dashboard |
| GET | `/api/stats` | Jobs per state, totals, recent throughput |
| GET | `/api/events` | The last state changes, with tokens |
| POST | `/api/jobs` | Add demo jobs that succeed, fail or crash their worker |
| GET | `/api/dead` | Dead jobs |
| POST | `/api/dead/{job_id}/replay` | Give a dead job a fresh start |
| GET | `/api/health` | Whether Redis answers |

## Run locally

Needs Python 3.12 and nothing else. In PowerShell:

```powershell
py -3.12 -m venv .venv
.venv\Scripts\Activate.ps1
pip install -e ".[dev]"
jobforge demo
```

Open http://127.0.0.1:8107. The command starts the emulator, two workers, a supervisor that restarts them, and the dashboard with some jobs in it. Set `JOBFORGE_REDIS_URL` first to use a Redis of your own.

The other commands need a Redis to talk to. Without one, run `jobforge dev-redis` in a second terminal.

```powershell
jobforge worker --app jobforge.demo.jobs:forge
jobforge stats
jobforge dead list
jobforge dead replay --all
```

## Run tests

```powershell
pytest
ruff check .
mypy
```

To test against a real server, set `JOBFORGE_TEST_REDIS_URL`. `JOBFORGE_TEST_STALLS=1` freezes the test process again and again, as an overloaded machine would.

## Run with Docker

```
docker compose up --build
```

Starts Redis 7 with its append-only file on, two workers and the dashboard on http://127.0.0.1:8107.

## Project structure

```
jobforge/
├── lua/             the state machine: one script per state change
├── broker.py        calls the scripts, converts types
├── forge.py         public API: tasks, enqueue, job context, ctx.once
├── worker.py        claims, renews, runs, reports, shuts down
├── backoff.py       retry delays
├── cli.py           worker, stats, dead, demo, dev-redis
├── dashboard/       FastAPI app and page
├── demo/            demo tasks, supervisor, one-command launcher
└── devserver.py     Redis emulator for development
tests/               kill test, races, network faults, state machine, worker
benchmarks/          throughput.py
docs/                DESIGN.md, IDEMPOTENCY.md, adr/
```

## Known limits

- "Accepted" is only as durable as Redis. With the usual `appendfsync everysec`, a crash of Redis itself can lose the last second.
- Redis must not evict keys (`maxmemory-policy noeviction`).
- A job that crashes its worker also costs its neighbours in that process a crash.
- Handlers must be async and stop when cancelled.
- Tried on a single Redis node only, not on Redis Cluster or with failover.

## What I'd add next

- A wake-up signal in place of polling.
- Metrics for Prometheus.
- A limit on how long dead jobs are kept, with an export before they go.
- Recurring jobs.

## Prior art

I read these for the problems they describe, then designed my own scripts, keys and structure. No code was copied or translated.

- [hibiken/asynq](https://github.com/hibiken/asynq): its README, wiki and open issues served as a checklist. Reports there about [clocks that disagree](https://github.com/hibiken/asynq/issues/1198), [lost replies](https://github.com/hibiken/asynq/issues/1209), [crashes that use up retries](https://github.com/hibiken/asynq/issues/1015), [unique locks left behind](https://github.com/hibiken/asynq/issues/1211) and [trimmed jobs that leak memory](https://github.com/hibiken/asynq/issues/730) each became a design rule and a test here. Where asynq gives a unique lock a time limit, JobForge ties it to the job that owns it.
- [Sidekiq: Reliability](https://github.com/sidekiq/sidekiq/wiki/Reliability): why taking a job off the list before running it loses work, and why a job that keeps killing its process has to be set aside.
- Martin Kleppmann, [How to do distributed locking](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html): why a lease alone is not safe, and why the store has to check the token.
