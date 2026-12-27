# Design notes

## Problem

Run work in the background so that a killed worker never loses a job, and a worker that was only slow cannot overwrite the outcome of the one that replaced it.

## Approach

A job is always in Redis, never only in a worker's memory. A worker borrows it under a lease and a fencing token. Each change of state is one Lua script, and scripts that report on a job check the token first.

```mermaid
sequenceDiagram
    participant A as Worker A
    participant R as Redis
    participant B as Worker B
    A->>R: claim
    R-->>A: job 7, token 33, lease 30 s
    A->>R: extend (handler starts)
    Note over A: freezes
    Note over R: lease runs out
    B->>R: reap
    R->>R: job 7 back to ready
    B->>R: claim
    R-->>B: job 7, token 34
    Note over A: wakes up
    A->>R: complete(7, token 33)
    R-->>A: stale, nothing changed
    B->>R: complete(7, token 34)
    R-->>B: ok
```

## Data model

One queue is a set of keys under `jobforge:{queue}`.

| Key | Type | Holds |
|---|---|---|
| `job/<id>` | hash | payload, state, limits, counts, current token |
| `ready` | sorted set | jobs to run, by priority and then arrival |
| `scheduled`, `retrying` | sorted sets | jobs waiting, by due time |
| `leased` | sorted set | running jobs, by lease expiry |
| `dead`, `done` | sorted sets | given up; recent history |
| `unique/<key>` | string | the unfinished job that owns this key |
| `result/<key>` | string | stored results of `ctx.once`, with an expiry |

An unfinished job is in exactly one of `ready`, `scheduled`, `retrying`, `leased` and `dead`. The tests check this after every scenario, and `stats` reports accepted jobs that are in none of them as `unaccounted`.

## What happens when

| Event | Result |
|---|---|
| Worker killed | Lease runs out, job returns to its old place in the queue. |
| Worker frozen, then wakes | Its report is refused. The job runs a second time. |
| Handler raises or times out | Retry after exponential backoff with jitter, then dead. |
| Job kills its worker every time | Dead after `crash_limit` lost workers. |
| Worker asked to stop | Running jobs get `--grace` seconds. The rest are handed back at once, at no cost to them. |
| Reply to `enqueue` or `complete` lost | The client repeats the call and the script recognises it. |
| Reply to `claim` lost | The job waits for its lease to run out. Nothing is counted against it. |
| Redis away for a while | Handlers keep running and report when it is back. Reaping waits for renewals. |
| Redis restarts | As above. Writes that Redis had not yet saved are gone (see limits). |
| Redis full | New jobs are refused with an error. Accepted jobs can still finish. |

## Trade-offs

- **Safety over speed.** Three round trips per job: claim, confirm, complete. A queue that pops and forgets needs one.
- **At least once, stated openly.** See [IDEMPOTENCY.md](IDEMPOTENCY.md) for what handlers must do.
- **Strict priorities.** Easy to reason about. A steady flow of urgent jobs starves the rest.
- **Lease length.** Short means quick recovery, and more false alarms when a worker is slow. The default is 30 seconds.

## Limits

- "Accepted" is as durable as Redis is. With `appendfsync everysec` a Redis crash can lose the last second of jobs. Use `appendfsync always` to close that gap. Failover to a replica can lose recent writes too, because replication is asynchronous.
- Redis must run with `maxmemory-policy noeviction`. Eviction would delete jobs.
- Dead jobs are kept until replayed. Nothing trims them.
- Handlers must be `async` and stop when cancelled. One that blocks the event loop stops the renewals of every job in its process.
- A job id is remembered only while its job is in Redis. Completed jobs are trimmed after the newest 1,000 (`--keep`).

## At 100x the load

1. Batch the round trips: confirm and complete several jobs per call.
2. Replace polling with a wake-up signal, and let a few workers do the housekeeping.
3. Split a queue over several Redis nodes by job id. Order and unique keys would then hold per shard only.
4. Keep large payloads in object storage and queue a reference.
5. Beyond one Redis node's capacity for writes, a partitioned log such as Kafka is the better tool.
