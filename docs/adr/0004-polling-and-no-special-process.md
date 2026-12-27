# 4. Workers poll, and every worker does the housekeeping

**Context.** Somebody has to notice new jobs, due jobs and expired leases.

**Decision.** An idle worker looks for jobs every 0.1 to 0.2 seconds. Every worker also promotes due jobs and reaps expired leases. Both are atomic scripts, so it does not matter how many workers run them at once.

A worker that could not reach Redis for a while waits before it reaps. Leases ran out during the outage although their workers may be healthy, and they get time to renew first.

**Alternatives.**
- *Blocking pop.* No idle traffic, but Redis cannot block inside a script. The job would be out of the queue before it has a lease, which is the gap this project exists to close.
- *A separate scheduler process.* Less duplicate work, and one more thing that can be down.

**Consequences.** An idle worker makes about 17 small script calls a second, and a job waits a moment even on an idle queue (measured in the README). With hundreds of workers the polling would need a wake-up signal.
