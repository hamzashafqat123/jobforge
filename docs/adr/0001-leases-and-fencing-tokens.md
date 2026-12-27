# 1. Leases with fencing tokens

**Context.** A worker can die, or merely freeze, while it holds a job. From the outside the two look the same. If the queue waits forever, a dead worker loses the job. If it gives the job away, a frozen worker may wake up and report on work that is no longer its own.

**Decision.** A worker holds a job under a lease that it renews every third of its length. When the lease runs out, any worker may put the job back. Each claim hands out a new token, always larger than the last, and every report must carry it. The Lua scripts refuse a report whose token is not the current one.

The token is `max(last + 1, Redis clock in microseconds)`. In normal operation the `+ 1` alone makes it rise. Following the clock keeps it rising after Redis restarts without its last second of writes. The one case this does not cover is a restart that loses writes while the server's clock is also set back.

**Alternatives.**
- *Pop the job, then run it.* Simplest and fastest, and a crash loses the job.
- *A lease without a token.* The worker checks the time before it reports. It can still freeze between the check and the report.
- *A plain counter as token.* It can repeat a number after a restart from an older copy of the data. That would mislead an outside store which has already seen the number.

**Consequences.** Delivery is at least once: a job whose worker froze runs twice. The queue's own records are protected. The outside world is protected only if the handler uses the token or an idempotency key.
