# 3. Count crashes separately from failures

**Context.** A job may stop because its handler raised an error, or because its worker disappeared. If both use up the same retries, a job with `max_retries=0` is given up because of a deployment or a power cut. If crashes are never counted, a job that kills every worker it meets goes round forever.

**Decision.** Two budgets. `max_retries` counts errors and timeouts. `crash_limit` counts leases that ran out after the handler had started. The worker confirms the start with a separate call, so a claim whose reply was lost on the network is not blamed on the job.

**Alternatives.**
- *One counter.* Simpler to explain, wrong in both directions above.
- *No start confirmation.* Saves one round trip per job. Then a slow network could bury a job that never ran.

**Consequences.** One more round trip per job. Jobs that share a process with a crashing job are charged a crash too, because the queue cannot know which one was at fault. That is why the default limit is 5, and why dead jobs can be replayed.
