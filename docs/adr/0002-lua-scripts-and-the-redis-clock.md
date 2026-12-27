# 2. One Lua script per state change, timed by Redis

**Context.** Moving a job touches a sorted set, the job's hash, counters and sometimes a unique key. A client that dies between two commands would leave a job in two places, or in none.

**Decision.** Each state change is one Lua script. Redis runs a script without interruption, so there is no halfway state to repair. Scripts read the time with `TIME`; no worker's clock is used for leases or due times.

**Alternatives.**
- *`MULTI`/`EXEC` with `WATCH`.* Also atomic, but needs a retry loop under contention, and the decision logic ends up in the client.
- *Worker clocks.* One command cheaper. Two machines that disagree by more than a lease would keep stealing each other's jobs.

**Consequences.** The rules live in twelve short Lua files plus a shared one, and can be tested without a worker. Lua has no types, so the tests matter more. Scripts derive key names from one root key. All keys of a queue share a hash tag and so one cluster slot, but Redis asks scripts to declare every key, and this design does not. It has only been run on a single Redis node.
