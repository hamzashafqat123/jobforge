# Handlers with side effects

JobForge delivers **at least once**. A handler can run again after it has already done its work: when the worker dies before it reports, when it freezes past its lease, or when a later line in the same handler raises. No queue can prevent this for an effect outside its own database.

What the queue guarantees is narrower: the job is *recorded* as completed once, by the worker that currently holds it.

## Calling another service

```python
@forge.task("invoice.charge", max_retries=8)
async def charge(ctx: JobContext, invoice: Invoice) -> None:
    key = f"charge-{invoice.id}"

    async def call_provider() -> dict[str, str]:
        reply = await http.post(
            "https://payments.example/charges",
            json={"amount": invoice.amount},
            headers={"Idempotency-Key": key},  # the provider's own protection
        )
        reply.raise_for_status()
        return {"charge_id": reply.json()["id"]}

    receipt = await ctx.once(key, call_provider)
    await save_receipt(invoice.id, receipt["charge_id"])
```

`ctx.once(key, effect)` returns the stored result if there is one. Otherwise it checks that this worker still holds the job, runs the effect and stores the result for seven days (`ttl=`).

| What goes wrong | What happens |
|---|---|
| `save_receipt` raises, the job is retried | The stored result is used. No second call. |
| Worker lost its job before the call | `LeaseLost` is raised. No call. |
| Worker dies after the call, before the result is stored | **The call is made again.** Only the provider can recognise it, by the same key. |
| Worker freezes during the call and another takes over | **Both may call.** Again the provider's key decides. The first stored result wins. |

So `once` avoids most repeats and keeps the result at hand. The key sent to the provider is what makes it safe. Three rules follow:

- Build the key from the business event (`invoice.id`). A random key, or one that contains `ctx.fence`, is new on every attempt and protects nothing.
- Keep `ttl` longer than the job could possibly stay in the queue, dead time and replay included.
- One effect per key. Keys are shared by all tasks of a queue.

## Writing to your own database

Do not use `once` here. Put a marker in the same transaction as the work:

```sql
BEGIN;
INSERT INTO processed_jobs (job_id) VALUES (:job_id);  -- primary key; a repeat fails here
UPDATE accounts SET balance = balance - :amount WHERE id = :account;
COMMIT;
```

Both happen or neither does, which is stronger than anything a queue can offer.

## Overwriting a file or a row

Here a repeat is harmless, but an *old* worker must not overwrite the result of a newer one. Store the token with the data and refuse a smaller one:

```sql
UPDATE reports SET body = :body, fence = :fence
WHERE id = :id AND fence <= :fence;   -- :fence is ctx.fence
```
