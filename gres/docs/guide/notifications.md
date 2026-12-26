---
description: Receive PostgreSQL LISTEN/NOTIFY messages with Gres, pattern-match Notification values, and keep workers consistent across reconnects and overflow.
---

# LISTEN and NOTIFY

`listen()` on a `Connection` or `Pool` subscribes to one or more PostgreSQL channels and yields immutable [`Notification`](../api/queries.md#gres.Notification) values.

```{.python data-min-python="3.14"}
import asyncio
from gres import Notification, Pool


async def main() -> None:
    job_id = '42'
    async with Pool() as pool:
        async with pool.listen('jobs') as events:
            await pool.execute(t"SELECT pg_notify('jobs', {job_id})")
            match await anext(events):
                case Notification(channel='jobs', payload=job):
                    print('job', job)  # job 42


asyncio.run(main())
```

## Receive notifications

`pool.listen('jobs')` reserves a session for the block. The block starts only after `LISTEN` commits, so the listener receives notifications committed from then on. Each `Notification` exposes `channel`, `payload`, and the sender's backend `pid` and supports pattern matching and pickling.

- `pg_notify` takes a channel name and a text payload. PostgreSQL delivers the notification on commit.
- Listening requires `pool_mode='session'` (not [transaction pooling](pools.md#pgbouncer-transaction-pooling)).
- `buffer_bytes` caps the buffer for unread notifications (default 1 MiB). Overflow raises `NotificationOverflowError`.
- `operation_timeout` covers registration only. `timeout` limits the entire subscription and defaults to `None` (no deadline). On expiry, Gres retires the session and raises `gres.errors.TimeoutError` on read or, if no read reported it, on exit.

## Keep a worker consistent

Treat notifications as a signal to check for work. PostgreSQL does not replay missed notifications, so subscribe **before** scanning for pending jobs. A lost connection or buffer overflow closes the listener without reconnecting. Repeat both steps after either failure.

Start with an open pool. Supply a `process_pending` function that reads and claims pending jobs, independently of notifications:

```{.python .partial}
import asyncio
from gres import errors


async def worker() -> None:
    while True:
        try:
            async with pool.listen('jobs') as events:
                # Catch up on work committed before subscribing.
                await process_pending(pool)
                async for _ in events:
                    await process_pending(pool)
        except (errors.ConnectionError, errors.NotificationOverflowError):
            await asyncio.sleep(1)
```

Server diagnostics such as `RAISE NOTICE` go to the [`gres.notice` logger](observability.md#log-server-notices), not `listen()`.
