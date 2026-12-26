---
description: Share PostgreSQL sessions across asyncio tasks or threads with Pool and SyncPool, configure and monitor sessions, and run behind PgBouncer.
---

# Pools and PgBouncer

`Pool` shares a bounded set of PostgreSQL sessions across concurrent tasks. It accepts every [`Connection`](connections.md) option except `sequential` and implements the same [`Executor`](../api/queries.md#gres.Executor) methods.

## Share sessions across tasks

```{.python data-min-python="3.14"}
import asyncio
from gres import Pool, scalar


async def main():
    async with Pool() as pool:
        await pool.execute(
            'CREATE TABLE station(id int PRIMARY KEY, name text NOT NULL)'
        )
        try:
            async with pool.transaction() as tx:
                await tx.execute_many(
                    'INSERT INTO station VALUES ($1, $2)',
                    [(1, 'Harbour'), (2, 'Airport')],
                )

            async def name(station: int) -> str:
                return await pool.fetch_one(
                    t'SELECT name FROM station WHERE id = {station}',
                    row=scalar(str),
                )

            async with asyncio.TaskGroup() as group:
                tasks = [group.create_task(name(i)) for i in (1, 2)]
            names = [task.result() for task in tasks]
            print(names)  # ['Harbour', 'Airport']
        finally:
            await pool.execute('DROP TABLE IF EXISTS station')


asyncio.run(main())
```

- **Direct calls** such as `pool.fetch_one()` borrow a session for one statement. The call's `timeout` includes checkout.
- **`async with pool.connection() as db`** keeps one session across statements, as required for `TEMP` tables and `prepare()`. Its `timeout` covers checkout only.
- **`async with pool.transaction() as tx`** holds one session until the block exits, even after an early `await tx.rollback()`.
- **Streams and listeners** hold their session until the `async with` block exits.

Entering `async with Pool() as pool` opens and authenticates `max(1, min_size)` sessions. If `open()` fails, Gres cleans up partial sessions and you can retry. After `aclose()`, the pool cannot reopen.

### Reset on return

Before the next borrower uses a session, Gres resets settings and role, drops temporary objects, removes listeners, closes cursors, releases session advisory locks, and clears explicit `PREPARE`/`prepare()` statements.

- Gres normally keeps its [automatically prepared statements](queries.md#prepared-statements). It runs [`DISCARD ALL`](https://www.postgresql.org/docs/current/sql-discard.html) instead if the borrower ran DDL, `SET`, `DO`, `CALL`, or `PREPARE`, hit an error, or left an explicit statement open.
- Returning a session with an unfinished raw `BEGIN` rolls it back and raises `InterfaceError` with `transaction_outcome == 'rolled_back'`. If reset fails, Gres discards the session and reports the reset error instead.
- When `pool.connection()` exits successfully with an idle session, Gres resets it in the background. The session counts toward `max_size` during reset. If all sessions are busy or resetting, the waiter limit and checkout timeout still apply. A failed reset retires the session without raising at block exit.
- Direct single-operation calls such as `pool.fetch_one()` can also return before reset finishes. If the next operation has already checked out that session, waiting for reset counts against its operation timeout; a lost session reports `dispatch_state == 'not_sent'`.
- Gres cannot detect `PREPARE` inside a function or (before PostgreSQL 18) `search_path` modified via `set_config()`; run those on a dedicated connection or issue `DISCARD ALL` before release.

## Share sessions across threads

[`SyncPool`][gres.SyncPool] takes the same pool options and follows the same sizing, reset, and PgBouncer rules. Use `with` instead of `async with` and `close()` instead of `aclose()`.

```{.python data-min-python="3.14"}
from concurrent.futures import ThreadPoolExecutor
from gres import SyncPool, scalar

with SyncPool(max_size=4) as pool:

    def double(number: int) -> int:
        return pool.fetch_one(t'SELECT {number}::int * 2', row=scalar(int))

    with ThreadPoolExecutor(max_workers=8) as workers:
        print(list(workers.map(double, [1, 2, 3])))  # [2, 4, 6]
```

## Shut down a pool

Finish work that needs the database before calling `await pool.aclose()` or `pool.close()`. Both reject new checkouts and close sessions even if a caller still holds a connection. A blocked query or listener can fail; closing the pool doesn't undo statements that already committed.

If cleanup takes longer than `cleanup_timeout`, Gres raises `TimeoutError`. The pool stays closed. Exit any stream or listener contexts that still hold a session, then call the same close method again to wait for the remaining cleanup.

## Set up each session

For ordinary startup settings, use `server_settings`. PostgreSQL receives them when the session opens, so they cost no extra round trip and [`RESET ALL`](https://www.postgresql.org/docs/current/sql-reset.html) returns to them.

Use `configure=` for setup that needs SQL, such as `SET ROLE`, `set_config(...)`, or `LOAD`. `Pool` takes an async function that receives a `Connection`; `SyncPool` takes a plain function that receives a `SyncConnection`:

```{.python .partial}
from gres import Connection, Pool, SyncConnection, SyncPool


async def use_reporting_role(db: Connection) -> None:
    await db.execute('SET ROLE reporting')


def use_reporting_role_sync(db: SyncConnection) -> None:
    db.execute('SET ROLE reporting')


pool = Pool(configure=use_reporting_role)
sync_pool = SyncPool(configure=use_reporting_role_sync)
```

- `Pool` runs the function on each new session and after each reset. `SyncPool` runs it once during `open()` to check the setup, then on every checkout in the borrowing thread. Sessions are reset on every return, so expect its statements to cost a round trip per borrow.
- The connection it receives is valid only during the call and cannot be opened or closed.
- Finish all operations, close streams and commit or roll back any transaction before returning. Leaving work active raises `InterfaceError` and retires the session.
- If the function fails, the session is retired. The caller waiting for that session receives the error; when `Pool` fails while resetting a returned session in the background, it logs a warning instead.
- `configure=` with `pool_mode='transaction'` raises `ConfigurationError`, because session settings do not follow a transaction pooler's backends.

## Size the pool

Share one `Pool` per event loop, or one `SyncPool` across threads in a process. In ASGI, open and close it in the application lifespan, not at import. Four workers with two loops each and `max_size=10` can open up to 80 sessions. Allow for overlapping workers during rolling restarts.

- `max_size` caps physical sessions per pool (including connecting, resetting, and closing). Keep the total below PostgreSQL's [`max_connections`](https://www.postgresql.org/docs/current/runtime-config-connection.html#GUC-MAX-CONNECTIONS) with headroom for admin and migrations.
- `max_waiters` caps the checkout queue; excess callers fail immediately with `PoolBusyError`.
- `min_size` sets the number of sessions the pool aims to keep open, including checked-out sessions. `max_idle` expires surplus idle sessions (`None` disables expiry).
- A pool bounds database sessions, not client CPU; see the [eight-process timings](../benchmarks.md#result-saturated) when sizing multi-worker deployments.

See [`Pool`][gres.Pool] and [`SyncPool`][gres.SyncPool] for defaults.

### Monitor the pool

`pool.is_open`, `pool.closed`, `pool.min_size`, and `pool.max_size` report the pool's state and configured bounds. `pool.stats` returns a [`PoolStats`](../api/connections.md#gres.PoolStats) snapshot without borrowing a session. During reset, an unclaimed session counts as `resetting`, not `idle`. Once claimed, it counts as `in_use`. After a cleanup timeout, closing sessions occupy slots until `aclose()` observes completion. See [Observability](observability.md) for OpenTelemetry metrics.

## PgBouncer transaction pooling

Keep the default `pool_mode='session'` for direct connections and session poolers. For [PgBouncer](https://www.pgbouncer.org/features.html) with `pool_mode = transaction` or a hosted transaction pooler, set `pool_mode='transaction'` on the pool or connection.

Replace the host name with the address of your PgBouncer instance:

```{.python .partial}
from gres import Pool

pool = Pool(
    'postgresql://api@pgbouncer.internal:6432/inventory',
    pool_mode='transaction',
)
```

- A checked-out session is a proxy connection, not a pinned PostgreSQL backend. Use `transaction()` for backend affinity and `SET LOCAL` for transaction-scoped settings.
- On return, Gres rolls back any unfinished transaction without sending `DISCARD ALL`.
- [`LISTEN`](notifications.md) requires `pool_mode='session'`.
- Behind a pooler that drops connections on PostgreSQL protocol 3.2 startup packets, set `max_protocol_version='3.0'` (see [Lifecycle and timeouts](connections.md#lifecycle-and-timeouts)).

### Prepared statements behind a transaction pooler

- By default, Gres creates no named statements in transaction mode. Outside a transaction, repeated `execute()` calls can reuse built-in parameter types locally. Fetches verify result columns against the backend.
- Pass `auto_prepare=True` only when every pooler endpoint tracks protocol-level prepared statements (`max_prepared_statements > 0`). Without tracking, backend reassignment will fail the query without replay. Tracking does not make SQL `PREPARE` or session settings portable.
- For fresh parameter inference on every call, set `auto_prepare=False` (or pass `prepare=False` per call). After schema changes, call [`invalidate_types()`](types.md#refresh-type-metadata-after-a-migration) and follow PgBouncer's [`max_prepared_statements` guidance](https://www.pgbouncer.org/config.html#max_prepared_statements).
