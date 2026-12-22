---
description: Share PostgreSQL sessions across asyncio tasks with gres.Pool, size and monitor the pool, and run behind PgBouncer transaction pooling.
---

# Pools and PgBouncer

`Pool` shares a bounded set of PostgreSQL sessions across concurrent tasks. It accepts every [`Connection`](connections.md) option except `sequential` and implements the same [`Executor`](../api/queries.md#gres.Executor) methods.

## Share sessions across tasks

```python
import asyncio
from gres import Pool, scalar


async def main() -> None:
    async with Pool(max_size=10) as pool:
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
                    'SELECT name FROM station WHERE id = $1',
                    (station,),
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
- Returning a session with an unfinished raw `BEGIN` rolls it back and raises `InterfaceError`.
- When `pool.connection()` exits successfully with an idle session, Gres resets it in the background. The session counts toward `max_size` during reset. If all sessions are busy or resetting, the waiter limit and checkout timeout still apply. A failed reset retires the session without raising at block exit.
- Direct single-operation calls such as `pool.fetch_one()` can also return before reset finishes. If the next operation has already checked out that session, waiting for reset counts against its operation timeout; a lost session reports `dispatch_state == 'not_sent'`.
- Gres cannot detect `PREPARE` inside a function or (before PostgreSQL 18) `search_path` modified via `set_config()`; run those on a dedicated connection or issue `DISCARD ALL` before release.

## Size the pool

Share one pool per event loop. In ASGI, open and close it in the application lifespan, not at import. Four workers with two loops each and `max_size=10` can open up to 80 sessions. Allow for overlapping workers during rolling restarts.

- `max_size` caps physical sessions per pool (including connecting, resetting, and closing). Keep the total below PostgreSQL's [`max_connections`](https://www.postgresql.org/docs/current/runtime-config-connection.html#GUC-MAX-CONNECTIONS) with headroom for admin and migrations.
- `max_waiters` caps the checkout queue; excess callers fail immediately with `PoolBusyError`.
- `min_size` sets the number of sessions the pool aims to keep open, including checked-out sessions. `max_idle` expires surplus idle sessions (`None` disables expiry).
- A pool bounds database sessions, not client CPU; see the [eight-process timings](../benchmarks.md#result-saturated) when sizing multi-worker deployments.

See the [`Pool` reference](../api/connections.md#gres.Pool) for defaults.

### Monitor the pool

`pool.stats` returns a [`PoolStats`](../api/connections.md#gres.PoolStats) snapshot without borrowing a session. During reset, an unclaimed session counts as `resetting`, not `idle`. Once claimed, it counts as `in_use`. After a cleanup timeout, closing sessions occupy slots until `aclose()` observes completion. See [Observability](observability.md) for OpenTelemetry metrics.

## PgBouncer transaction pooling

Keep the default `pool_mode='session'` for direct connections and session poolers. For [PgBouncer](https://www.pgbouncer.org/features.html) with `pool_mode = transaction` or a hosted transaction pooler, set `pool_mode='transaction'` on `Pool` or `Connection`:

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
