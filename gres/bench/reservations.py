"""An inventory service: update stock and persist a reservation on one pool checkout."""

import asyncio
from uuid import uuid4


async def prepare(driver, stack, opts, database, db, rows, tracked):
    # Each worker owns two ordinary WAL-logged tables; no schema resets on pooled backends.
    prefix = 'gres_bench.r_' + uuid4().hex
    stock, orders = prefix + '_stock', prefix + '_orders'
    await db.execute(
        f'CREATE TABLE {stock}(id int PRIMARY KEY, available int NOT NULL)'
    )
    stack.push_async_callback(db.execute, f'DROP TABLE {stock}')
    await db.execute(
        f'CREATE TABLE {orders}(id int REFERENCES {stock}, remaining int, PRIMARY KEY(id, remaining))'
    )
    stack.push_async_callback(db.execute, f'DROP TABLE {orders}')
    await db.execute(f'INSERT INTO {stock} SELECT i,100 FROM generate_series(1,128) i')
    update = f'UPDATE {stock} SET available=available-1 WHERE id=$1 AND available>0 RETURNING available'
    insert = f'INSERT INTO {orders} VALUES ($1,$2)'
    if driver == 'gres':
        from gres import Pool, scalar

        pool = await stack.enter_async_context(
            Pool(
                **opts,
                dbname=database,
                **(
                    {'pool_mode': 'transaction', 'auto_prepare': True}
                    if tracked
                    else {}
                ),
            )
        )
        remaining = scalar(int)

        async def reserve(i):
            async with pool.transaction() as tx:
                left = await tx.fetch_one(update, (i,), row=remaining)
                await tx.execute(insert, (i, left))
            return left

    elif driver == 'asyncpg':
        from asyncpg import create_pool

        pool = await stack.enter_async_context(create_pool(**opts, database=database))

        async def reserve(i):
            async with pool.acquire() as con, con.transaction():
                left = await con.fetchval(update, i)
                await con.execute(insert, i, left)
            return left

    else:
        from psycopg_pool import AsyncConnectionPool

        pool = await stack.enter_async_context(
            AsyncConnectionPool(kwargs={**opts, 'dbname': database}, open=False)
        )
        await pool.wait()
        update = update.replace('$1', '%s')
        insert = insert.replace('$1', '%s').replace('$2', '%s')

        async def reserve(i):
            async with pool.connection() as con:
                # Psycopg begins on first command; the pool connection context commits.
                cur = await con.execute(update, (i,))
                left = (await cur.fetchone())[0]
                await con.execute(insert, (i, left))
            return left

    async def run():
        async def client(offset):
            return [await reserve(i) for i in range(offset + 1, 129, 16)]

        return [
            v
            for group in await asyncio.gather(*(client(i) for i in range(16)))
            for v in group
        ]

    async def verify(iteration, returned):
        expected = 99 - iteration
        if returned != [expected] * 128:
            raise ValueError('incorrect returned inventory')
        totals = await rows(f'SELECT count(*),sum(available) FROM {stock}')
        orders_at_stock = await rows(
            f'SELECT count(*) FROM {orders} o JOIN {stock} s ON (s.id,s.available)=(o.id,o.remaining)'
        )
        count = await rows(f'SELECT count(*) FROM {orders}')
        if (
            totals != [(128, 128 * expected)]
            or orders_at_stock != [(128,)]
            or count != [(128 * (1 + iteration),)]
        ):
            raise ValueError('committed inventory and reservations disagree')

    return run, verify
