"""Concurrent application requests with one checkout and release per parameterized query."""

import asyncio


async def prepare(driver, stack, opts, database):
    size = {'min_size': 4, 'max_size': 4}
    if driver == 'gres':
        from gres import Pool, scalar

        pool = await stack.enter_async_context(Pool(**opts, dbname=database, **size))
        integer = scalar(int)

        async def read(key):
            return await pool.fetch_one('SELECT $1::integer', (key,), row=integer)

    elif driver == 'asyncpg':
        from asyncpg import create_pool

        pool = await stack.enter_async_context(
            create_pool(**opts, database=database, ssl=False, **size)
        )

        async def read(key):
            return await pool.fetchval('SELECT $1::integer', key)

    else:
        from psycopg_pool import AsyncConnectionPool

        pool = await stack.enter_async_context(
            AsyncConnectionPool(
                kwargs={**opts, 'dbname': database, 'autocommit': True},
                open=False,
                **size,
            )
        )
        await pool.wait()

        async def read(key):
            async with pool.connection() as db:
                async with db.cursor(binary=True) as cursor:
                    await cursor.execute('SELECT %s::integer', (key,))
                    record = await cursor.fetchone()
                return record[0]

    async def requests(i):
        return [await read(key) for key in range(i * 16, (i + 1) * 16)]

    async def run():
        return [
            v
            for group in await asyncio.gather(*(requests(i) for i in range(16)))
            for v in group
        ]

    return run, list(range(256))
