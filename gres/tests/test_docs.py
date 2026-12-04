"""Execute the Python examples published in the README and documentation site.

A complete example runs unchanged in a fresh database, with connection settings in the libpq
environment as the pages describe. Where every ``print`` carries a trailing ``# value`` comment,
standard output must reproduce those values in order. A block opening with ``# Partial:``
depends on context stated in that comment, so it is only compiled, on the interpreters its
``CPython X.Y or later`` clause admits.
"""

from __future__ import annotations

import ast
import asyncio
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
from gres import Identifier

if TYPE_CHECKING:
    from conftest import Postgres

ROOT = Path(__file__).resolve().parents[1]
PAGES = [ROOT / 'README.md', *sorted((ROOT / 'docs').rglob('*.md'))]
FENCE = re.compile(r'^```python[^\n]*\n(.*?)^```', re.MULTILINE | re.DOTALL)
PRINTED = re.compile(r'^\s*print\(.*\)\s+# (.+)$')
MINIMUM = re.compile(r'^# Partial: CPython (\d+)\.(\d+) or later')


def _examples() -> list[tuple[str, str]]:
    found = []
    for page in PAGES:
        blocks = FENCE.findall(page.read_text(encoding='utf-8'))
        name = page.relative_to(ROOT).as_posix()
        found += [(f'{name}#{index}', body) for index, body in enumerate(blocks, 1)]
    return found


EXAMPLES = _examples()
PARTIAL = [(name, body) for name, body in EXAMPLES if body.startswith('# Partial:')]
COMPLETE = [
    (name, body) for name, body in EXAMPLES if not body.startswith('# Partial:')
]


@pytest.mark.parametrize(('name', 'body'), PARTIAL, ids=[name for name, _ in PARTIAL])
def test_partial_example_compiles(name: str, body: str) -> None:
    if (minimum := MINIMUM.match(body)) and sys.version_info < (
        int(minimum[1]),
        int(minimum[2]),
    ):
        pytest.skip(f'example requires CPython {minimum[1]}.{minimum[2]} or later')
    compile(body, name, 'exec', flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT)


@pytest.mark.parametrize(('name', 'body'), COMPLETE, ids=[name for name, _ in COMPLETE])
def test_complete_example_runs(postgres: Postgres, name: str, body: str) -> None:
    database = 'docs_' + re.sub(r'\W', '_', name).lower()

    async def create(extensions: bool) -> None:
        async with postgres.connect() as admin:
            await admin.execute(
                'DROP DATABASE IF EXISTS $db WITH (FORCE)', {'db': Identifier(database)}
            )
            await admin.execute('CREATE DATABASE $db', {'db': Identifier(database)})
        if extensions:
            async with postgres.connect(dbname=database) as db:
                await db.execute('CREATE EXTENSION postgis')

    async def drop() -> None:
        async with postgres.connect() as admin:
            await admin.execute(
                'DROP DATABASE IF EXISTS $db WITH (FORCE)', {'db': Identifier(database)}
            )

    asyncio.run(create(extensions='ST_' in body))
    try:
        result = subprocess.run(
            [sys.executable, '-c', body],
            env={
                **os.environ,
                'PGHOST': postgres.host,
                'PGPORT': str(postgres.port),
                'PGUSER': 'gres_test',
                'PGPASSWORD': postgres.password,
                'PGDATABASE': database,
                'PGSSLROOTCERT': str(postgres.cert),
            },
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
    finally:
        asyncio.run(drop())
    assert result.returncode == 0, result.stderr
    prints = [line for line in body.splitlines() if re.match(r'^\s*print\(', line)]
    expected = [match[1] for line in prints if (match := PRINTED.match(line))]
    if expected:
        # A block documents all of its output or none of it; a print split
        # across lines must not silently drop the comparison.
        assert len(expected) == len(prints), 'every print needs a # value comment'
        assert result.stdout.splitlines() == expected
