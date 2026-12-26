"""Execute the Python examples published in the README and documentation site.

A complete example runs unchanged in a fresh database, with connection settings in the libpq
environment as the pages describe. Where every ``print`` carries a trailing ``# value`` comment,
standard output must reproduce those values in order. A Python fence marked ``.partial``
depends on the surrounding guide, so it is only compiled. ``data-min-python="X.Y"`` sets
the minimum interpreter version for either kind of example.
"""

from __future__ import annotations

import ast
import asyncio
import os
import re
import shlex
import subprocess
import sys
import textwrap
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
from gres import Identifier

if TYPE_CHECKING:
    from conftest import Postgres

ROOT = Path(__file__).resolve().parents[1]
PAGES = [ROOT / 'README.md', *sorted((ROOT / 'docs').rglob('*.md'))]
FENCE = re.compile(
    r'^(?P<indent>[ \t]*)```(python\b[^\n]*|\{\.python(?=[ \t}])[^}\n]*\}[ \t]*)\n'
    r'(.*?)^(?P=indent)```',
    re.MULTILINE | re.DOTALL,
)
PRINTED = re.compile(r'^\s*print\(.*\)\s+# (.+)$')


def _examples() -> list[tuple[str, str, dict[str, str]]]:
    found = []
    for page in PAGES:
        blocks = FENCE.findall(page.read_text(encoding='utf-8'))
        name = page.relative_to(ROOT).as_posix()
        for index, (indent, header, body) in enumerate(blocks, 1):
            if indent:  # Fences inside content tabs are indented with the tab.
                body = textwrap.dedent(body)
            tokens = shlex.split(header.strip().removeprefix('{').removesuffix('}'))
            attrs = {}
            for token in tokens[1:]:
                key, _, value = token.partition('=')
                attrs[key] = value
            found.append((f'{name}#{index}', body, attrs))
    return found


EXAMPLES = _examples()


def _example_param(name: str, body: str, attrs: dict[str, str]) -> pytest.ParameterSet:
    marks = []
    if (min_python := attrs.get('data-min-python')) is not None:
        major, minor = map(int, min_python.split('.'))
        marks.append(
            pytest.mark.skipif(
                sys.version_info < (major, minor),
                reason=f'example requires CPython {min_python} or later',
            )
        )
    return pytest.param(name, body, marks=marks, id=name)


PARTIAL = [
    _example_param(name, body, attrs)
    for name, body, attrs in EXAMPLES
    if '.partial' in attrs
]
COMPLETE = [
    _example_param(name, body, attrs)
    for name, body, attrs in EXAMPLES
    if '.partial' not in attrs
]


@pytest.mark.parametrize(('name', 'body'), PARTIAL)
def test_partial_example_compiles(name: str, body: str) -> None:
    compile(body, name, 'exec', flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT)


@pytest.mark.parametrize(('name', 'body'), COMPLETE)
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
