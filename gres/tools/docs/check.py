"""Check the call forms a developer sees in the generated Gres reference."""

import subprocess
import sys
from pathlib import Path

from bs4 import BeautifulSoup


def check_signatures(site: Path) -> None:
    pages = {
        name: BeautifulSoup(
            (site / 'api' / name / 'index.html').read_bytes(), 'html.parser'
        )
        for name in ('queries', 'connections')
    }

    def signature(name: str, *, awaited: bool = False) -> str:
        page = pages[
            'connections'
            if name.removeprefix('Sync').startswith(('Connection.', 'Pool.'))
            else 'queries'
        ]
        heading = page.find(id=f'gres.{name}')
        if heading is None or heading.parent is None:
            raise AssertionError(f'Missing reference entry: {name}')
        if bool(heading.select_one('.doc-label-async')) != awaited:
            raise AssertionError(f'Incorrect async label: {name}')
        forms = heading.parent.select(
            ':scope > .doc-signature pre, :scope > .doc-overloads pre'
        )
        if len(forms) != 1:
            raise AssertionError(
                f'Expected one call form for {name}, found {len(forms)}'
            )
        return ' '.join(forms[0].get_text().split())

    for prefix, manager in (
        ('', 'AbstractAsyncContextManager'),
        ('Sync', 'AbstractContextManager'),
    ):
        for method, result in [
            ('fetch_one', 'Row'),
            ('fetch_optional', 'Row | None'),
            ('fetch_all', 'list[Row]'),
        ]:
            for owner in ('Executor', 'PreparedStatement'):
                call = signature(f'{prefix}{owner}.{method}', awaited=not prefix)
                if not call.endswith(f' -> {result}') or '= INHERIT' not in call:
                    raise AssertionError(call)
                if owner == 'Executor' and 'row=dict' not in call:
                    raise AssertionError(call)

        for name in (
            'Executor.stream',
            'Executor.copy_out',
            'Executor.stream_arrow',
            'Connection.prepare',
            'Transaction.prepare',
            'Pool.connection',
        ):
            call = signature(prefix + name)
            if f' -> {manager}[' not in call:
                raise AssertionError(call)
    if signature('scalar') != 'scalar(target=object, /)':
        raise AssertionError('scalar takes one optional positional-only argument')


if __name__ == '__main__':
    subprocess.run(
        [
            sys.executable,
            '../tools/docs/check_site.py',
            'site',
            '--config',
            'properdocs.yml',
        ],
        check=True,
    )
    check_signatures(Path('site'))
