#!/usr/bin/env python3
"""Validate that every documentation page has one intentional navigation route."""

from __future__ import annotations

import argparse
import sys
from collections import Counter
from pathlib import Path
from typing import TYPE_CHECKING

import yaml

if TYPE_CHECKING:
    from collections.abc import Collection, Mapping, Sequence


class _ProperDocsLoader(yaml.SafeLoader):
    """YAML SafeLoader that ignores Material/ProperDocs Python tag constructors."""


_ProperDocsLoader.add_multi_constructor(
    'tag:yaml.org,2002:python/',
    lambda _loader, _suffix, _node: None,
)


def _nav_pages(node: object) -> list[str]:
    pages: list[str] = []
    if isinstance(node, str):
        pages.append(node)
    elif isinstance(node, list):
        for item in node:
            pages.extend(_nav_pages(item))
    elif isinstance(node, dict):
        for value in node.values():
            pages.extend(_nav_pages(value))
    return pages


def collect_nav_errors(
    docs_dir: Path,
    config_path: Path,
    *,
    allowed_unlisted: Mapping[str, str] | Collection[str] = (),
    expected_generated: Mapping[str, Collection[str]] | None = None,
) -> list[str]:
    """Return navigation consistency errors for *docs_dir* and *config_path*."""
    errors: list[str] = []
    if not config_path.is_file():
        return [f'{config_path}: configuration file does not exist']
    if not docs_dir.is_dir():
        return [f'{docs_dir}: documentation directory does not exist']

    config = yaml.load(
        config_path.read_text(encoding='utf-8'),
        Loader=_ProperDocsLoader,  # ruff: ignore[unsafe-yaml-load] — SafeLoader subclass ignores Python tags safely
    )
    if not isinstance(config, dict):
        return [f'{config_path}: configuration must be a YAML mapping']

    nav_list = _nav_pages(config.get('nav'))
    nav = set(nav_list)
    allowed = set(allowed_unlisted)

    duplicates = sorted(page for page, count in Counter(nav_list).items() if count > 1)
    if duplicates:
        errors.append(f'duplicate documentation pages in navigation: {duplicates}')

    orphans = sorted(
        relative
        for path in docs_dir.rglob('*.md')
        if (relative := path.relative_to(docs_dir).as_posix()) not in nav
        and relative not in allowed
    )
    stale = sorted(
        relative for relative in allowed if not (docs_dir / relative).is_file()
    )

    if orphans:
        errors.append(f'documentation pages absent from navigation: {orphans}')
    if stale:
        errors.append(f'stale allowed-unlisted documentation pages: {stale}')

    if expected_generated:
        for prefix, expected_paths in expected_generated.items():
            expected = set(expected_paths)
            actual = {page for page in nav if page.startswith(prefix)}
            if actual != expected:
                errors.append(
                    f'generated routes under {prefix!r} differ from navigation: '
                    f'missing={sorted(expected - actual)}, '
                    f'stale={sorted(actual - expected)}'
                )

    return errors


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        '--docs-dir',
        type=Path,
        default=Path('docs'),
        help='Documentation source directory (default: docs)',
    )
    parser.add_argument(
        '--config',
        type=Path,
        default=Path('properdocs.yml'),
        help='ProperDocs configuration file (default: properdocs.yml)',
    )
    parser.add_argument(
        '--allow-unlisted',
        action='append',
        default=[],
        metavar='PATH',
        help='Relative docs path intentionally omitted from nav (repeatable)',
    )
    args = parser.parse_args(argv)
    errors = collect_nav_errors(
        args.docs_dir,
        args.config,
        allowed_unlisted=args.allow_unlisted,
    )
    for error in errors:
        print(error, file=sys.stderr)
    print(f'TOTAL NAVIGATION FAILURES: {len(errors)}')
    return 1 if errors else 0


if __name__ == '__main__':
    raise SystemExit(main())
