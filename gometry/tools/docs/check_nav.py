#!/usr/bin/env python3
"""Validate that every gometry documentation page has one intentional navigation route."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DOCS = ROOT / 'docs'
CONFIG = ROOT / 'properdocs.yml'

# Pages intentionally published outside the navigation belong here with a reason.
ALLOWED_UNLISTED: dict[str, str] = {}


def _shared_check_nav():
    shared = ROOT.parent / 'tools' / 'docs' / 'check_nav.py'
    spec = importlib.util.spec_from_file_location('_shared_docs_check_nav', shared)
    if spec is None or spec.loader is None:
        raise RuntimeError(f'could not load shared check_nav module at {shared}')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def collect_errors() -> list[str]:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from api_structure import generated_api_nav_paths

    authored_api = {
        path.relative_to(DOCS).as_posix()
        for path in (DOCS / 'api').rglob('*.md')
        if path.is_file()
    }
    return _shared_check_nav().collect_nav_errors(
        DOCS,
        CONFIG,
        allowed_unlisted=ALLOWED_UNLISTED,
        expected_generated={'api/': generated_api_nav_paths() | authored_api},
    )


def main() -> int:
    errors = collect_errors()
    for error in errors:
        print(error, file=sys.stderr)
    print(f'TOTAL NAVIGATION FAILURES: {len(errors)}')
    return 1 if errors else 0


if __name__ == '__main__':
    raise SystemExit(main())
