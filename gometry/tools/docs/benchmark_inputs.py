"""Locate the publisher's benchmark summary and content-addressed evidence."""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SUMMARY = Path('benches/results/current/summary.md')
BUNDLES = Path('docs/assets/benchmark-runs')
_RUN_LINK = re.compile(
    r'\]\((?:\.\./)?assets/benchmark-runs/([0-9a-f]{64})/run\.json\)'
)
RECOVERY = (
    'Stage an approved matching summary and evidence directory, or publish an '
    'existing compatible release run with tools from this checkout. '
    'See tools/docs/README.md.'
)


def published_manifest(root: Path = ROOT) -> Path:
    """Locate the selected manifest and receipt index without reading the bundle."""
    summary = root / SUMMARY
    try:
        text = summary.read_text(encoding='utf-8')
    except (OSError, UnicodeError) as error:
        raise ValueError(f'cannot read benchmark summary {SUMMARY}: {error}') from error
    matches = _RUN_LINK.findall(text)
    if len(matches) != 1:
        raise ValueError(f'{SUMMARY} must select one content-addressed benchmark run')
    bundle = BUNDLES / matches[0]
    for relative in ('run.json', 'receipts/index.json'):
        if not (root / bundle / relative).is_file():
            raise ValueError(
                f'published benchmark evidence is missing: {bundle / relative}'
            )
    return root / bundle / 'run.json'


if __name__ == '__main__':
    try:
        published_manifest()
    except ValueError as error:
        raise SystemExit(f'{error}\n{RECOVERY}') from None
