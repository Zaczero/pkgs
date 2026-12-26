"""The interface report must not compare partial runs or unequal work."""

import json
import subprocess
import sys
from pathlib import Path


def test_report_requires_matched_blocks(tmp_path: Path) -> None:
    script = Path(__file__).resolve().parents[1] / 'bench' / 'interfaces.py'
    label = 'pool-scale/threads=1'
    environment = {
        'server': 'PostgreSQL 18',
        'port': '5432',
        'server_started': '123',
        'python': sys.version,
        'gil': True,
    }
    plan = {
        'case': 'pool-scale',
        'drivers': ['gres-sync', 'psycopg-sync'],
        'blocks': 1,
        'items': 2000,
    }
    (tmp_path / 'manifest.json').write_text(
        json.dumps({**environment, 'cases': {label: plan}})
    )

    def report(*samples: tuple[str, int]) -> subprocess.CompletedProcess[str]:
        with (tmp_path / 'samples.jsonl').open('w') as stream:
            for driver, items in samples:
                record = {
                    **environment,
                    'case': 'pool-scale',
                    'label': label,
                    'block': 0,
                    'driver': driver,
                    'module': driver,
                    'version': '1.0',
                    'native_sha256': 'a' * 64,
                    'items': items,
                    'elapsed_ns': [50000, 30000, 40000],
                    'load': 1.0,
                }
                print(json.dumps(record), file=stream)
        return subprocess.run(
            [sys.executable, '-Es', script, 'report', tmp_path],
            text=True,
            capture_output=True,
            check=False,
        )

    gres = ('gres-sync', 2000)
    valid = report(gres, ('psycopg-sync', 2000))
    assert valid.returncode == 0, valid.stderr
    assert 'psycopg-sync' in valid.stdout
    reordered = report(('psycopg-sync', 2000), gres)
    assert reordered.returncode != 0 and 'reordered sample' in reordered.stderr
    missing = report(gres)
    assert missing.returncode != 0 and 'incomplete collection' in missing.stderr
    unequal = report(gres, ('psycopg-sync', 1000))
    assert unequal.returncode != 0 and 'unmatched work' in unequal.stderr
