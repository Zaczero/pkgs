"""Check the native workflow handoff without building or running any archive."""

import hashlib
import json
import os
import subprocess
import sys
import tempfile
import unittest
from contextlib import chdir
from pathlib import Path
from unittest.mock import patch

import collect_release
from release_name import ARCHIVES, RELEASE, VERSION

SHA = 'a' * 40


class CollectRelease(unittest.TestCase):
    def test_archive_names_include_host(self):
        for host, archive in ARCHIVES.items():
            extension = 'zip' if host.startswith('windows-') else 'tar.xz'
            self.assertEqual(archive, f'{RELEASE}-{host}.{extension}')

    def setUp(self):
        self.enterContext(chdir(self.enterContext(tempfile.TemporaryDirectory())))
        self.enterContext(
            patch.dict(
                os.environ,
                GITHUB_EVENT_NAME='push',
                GITHUB_REF=f'refs/tags/{RELEASE}',
                GITHUB_SHA=SHA,
                GITHUB_RUN_ID='42',
                GITHUB_RUN_ATTEMPT='10',
            )
        )
        self.paths = {host: self.candidate(host, 2) for host in ARCHIVES}

    def candidate(self, host, attempt):
        path = Path('candidates') / f'rjai-{host}-{SHA}-{attempt}'
        path.mkdir(parents=True)
        name = ARCHIVES[host]
        payload = path.name.encode()
        (path / name).write_bytes(payload)
        digest = hashlib.sha256(payload).hexdigest()
        triple = collect_release.TRIPLES[host]
        record = {
            'archive': name,
            'version': VERSION,
            'target': triple,
            'rustc': {'host': triple, 'version': 'nightly', 'commit_hash': 'e' * 40},
            'bytes': len(payload),
            'sha256': digest,
            'commit': SHA,
            'workflow_commit': SHA,
            'run_id': '42',
            'attempt': str(attempt),
        }
        if host.startswith('linux-'):
            (path / 'SHA256SUMS').write_text(f'{digest}  {name}\n')
        elif host.startswith('windows-'):
            (path / f'{name}.sha256').write_bytes(f'{digest}  {name}\r\n'.encode())
        else:
            record['metal'] = 'unavailable'
        (path / 'metadata.json').write_text(json.dumps(record))
        return path

    def test_rerun_uses_latest_per_host_and_only_publishes_archives(self):
        self.paths['linux-x64'] = self.candidate('linux-x64', 10)
        subprocess.run(
            [sys.executable, collect_release.__file__],
            check=True,
            stdout=subprocess.PIPE,
        )
        self.assertEqual(len(self.paths), 6)
        self.assertEqual(
            {p.name: p.read_bytes() for p in Path('dist').iterdir()},
            {ARCHIVES[host]: path.name.encode() for host, path in self.paths.items()},
        )

    def test_branch_requires_manual_dispatch(self):
        os.environ['GITHUB_REF'] = 'refs/tags/rjai-999.999.999'
        self.reject('expected a push')
        os.environ['GITHUB_REF'] = 'refs/heads/main'
        self.reject('expected a push')
        os.environ['GITHUB_EVENT_NAME'] = 'workflow_dispatch'
        with patch('builtins.print'):
            collect_release.collect()
        self.assertEqual(
            {p.name for p in Path('dist').iterdir()}, set(ARCHIVES.values())
        )

    def reject(self, reason):
        with self.assertRaisesRegex(ValueError, reason):
            collect_release.collect()
        self.assertFalse(Path('dist').exists())

    def test_bad_metadata(self):
        path = self.paths['macos-arm64'] / 'metadata.json'
        record = json.loads(path.read_bytes())
        for field, wrong in {
            'archive': ARCHIVES['macos-x64'],
            'version': f'{VERSION}0',
            'target': 'x86_64-apple-darwin',
            'commit': 'b' * 40,
            'workflow_commit': 'b' * 40,
            'run_id': '41',
            'attempt': '1',
            'bytes': record['bytes'] + 1,
            'rustc': {**record['rustc'], 'host': 'x86_64-apple-darwin'},
            'metal': 'failed',
        }.items():
            with self.subTest(field=field):
                path.write_text(json.dumps({**record, field: wrong}))
                self.reject(f'(?i){field}')
        path.write_text(json.dumps(record)[:-1] + ', "attempt": "2"}')
        self.reject('duplicate')

    def test_no_fallback_to_older_attempt(self):
        latest = self.candidate('windows-x64', 10)
        archive = latest / ARCHIVES['windows-x64']
        archive.write_bytes(b'!' * archive.stat().st_size)
        self.reject('SHA-256')

    def test_require_exact_artifact_identity(self):
        for suffix in (f'{SHA}-02', f'{SHA}-11', 'b' * 40 + '-2'):
            with self.subTest(suffix=suffix):
                extra = Path('candidates') / f'rjai-linux-x64-{suffix}'
                extra.mkdir()
                self.reject('unexpected')
                extra.rmdir()
        self.paths['linux-x64'].rename('removed')
        self.reject('missing candidates')

    def test_reject_extras_links_and_inconsistent_checksums(self):
        path = self.paths['linux-arm64']
        extra = path / 'private.map'
        extra.touch()
        self.reject('regular files')
        extra.unlink()
        checksum = path / 'SHA256SUMS'
        checksum.write_text('wrong\n')
        self.reject('inconsistent')
        checksum.rename('outside')
        checksum.symlink_to(Path('outside').absolute())
        self.reject('regular files')

    def test_never_mix_with_existing_dist(self):
        Path('dist').mkdir()
        with self.assertRaises(FileExistsError):
            collect_release.collect()
