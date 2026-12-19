"""Move this run's six verified native archives from candidates/ to a new dist/."""

import json
import os
import re
from pathlib import Path

from release_cargo import sha256
from release_name import ARCHIVES, RELEASE, VERSION
from setup_source import DESKTOP

TRIPLES = {
    'linux-x64': 'x86_64-unknown-linux-gnu',
    'linux-arm64': 'aarch64-unknown-linux-gnu',
    **{row[1]: triple for triple, row in DESKTOP.items()},
}


def latest(commit, current):
    # Rerunning failed jobs keeps successful hosts from earlier attempts.
    # Select numerically before verification: never fall back on corrupt input.
    selected = {}
    for path in Path('candidates').iterdir():
        match = re.fullmatch(rf'rjai-(.+)-{commit}-([1-9][0-9]*)', path.name)
        if not match or path.is_symlink() or not path.is_dir():
            raise ValueError(f'unexpected candidate: {path}')
        host, number = match.groups()
        attempt = int(number)
        if host not in ARCHIVES or attempt > current:
            raise ValueError(f'unexpected host or attempt: {path}')
        if host not in selected or attempt > selected[host][0]:
            selected[host] = attempt, path
    missing = ARCHIVES.keys() - selected.keys()
    if missing:
        raise ValueError(f'missing candidates: {sorted(missing)}')
    return selected


def unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError('duplicate metadata field')
    return fields


def verify(path, host, attempt, commit, run_id):
    name = ARCHIVES[host]
    archive = path / name
    system, _ = host.split('-')
    checksum = {'linux': 'SHA256SUMS', 'windows': f'{name}.sha256', 'macos': None}[
        system
    ]
    files = {name, 'metadata.json'}
    if checksum:
        files.add(checksum)
    entries = list(path.iterdir())
    if {p.name for p in entries} != files or any(
        p.is_symlink() or not p.is_file() for p in entries
    ):
        raise ValueError(f'{path}: expected only regular files {sorted(files)}')

    record = json.loads(
        (path / 'metadata.json').read_bytes(), object_pairs_hook=unique_fields
    )
    size = archive.stat().st_size
    if not isinstance(record, dict) or not size or type(record.get('bytes')) is not int:
        raise ValueError(f'{path}: invalid metadata or empty archive')
    triple = TRIPLES[host]
    expected = {
        'archive': name,
        'version': VERSION,
        'target': triple,
        'commit': commit,
        'workflow_commit': commit,
        'run_id': run_id,
        'attempt': str(attempt),
        'bytes': size,
    }
    for key, value in expected.items():
        if record.get(key) != value:
            raise ValueError(f'{path}: expected {key} = {value}')
    rustc = record.get('rustc')
    if not (
        isinstance(rustc, dict)
        and rustc.get('host') == triple
        and isinstance(rustc.get('version'), str)
        and rustc['version']
        and isinstance(rustc.get('commit_hash'), str)
        and re.fullmatch(r'[a-f0-9]{40}', rustc['commit_hash'])
    ):
        raise ValueError(f'{path}: invalid rustc identity')
    if system == 'macos' and record.get('metal') not in ('passed', 'unavailable'):
        raise ValueError(f'{path}: missing or failed Metal probe')

    digest = sha256(archive)
    if record.get('sha256') != digest:
        raise ValueError(f'{path}: archive SHA-256 mismatch')
    if checksum and (path / checksum).read_text() != f'{digest}  {name}\n':
        raise ValueError(f'{path}: inconsistent {checksum}')
    return archive


def collect():
    event = os.environ['GITHUB_EVENT_NAME']
    if not re.fullmatch(r'[0-9]+\.[0-9]+\.[0-9]+', VERSION):
        raise ValueError('expected X.Y.Z in rjai/VERSION')
    if event != 'workflow_dispatch' and (
        event != 'push' or os.environ['GITHUB_REF'] != f'refs/tags/{RELEASE}'
    ):
        raise ValueError(f'expected a push of {RELEASE} or manual dispatch')
    commit = os.environ['GITHUB_SHA']
    run_id = os.environ['GITHUB_RUN_ID']
    current = os.environ['GITHUB_RUN_ATTEMPT']
    if not re.fullmatch(r'[a-f0-9]{40}', commit) or not all(
        re.fullmatch(r'[1-9][0-9]*', value) for value in (run_id, current)
    ):
        raise ValueError('invalid GitHub commit, run ID or attempt')
    archives = [
        verify(path, host, attempt, commit, run_id)
        for host, (attempt, path) in latest(commit, int(current)).items()
    ]
    dist = Path('dist')
    dist.mkdir()
    for archive in archives:
        archive.rename(dist / archive.name)
        print(f'Verified {archive}')


if __name__ == '__main__':
    try:
        collect()
    except (KeyError, OSError, ValueError) as error:
        raise SystemExit(f'Cannot collect RJAI release: {error}') from error
