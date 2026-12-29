"""Exercise the two release steps with a stateful, offline GitHub API double."""

import hashlib
import json
import subprocess
import sys
from pathlib import Path
from typing import Any, BinaryIO

import github_release as gh
import pytest
import yaml

SHA = 'a' * 40
TAG = 'githead/2.0.3'
BASE = 'repos/example/pkgs/releases'
WHEEL = 'githead-2.0.3-py3-none-any.whl'
SOURCE = 'githead-2.0.3.tar.gz'
WORKFLOW = f'example/pkgs/.github/workflows/ci.yaml@refs/tags/{TAG}'
PROOF = b'{"signature":"first"}'
BODY = (
    '## Changelog\n\n'
    f'- Fixed [setup](https://github.com/example/pkgs/blob/{SHA}/README.md).'
)


class GitHub:
    def __init__(self) -> None:
        self.sha = SHA
        self.release: dict[str, Any] = {}
        self.assets: dict[str, dict[str, Any]] = {}
        self.writes: list[str] = []
        self.interrupt = ''
        self.bundle = b''
        self.verifications = 0

    def download(self, cmd: list[str], *, stdout: BinaryIO, check: bool) -> None:
        asset = self.assets[gh.BUNDLE]
        assert check and cmd == [
            'gh',
            'api',
            f'{BASE}/assets/{asset["id"]}',
            '-H',
            'Accept: application/octet-stream',
        ]
        stdout.write(self.bundle)

    def verify(self, cmd: list[str]) -> str:
        assert cmd[:4] == ['gh', 'attestation', 'verify', 'dist/SHA256SUMS']
        assert dict(zip(cmd[4::2], cmd[5::2], strict=True)) == {
            '--bundle': 'dist/attestation.json',
            '--repo': 'example/pkgs',
            '--cert-identity': f'https://github.com/{WORKFLOW}',
            '--source-ref': f'refs/tags/{TAG}',
            '--source-digest': SHA,
            '--format': 'json',
        }
        self.verifications += 1
        if Path('dist', gh.BUNDLE).read_bytes() != PROOF:
            raise subprocess.CalledProcessError(1, cmd)
        return json.dumps([
            {
                'verificationResult': {
                    'signature': {'certificate': {'sourceRepositoryIdentifier': '123'}},
                    'statement': {
                        'subject': [
                            {
                                'name': name,
                                'digest': {
                                    'sha256': hashlib.sha256(
                                        Path('dist', name).read_bytes()
                                    ).hexdigest()
                                },
                            }
                            for name in (SOURCE, WHEEL, gh.CHECKSUMS)
                        ]
                    },
                }
            }
        ])

    def request(
        self, cmd: list[str], *, input: bytes | None = None, text: bool = False
    ) -> str:
        if cmd[:2] == ['gh', 'attestation']:
            return self.verify(cmd)
        program, api, path, *args = cmd
        assert (program, api) == ('gh', 'api')
        data = json.loads(input) if input else {}
        if path == f'repos/example/pkgs/commits/refs/tags/{TAG}':
            assert text and 'Accept: application/vnd.github.sha' in args
            return self.sha
        if path == 'graphql':
            assert data['variables'] == {'owner': 'example', 'name': 'pkgs', 'tag': TAG}
            row = {'databaseId': 7} if self.release else None
            return json.dumps({'data': {'repository': {'release': row}}})
        if path == BASE:
            assert (
                not self.release and data['draft'] and data['target_commitish'] == SHA
            )
            self.release = {
                **data,
                'id': 7,
                'author': {'login': 'github-actions[bot]'},
                'prerelease': False,
            }
            operation = 'create'
        elif path == f'{BASE}/7':
            if not data:
                return json.dumps(self.release)
            assert args[:2] == ['--method', 'PATCH']
            assert self.release['draft'] and data == {
                'draft': False,
                'make_latest': 'false',
            }
            assert set(self.assets) == {WHEEL, SOURCE, gh.CHECKSUMS, gh.BUNDLE}
            self.release.update(data)
            operation = 'publish'
        elif path == f'{BASE}/7/assets?per_page=100':
            assert args == ['--paginate', '--slurp']
            values = list(self.assets.values())
            return json.dumps([values[:1], values[1:]])
        else:
            file = Path(args[args.index('--input') + 1])
            if file.name == gh.BUNDLE:
                assert 'Content-Type: application/json' in args
                self.bundle = file.read_bytes()
            assert self.release['draft'] and file.name not in self.assets
            assert (
                path == f'https://uploads.github.com/{BASE}/7/assets?name={file.name}'
            )
            self.assets[file.name] = {
                'id': len(self.assets) + 1,
                'state': 'uploaded',
                'name': file.name,
                'digest': 'sha256:' + hashlib.sha256(file.read_bytes()).hexdigest(),
                'size': file.stat().st_size,
            }
            operation = file.name
        self.writes.append(operation)
        if self.interrupt == operation:
            raise ConnectionError('response lost')
        return json.dumps(self.release)


@pytest.fixture
def github(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> GitHub:
    remote = GitHub()
    monkeypatch.setattr(gh.subprocess, 'check_output', remote.request)
    monkeypatch.setattr(gh.subprocess, 'run', remote.download)
    monkeypatch.setattr(gh.time, 'sleep', lambda _: None)
    monkeypatch.setenv('GITHUB_REF', 'refs/tags/' + TAG)
    monkeypatch.setenv('GITHUB_SHA', SHA)
    monkeypatch.setenv('GITHUB_REPOSITORY', 'example/pkgs')
    monkeypatch.setenv('GITHUB_REPOSITORY_ID', '123')
    monkeypatch.setenv('GITHUB_WORKFLOW_REF', WORKFLOW)
    monkeypatch.setenv('BUNDLE_PATH', 'signed.json')
    monkeypatch.setenv('GITHUB_OUTPUT', 'output')
    monkeypatch.chdir(tmp_path)
    Path('signed.json').write_bytes(PROOF)
    Path('CHANGELOG.md').write_text(
        '# Changelog\n[githead](#githead)\n## githead\n### githead 2.0.3\n- Fixed [setup](README.md).\n### githead 2.0.2\n- Older note.\n'
    )
    Path('dist').mkdir()
    for name in (WHEEL, SOURCE):
        Path('dist', name).write_bytes(name.encode())
    return remote


def run(command: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, 'argv', ['github_release.py', command])
    gh.main()


@pytest.mark.parametrize(
    'interrupted', ['create', gh.CHECKSUMS, gh.BUNDLE, WHEEL, SOURCE, 'publish']
)
def test_resume_only_missing(
    github: GitHub, monkeypatch: pytest.MonkeyPatch, interrupted: str
) -> None:
    run('prepare', monkeypatch)
    assert not github.writes
    assert Path('output').read_text() == 'pending=true\nattest=true\n'
    manifest = Path('dist', gh.CHECKSUMS)
    assert manifest.read_text() == ''.join(
        f'{hashlib.sha256(name.encode()).hexdigest()}  {name}\n'
        for name in (WHEEL, SOURCE)
    )
    github.interrupt = interrupted
    with pytest.raises(ConnectionError, match='response lost'):
        run('publish', monkeypatch)
    assert github.release['draft'] == (interrupted != 'publish')
    manifest.unlink()  # A fresh Actions runner gets the same distributions.
    Path('dist', gh.BUNDLE).unlink()
    github.interrupt = ''
    run('prepare', monkeypatch)
    if gh.BUNDLE in github.assets:
        assert Path('output').read_text().endswith('attest=false\n')
        monkeypatch.setenv('BUNDLE_PATH', '')
    else:
        assert Path('output').read_text().endswith('attest=true\n')
    if interrupted == 'publish':
        assert Path('output').read_text().endswith('pending=false\nattest=false\n')
    else:
        run('publish', monkeypatch)
    assert github.writes == [
        'create',
        gh.CHECKSUMS,
        gh.BUNDLE,
        WHEEL,
        SOURCE,
        'publish',
    ]
    assert github.verifications == 2
    assert github.bundle == PROOF
    assert github.release['name'] == 'githead 2.0.3'
    assert github.release['body'] == BODY


@pytest.mark.parametrize(
    'bad', ['digest', 'starter', 'extra', 'manual', 'notes', 'missing-public', 'moved']
)
def test_refuse_conflicts(
    github: GitHub, monkeypatch: pytest.MonkeyPatch, bad: str
) -> None:
    run('prepare', monkeypatch)
    github.interrupt = 'publish' if bad == 'missing-public' else WHEEL
    with pytest.raises(ConnectionError, match='response lost'):
        run('publish', monkeypatch)
    if bad == 'digest':
        github.assets[WHEEL]['digest'] = 'sha256:' + '0' * 64
    elif bad == 'starter':
        github.assets[WHEEL].update(state='starter', size=0, digest=None)
    elif bad == 'extra':
        github.assets['extra'] = {'name': 'extra'}
    elif bad == 'manual':
        github.release['author']['login'] = 'someone'
    elif bad == 'notes':
        github.release['body'] = 'Manual edit'
    elif bad == 'missing-public':
        del github.assets[WHEEL]
    else:
        github.sha = 'b' * 40
    github.writes.clear()
    monkeypatch.setenv('BUNDLE_PATH', '')
    with pytest.raises(ValueError, match=r'conflicting|unexpected|missing|now points'):
        run('publish', monkeypatch)
    assert not github.writes


def test_changed_after_prepare(github: GitHub, monkeypatch: pytest.MonkeyPatch) -> None:
    run('prepare', monkeypatch)
    Path('dist', SOURCE).write_bytes(b'changed')
    with pytest.raises(ValueError, match='changed'):
        run('publish', monkeypatch)
    assert not github.writes


@pytest.mark.parametrize('name', [gh.CHECKSUMS, gh.BUNDLE])
def test_reserved_assets(
    github: GitHub, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    Path('dist', name).write_bytes(PROOF)
    with pytest.raises(ValueError, match='reserved'):
        run('prepare', monkeypatch)
    assert not github.writes


@pytest.mark.parametrize('bad', ['missing', 'signature', 'repository', 'extra-file'])
def test_verify_before_creating_draft(
    github: GitHub, monkeypatch: pytest.MonkeyPatch, bad: str
) -> None:
    if bad == 'extra-file':
        Path('dist/another.whl').write_bytes(b'not signed')
    run('prepare', monkeypatch)
    if bad == 'signature':
        Path('signed.json').write_bytes(b'{}')
    elif bad == 'missing':
        monkeypatch.setenv('BUNDLE_PATH', '')
    elif bad == 'repository':
        monkeypatch.setenv('GITHUB_REPOSITORY_ID', '456')
    with pytest.raises((ValueError, subprocess.CalledProcessError)):
        run('publish', monkeypatch)
    assert not github.writes


@pytest.mark.parametrize('published', [True, False])
def test_conflicting_bundle_on_retry(
    github: GitHub, monkeypatch: pytest.MonkeyPatch, published: bool
) -> None:
    github.interrupt = 'publish' if published else gh.BUNDLE
    run('prepare', monkeypatch)
    with pytest.raises(ConnectionError):
        run('publish', monkeypatch)
    github.writes.clear()
    github.bundle = b'{}'
    github.assets[gh.BUNDLE].update(
        size=2, digest='sha256:' + hashlib.sha256(github.bundle).hexdigest()
    )
    for name in (gh.BUNDLE, gh.CHECKSUMS):
        Path('dist', name).unlink()
    monkeypatch.setenv('BUNDLE_PATH', '')
    if not published:
        run('prepare', monkeypatch)
    with pytest.raises(subprocess.CalledProcessError):
        run('prepare' if published else 'publish', monkeypatch)
    assert not github.writes


def test_standalone_release(github: GitHub, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv('GITHUB_REF', 'refs/tags/githead-2.0.3')
    assert gh.Release.current().metadata()['body'] == BODY
    monkeypatch.setenv('GITHUB_REF', 'refs/heads/githead-2.0.3')
    with pytest.raises(ValueError, match='release tag'):
        gh.Release.current()


def test_archive_only_after_successful_publish() -> None:
    root = Path(__file__).resolve().parents[1]
    jobs = yaml.safe_load((root / 'workflows/ci.yaml').read_text())['jobs']
    pypi, archive = jobs['release'], jobs['github-release']
    assert (
        pypi['environment']['name'] == 'pypi'
        and pypi['permissions']['contents'] == 'read'
    )
    assert 'environment' not in archive and 'release' in archive['needs']
    assert "needs.release.result == 'success'" in archive['if']
    assert "startsWith(github.ref, 'refs/tags/')" in archive['if']
    assert archive['steps'][:2] == pypi['steps'][:2]
    assert not archive['steps'][1]['with'].get('merge-multiple')
    assert archive['steps'][-2]['run'].endswith('release_pypi.py verify')
    assert archive['steps'][-1] == {'uses': './.github/actions/github-release'}
    prepare, attest, publish = yaml.safe_load(
        (root / 'actions/github-release/action.yaml').read_text()
    )['runs']['steps']
    assert prepare['run'].endswith(' prepare') and publish['run'].endswith(' publish')
    assert (
        attest['uses'].startswith('actions/attest@')
        and attest['with']['subject-path'] == 'dist/*'
    )
    assert attest['if'] == "steps.archive.outputs.attest == 'true'"
    assert publish['if'] == "steps.archive.outputs.pending == 'true'"
    assert attest['id'] == 'attest'
    assert publish['env']['BUNDLE_PATH'] == '${{ steps.attest.outputs.bundle-path }}'


def test_rjai_publication_requires_a_tag_push_and_the_complete_matrix() -> None:
    workflow = Path(__file__).resolve().parents[1] / 'workflows/rjai-candidates.yaml'
    spec = yaml.safe_load(workflow.read_text())
    jobs = spec['jobs']
    assert spec['permissions'] == {'contents': 'read'}
    assert spec['concurrency']['cancel-in-progress'] is False
    assert 'github.ref' in spec['concurrency']['group']
    candidate = jobs['candidate']
    assert candidate['needs'] == 'preflight'
    matrix = candidate['strategy']['matrix']['include']
    assert len(matrix) == 6
    assert {(item['os'], item['arch']) for item in matrix} == {
        (system, arch)
        for system in ('linux', 'macos', 'windows')
        for arch in ('x64', 'arm64')
    }
    dry_run, publish = jobs['dry-run'], jobs['github-release']
    assert dry_run['needs'] == publish['needs'] == 'candidate'
    assert dry_run['if'] == "github.event_name == 'workflow_dispatch'"
    assert publish['if'] == (
        "github.event_name == 'push' && startsWith(github.ref, 'refs/tags/rjai-')"
    )
    assert all(
        'permissions' not in job for job in (jobs['preflight'], candidate, dry_run)
    )
    assert 'environment' not in publish
    assert publish['steps'][:-1] == dry_run['steps']
    assert publish['steps'][-2]['run'].endswith('rjai/tools/collect_release.py')
    assert publish['steps'][-1] == {'uses': './.github/actions/github-release'}
