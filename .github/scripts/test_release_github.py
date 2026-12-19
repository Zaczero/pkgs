"""Exercise the two release steps with a stateful, offline GitHub API double."""

import hashlib
import json
import sys
from pathlib import Path
from typing import Any

import github_release as gh
import pytest
import yaml

SHA = 'a' * 40
TAG = 'githead/2.0.3'
BASE = 'repos/example/pkgs/releases'
WHEEL = 'githead-2.0.3-py3-none-any.whl'
SOURCE = 'githead-2.0.3.tar.gz'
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

    def request(
        self, cmd: list[str], *, input: bytes | None = None, text: bool = False
    ) -> str:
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
            assert set(self.assets) == {WHEEL, SOURCE, gh.CHECKSUMS}
            self.release.update(data)
            operation = 'publish'
        elif path == f'{BASE}/7/assets?per_page=100':
            assert args == ['--paginate', '--slurp']
            values = list(self.assets.values())
            return json.dumps([values[:1], values[1:]])
        else:
            file = Path(args[args.index('--input') + 1])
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
    monkeypatch.setattr(gh.time, 'sleep', lambda _: None)
    monkeypatch.setenv('GITHUB_REF', 'refs/tags/' + TAG)
    monkeypatch.setenv('GITHUB_SHA', SHA)
    monkeypatch.setenv('GITHUB_REPOSITORY', 'example/pkgs')
    monkeypatch.setenv('GITHUB_OUTPUT', 'output')
    monkeypatch.chdir(tmp_path)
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


@pytest.mark.parametrize('interrupted', ['create', WHEEL, SOURCE, 'publish'])
def test_resume_only_missing(
    github: GitHub, monkeypatch: pytest.MonkeyPatch, interrupted: str
) -> None:
    run('prepare', monkeypatch)
    assert not github.writes
    assert Path('output').read_text() == 'pending=true\n'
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
    github.interrupt = ''
    run('prepare', monkeypatch)
    if interrupted == 'publish':
        assert Path('output').read_text().endswith('pending=false\n')
    else:
        run('publish', monkeypatch)
    assert github.writes == ['create', gh.CHECKSUMS, WHEEL, SOURCE, 'publish']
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
    with pytest.raises(ValueError, match=r'conflicting|unexpected|missing|now points'):
        run('publish', monkeypatch)
    assert not github.writes


def test_changed_after_prepare(github: GitHub, monkeypatch: pytest.MonkeyPatch) -> None:
    run('prepare', monkeypatch)
    Path('dist', SOURCE).write_bytes(b'changed')
    with pytest.raises(ValueError, match='changed'):
        run('publish', monkeypatch)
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
    assert attest['if'] == publish['if'] == "steps.archive.outputs.pending == 'true'"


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
    rehearsal, publish = jobs['rehearsal'], jobs['github-release']
    assert rehearsal['needs'] == publish['needs'] == 'candidate'
    assert rehearsal['if'] == "github.event_name == 'workflow_dispatch'"
    assert publish['if'] == (
        "github.event_name == 'push' && startsWith(github.ref, 'refs/tags/rjai-')"
    )
    assert all(
        'permissions' not in job for job in (jobs['preflight'], candidate, rehearsal)
    )
    assert 'environment' not in publish
    assert publish['steps'][:-1] == rehearsal['steps']
    assert publish['steps'][-2]['run'].endswith('rjai/tools/collect_release.py')
    assert publish['steps'][-1] == {'uses': './.github/actions/github-release'}
