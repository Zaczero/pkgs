"""Check standalone RJAI release admission and GitHub notes without publishing."""

import sys
from pathlib import Path

import github_release
import package_version
import pytest


def test_github_notes(monkeypatch: pytest.MonkeyPatch) -> None:
    sha = 'a' * 40
    monkeypatch.setenv('GITHUB_SHA', sha)
    monkeypatch.setenv('GITHUB_REPOSITORY', 'example/pkgs')
    monkeypatch.setenv('GITHUB_REF', 'refs/tags/rjai-1.0.0')
    metadata = github_release.Release.current().metadata()
    assert metadata['name'] == 'rjai 1.0.0'
    assert metadata['body'].startswith('## Changelog\n\n')
    assert f'/blob/{sha}/rjai/README.md#install-a-release' in metadata['body']
    assert 'pypi.org' not in metadata['body']
    with pytest.raises(SystemExit, match='not a release package'):
        package_version.require_release_package('rjai')


def test_preflight(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    version = Path('rjai/VERSION')
    version.parent.mkdir()
    version.write_text('1.2.3\n')
    Path('CHANGELOG.md').write_text(
        '# Changelog\n[rjai](#rjai)\n## rjai\n### rjai 1.2.3\n- Updated compiler.\n'
    )

    def run(*args: str) -> None:
        monkeypatch.setattr(sys, 'argv', ['package_version.py', *args])
        package_version.main()

    run('check-changelog', 'rjai', '1.2.3')
    run('check-rjai')
    run('check-rjai', '--tag', 'rjai-1.2.3')
    for tag in ('rjai/1.2.3', 'rjai-1.2.4', ''):
        with pytest.raises(SystemExit, match=r'expected tag rjai-1\.2\.3'):
            run('check-rjai', '--tag', tag)
    assert version.read_text() == '1.2.3\n'

    version.write_text('1.2.4\n')
    with pytest.raises(SystemExit, match=r'add ### rjai 1\.2\.4'):
        run('check-rjai')
    for invalid in ('v1.2.3', '01.2.3', '1.2.4294967296'):
        version.write_text(invalid)
        with pytest.raises(SystemExit, match='invalid version'):
            run('check-rjai')
