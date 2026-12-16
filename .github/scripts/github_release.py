"""Publish the tagged changelog entry and a flat directory of attested files.

The producer owns file selection and qualification. The publisher never builds,
executes or unpacks an asset. A retry reconciles the draft by name and digest;
it never replaces an uploaded file or edits a public release.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ci_lib import write_outputs
from package_version import PACKAGE_RE, VERSION_RE, release_notes

CHECKSUMS = 'SHA256SUMS'
# GitHub's REST lookup by tag only guarantees *published* releases. Use the same
# pending-tag lookup as gh release view, then operate on the numeric ID throughout.
_LOOKUP = """query($owner:String!, $name:String!, $tag:String!) {
  repository(owner:$owner, name:$name) { release(tagName:$tag) { databaseId } }
}"""


def _api(path: str, *args: str, data: dict[str, Any] | None = None) -> Any:
    payload = None
    if data is not None:
        args = (*args, '--input', '-', '-H', 'Content-Type: application/json')
        payload = json.dumps(data).encode()
    result = subprocess.check_output(['gh', 'api', path, *args], input=payload)
    return json.loads(result)


@dataclass(frozen=True)
class Release:
    repository: str
    sha: str
    tag: str
    package: str
    version: str

    @classmethod
    def current(cls) -> Release:
        ref = os.environ['GITHUB_REF']
        tag = ref.removeprefix('refs/tags/')
        # Package tags use a slash; standalone archive tags use a final dash.
        package, _, version = tag.rpartition('/' if '/' in tag else '-')
        sha = os.environ['GITHUB_SHA']
        if (
            ref == tag
            or not PACKAGE_RE.fullmatch(package)
            or not VERSION_RE.fullmatch(version)
            or not re.fullmatch(r'[a-f0-9]{40}', sha)
        ):
            raise ValueError(f'Expected a release tag and commit, got {ref} at {sha}')
        return cls(os.environ['GITHUB_REPOSITORY'], sha, tag, package, version)

    def check_tag(self) -> None:
        # Resolve the full ref to its commit, including for annotated/signed tags.
        commit = subprocess.check_output(
            [
                'gh',
                'api',
                f'repos/{self.repository}/commits/refs/tags/{self.tag}',
                '-H',
                'Accept: application/vnd.github.sha',
            ],
            text=True,
        ).strip()
        if commit != self.sha:
            raise ValueError(f'{self.tag} now points to {commit}, not {self.sha}')

    def metadata(self, *, pypi: bool) -> dict[str, str]:
        notes = release_notes(self.package, self.version, self.repository, self.sha)
        tree = f'https://github.com/{self.repository}'
        links = [
            f'[Source]({tree}/tree/{self.sha})',
            f'[Verify downloads]({tree}/blob/{self.sha}/.github/CONTRIBUTING.md#verify-downloads)',
        ]
        if pypi:
            links.insert(
                0, f'[PyPI](https://pypi.org/project/{self.package}/{self.version}/)'
            )
        return {
            'tag_name': self.tag,
            'name': f'{self.package} {self.version}',
            'body': notes + '\n\n---\n\n' + ' · '.join(links),
        }

    def lookup(self) -> int | None:
        owner, name = self.repository.split('/')
        result = _api(
            'graphql',
            data={
                'query': _LOOKUP,
                'variables': {
                    'owner': owner,
                    'name': name,
                    'tag': self.tag,
                },
            },
        )
        release = result['data']['repository']['release']
        return None if release is None else int(release['databaseId'])


def inventory(directory: Path) -> dict[str, tuple[int, str]]:
    """Use GitHub-safe basenames as both checksum entries and release asset names."""
    files = {}
    for path in sorted(directory.iterdir()):
        if (
            not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*', path.name)
            or '..' in path.name
            or path.name.endswith('.')
            or path.is_symlink()
            or not path.is_file()
        ):
            raise ValueError(f'Invalid release asset: {path}')
        size = path.stat().st_size
        if not 0 < size < 2**31:
            raise ValueError(f'{path}: expected a nonempty file under 2 GiB')
        with path.open('rb') as stream:
            files[path.name] = (size, hashlib.file_digest(stream, 'sha256').hexdigest())
    if not 1 <= len(files.keys() - {CHECKSUMS}) <= 999:
        raise ValueError('Expected 1 to 999 downloads plus SHA256SUMS')
    return files


def checksums(files: dict[str, tuple[int, str]]) -> str:
    return ''.join(
        f'{digest}  {name}\n'
        for name, (_, digest) in files.items()
        if name != CHECKSUMS
    )


@dataclass(frozen=True)
class Archive:
    release: Release
    metadata: dict[str, str]
    files: dict[str, tuple[int, str]]

    @property
    def endpoint(self) -> str:
        return f'repos/{self.release.repository}/releases'

    def inspect(self, release_id: int) -> tuple[bool, set[str]]:
        """Only a matching bot draft may have missing files. Never adopt manual releases."""
        path = f'{self.endpoint}/{release_id}'
        current = _api(path)
        draft = current['draft']
        if (
            current['prerelease']
            or current['author']['login'] != 'github-actions[bot]'
            or current['body'].replace('\r\n', '\n') != self.metadata['body']
            or current['tag_name'] != self.release.tag
            or current['name'] != self.metadata['name']
        ):
            raise ValueError(
                f'{path}: conflicting release or notes; review before retrying'
            )
        missing = set(self.files)
        for page in _api(f'{path}/assets?per_page=100', '--paginate', '--slurp'):
            for asset in page:
                name = asset['name']
                if name not in missing:
                    raise ValueError(f'{path}: unexpected or duplicate asset {name}')
                size, digest = self.files[name]
                if (
                    asset['state'] != 'uploaded'
                    or asset['size'] != size
                    or asset['digest'] != f'sha256:{digest}'
                ):
                    raise ValueError(
                        f'{path}: conflicting {name} ({asset["state"]}); inspect asset {asset["id"]}'
                    )
                missing.remove(name)
        if not draft and missing:
            raise ValueError(f'{path}: published release missing {sorted(missing)}')
        return draft, missing

    def publish(self, directory: Path) -> None:
        release_id = self.release.lookup()
        self.release.check_tag()
        if release_id is None:
            created = _api(
                self.endpoint,
                data={
                    **self.metadata,
                    'draft': True,
                    'target_commitish': self.release.sha,
                },
            )
            release_id = int(created['id'])
        path = f'{self.endpoint}/{release_id}'
        draft, missing = self.inspect(release_id)
        if not draft:
            return
        # Address this exact draft, not a new tag lookup per upload. Do not use
        # --clobber: GitHub deletes the old file before a replacement succeeds.
        for name in sorted(missing):
            print(f'Uploading {name}', flush=True)
            # Keep requests serial and spaced per GitHub REST guidance. A lost
            # response is reconciled from GitHub on rerun, not blindly retried.
            time.sleep(1)
            _api(
                f'https://uploads.github.com/{path}/assets?name={name}',
                '--input',
                str(directory / name),
                '-H',
                'Content-Type: application/octet-stream',
            )
        draft, remaining = self.inspect(release_id)
        if remaining:
            raise ValueError(f'{path}: missing uploads {sorted(remaining)}')
        if draft:
            self.release.check_tag()
            _api(
                path, '--method', 'PATCH', data={'draft': False, 'make_latest': 'false'}
            )
        if self.inspect(release_id)[0]:
            raise ValueError(f'{path}: still a draft after publishing')
        self.release.check_tag()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=('prepare', 'publish'))
    args = parser.parse_args()
    release = Release.current()
    metadata = release.metadata(pypi=os.environ.get('PYPI') == 'true')
    directory = Path('dist')
    files = inventory(directory)
    manifest = directory / CHECKSUMS
    if args.command == 'prepare':
        release.check_tag()
        content = checksums(files).encode('ascii')
        with manifest.open('xb') as stream:
            stream.write(content)
        files[CHECKSUMS] = (len(content), hashlib.sha256(content).hexdigest())
        release_id = release.lookup()
        pending = (
            release_id is None
            or Archive(release, metadata, files).inspect(release_id)[0]
        )
        write_outputs({'pending': pending})
    else:
        if manifest.read_bytes() != checksums(files).encode('ascii'):
            raise ValueError('Release assets changed after checksumming')
        Archive(release, metadata, files).publish(directory)
        print(f'https://github.com/{release.repository}/releases/tag/{release.tag}')


if __name__ == '__main__':
    main()
