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
import shutil
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ci_lib import write_outputs
from package_version import PACKAGE_RE, VERSION_RE, release_notes

CHECKSUMS = 'SHA256SUMS'
BUNDLE = 'attestation.json'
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

    def metadata(self) -> dict[str, str]:
        notes = release_notes(self.package, self.version, self.repository, self.sha)
        return {
            'tag_name': self.tag,
            'name': f'{self.package} {self.version}',
            'body': f'## Changelog\n\n{notes}',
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


def _fingerprint(path: Path) -> tuple[int, str]:
    size = path.stat().st_size
    if not 0 < size < 2**31:
        raise ValueError(f'{path}: expected a nonempty file under 2 GiB')
    with path.open('rb') as stream:
        return size, hashlib.file_digest(stream, 'sha256').hexdigest()


def inventory(directory: Path, *, prepared: bool = False) -> dict[str, tuple[int, str]]:
    """Use GitHub-safe basenames as both checksum entries and release asset names."""
    files = {}
    for path in sorted(directory.iterdir()):
        if not prepared and path.name in (CHECKSUMS, BUNDLE):
            raise ValueError(f'{path}: reserved for the release publisher')
        if (
            not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*', path.name)
            or '..' in path.name
            or path.name.endswith('.')
            or path.is_symlink()
            or not path.is_file()
        ):
            raise ValueError(f'Invalid release asset: {path}')
        files[path.name] = _fingerprint(path)
    # Reserve both metadata slots before publishing anything to PyPI.
    if not 1 <= len(files.keys() - {CHECKSUMS, BUNDLE}) <= 998:
        raise ValueError(
            'Expected 1 to 998 downloads plus SHA256SUMS and attestation.json'
        )
    return files


def checksums(files: dict[str, tuple[int, str]]) -> str:
    return ''.join(
        f'{digest}  {name}\n'
        for name, (_, digest) in files.items()
        if name not in (CHECKSUMS, BUNDLE)
    )


@dataclass(frozen=True)
class Archive:
    release: Release
    metadata: dict[str, str]
    files: dict[str, tuple[int, str]]

    @property
    def endpoint(self) -> str:
        return f'repos/{self.release.repository}/releases'

    def verify_bundle(self, directory: Path) -> None:
        """Verify one signature over exactly the manifest and all tested downloads."""
        output = subprocess.check_output([
            'gh',
            'attestation',
            'verify',
            str(directory / CHECKSUMS),
            '--bundle',
            str(directory / BUNDLE),
            '--repo',
            self.release.repository,
            '--cert-identity',
            f'https://github.com/{os.environ["GITHUB_WORKFLOW_REF"]}',
            '--source-ref',
            f'refs/tags/{self.release.tag}',
            '--source-digest',
            self.release.sha,
            '--format',
            'json',
        ])
        (verified,) = json.loads(output)
        result = verified['verificationResult']
        if (
            result['signature']['certificate']['sourceRepositoryIdentifier']
            != os.environ['GITHUB_REPOSITORY_ID']
        ):
            raise ValueError(f'{BUNDLE}: unexpected signing repository ID')
        subjects = result['statement']['subject']
        expected = {
            name: digest for name, (_, digest) in self.files.items() if name != BUNDLE
        }
        if (
            len(subjects) != len(expected)
            or {item['name']: item['digest']['sha256'] for item in subjects} != expected
        ):
            raise ValueError(
                f'{BUNDLE}: signed files do not match the release inventory'
            )

    def _recover_bundle(self, directory: Path, asset_id: int) -> None:
        # A fresh signature has different bytes. Fetch the original by ID, not
        # by a mutable release URL. Never replace an upload on retry.
        bundle = directory / BUNDLE
        with bundle.open('xb') as stream:
            subprocess.run(
                [
                    'gh',
                    'api',
                    f'{self.endpoint}/assets/{asset_id}',
                    '-H',
                    'Accept: application/octet-stream',
                ],
                stdout=stream,
                check=True,
            )
        self.files[BUNDLE] = _fingerprint(bundle)

    def inspect(
        self, release_id: int, *, recover: Path | None = None
    ) -> tuple[bool, set[str]]:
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
        missing = set(self.files) | {BUNDLE}
        for page in _api(f'{path}/assets?per_page=100', '--paginate', '--slurp'):
            for asset in page:
                name = asset['name']
                if name not in missing:
                    raise ValueError(f'{path}: unexpected or duplicate asset {name}')
                if (
                    name == BUNDLE
                    and recover is not None
                    and asset['state'] == 'uploaded'
                ):
                    self._recover_bundle(recover, int(asset['id']))
                size, digest = self.files.get(name, (0, ''))
                if (
                    asset['state'] != 'uploaded'
                    or name not in self.files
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
                'Content-Type: application/json'
                if name == BUNDLE
                else 'Content-Type: application/octet-stream',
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
    metadata = release.metadata()
    directory = Path('dist')
    manifest = directory / CHECKSUMS
    if args.command == 'prepare':
        files = inventory(directory)
        release.check_tag()
        content = checksums(files).encode('ascii')
        with manifest.open('xb') as stream:
            stream.write(content)
        files[CHECKSUMS] = (len(content), hashlib.sha256(content).hexdigest())
        release_id = release.lookup()
        archive = Archive(release, metadata, files)
        pending = (
            release_id is None or archive.inspect(release_id, recover=directory)[0]
        )
        if not pending:
            archive.verify_bundle(directory)
        write_outputs({'pending': pending, 'attest': BUNDLE not in files})
    else:
        if bundle_path := os.environ.get('BUNDLE_PATH'):
            with (
                Path(bundle_path).open('rb') as source,
                (directory / BUNDLE).open('xb') as target,
            ):
                shutil.copyfileobj(source, target)
        files = inventory(directory, prepared=True)
        if manifest.read_bytes() != checksums(files).encode('ascii'):
            raise ValueError('Release assets changed after checksumming')
        if BUNDLE not in files:
            raise ValueError(f'Missing {BUNDLE} from actions/attest')
        archive = Archive(release, metadata, files)
        archive.verify_bundle(directory)
        archive.publish(directory)
        print(f'https://github.com/{release.repository}/releases/tag/{release.tag}')


if __name__ == '__main__':
    main()
