"""Reconcile a fresh release_inventory.stage directory with PyPI's release JSON."""

import argparse
import json
import os
import re
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import urlopen

from github_release import Release, inventory


def _missing(package: str, version: str, files: dict[str, tuple[int, str]]) -> set[str]:
    missing = set(files)
    url = f'https://pypi.org/pypi/{package}/{version}/json'
    try:
        with urlopen(url, timeout=10) as response:
            release = json.load(response)
    except HTTPError as error:
        error.close()
        if error.code == 404:
            return missing
        raise

    info = release['info']
    if (
        re.sub(r'[-_.]+', '-', info['name']).lower() != package
        or info['version'] != version
    ):
        raise ValueError(f'Unexpected release at {url}')
    if info['yanked'] is not False:
        raise ValueError(f'Yanked release at {url}')
    if not isinstance(release['urls'], list):
        raise TypeError(f'Invalid distribution list at {url}')
    for item in release['urls']:
        name = item['filename']
        if name not in missing:
            raise ValueError(f'Unexpected or duplicate PyPI distribution: {name}')
        if item['yanked'] is not False:
            raise ValueError(f'Yanked PyPI distribution: {name}')
        if (item['size'], item['digests']['sha256']) != files[name]:
            raise ValueError(f'PyPI size or SHA-256 mismatch: {name}')
        missing.remove(name)
    return missing


def prepare(package: str, version: str, directory: Path) -> bool:
    """Remove matching staged copies after validation. Return whether uploads remain."""
    files = inventory(directory)
    missing = _missing(package, version, files)
    for name in files.keys() - missing:
        (directory / name).unlink()
    return bool(missing)


def verify(package: str, version: str, directory: Path) -> None:
    """Wait for the complete release on PyPI, preserving the fresh staging directory."""
    files = inventory(directory)
    for delay in (0, 2, 4, 8, 16, 30, 30):
        if delay:
            time.sleep(delay)
        try:
            missing = _missing(package, version, files)
        except HTTPError as error:
            if not 500 <= error.code < 600:
                raise
            reason = str(error)
        else:
            if not missing:
                return
            reason = f'missing {sorted(missing)}'
    raise TimeoutError(f'Could not verify {package} {version} on PyPI: {reason}')


def main() -> None:
    import ci_lib
    import release_inventory

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=('prepare', 'verify'))
    args = parser.parse_args()
    release = Release.current()
    package, version = release.package, release.version
    if release.tag != f'{package}/{version}' or package != os.environ['PACKAGE']:
        raise ValueError(f'Unexpected package release tag: {release.tag}')
    dist = Path('dist')
    release_inventory.stage(
        package, version, json.loads(os.environ['BUILDS']), Path('producers'), dist
    )
    if args.command == 'prepare':
        upload = prepare(package, version, dist)
        # A GitHub archive can outlive PyPI cleanup. Never use a fresh run
        # to repopulate the index from a build of an already archived version.
        if upload and release.lookup() is not None:
            raise ValueError(
                f'{release.tag}: GitHub release exists but PyPI is incomplete'
            )
        release.check_tag()
        ci_lib.write_outputs({'upload': upload})
    else:
        verify(package, version, dist)


if __name__ == '__main__':
    main()
