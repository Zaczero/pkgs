"""Validate complete, unmerged release artifacts before flattening for publication."""

from pathlib import Path
from typing import Any

from plan import LINUX_TEST_RUNNER, NATIVE_BUILD_RUNNERS, cpython_abi

# Each Linux producer ships both libc variants. A platform baseline change
# affects who can install a release and should be reviewed before publication.
_PLATFORMS = {
    'linux-x64': ('manylinux_2_28_x86_64', 'musllinux_1_2_x86_64'),
    'linux-arm64': ('manylinux_2_28_aarch64', 'musllinux_1_2_aarch64'),
    'macos-x64': ('macosx_11_0_x86_64',),
    'macos-arm64': ('macosx_11_0_arm64',),
    'windows-x64': ('win_amd64',),
    'windows-arm64': ('win_arm64',),
}


def _inventory(
    package: str, version: str, builds: list[dict[str, Any]]
) -> dict[str, set[str]]:
    name = package.replace('-', '_')
    prefix = f'{name}-{version}'
    source = f'{prefix}.tar.gz'
    # Pure projects use one uv build (both outputs); sdist selects only
    # the separate native source build in the distribution workflow.
    if (
        len(builds) == 1
        and builds[0]['wheel-abis'] == ['py3']
        and builds[0]['runner'] == LINUX_TEST_RUNNER
        and builds[0]['abi'] == 'optimized'
        and not builds[0]['sdist']
    ):
        return {
            f'dist-{package}-{LINUX_TEST_RUNNER}-optimized': {
                source,
                f'{prefix}-py3-none-any.whl',
            }
        }

    inventory: dict[str, set[str]] = {}
    seen: set[str] = set()
    for cell in builds:
        runner, abi = cell['runner'], cell['abi']
        artifact = f'dist-{package}-{runner}-{abi}'
        platforms = _PLATFORMS[NATIVE_BUILD_RUNNERS[runner]]
        if abi == 'abi3t':
            tags = {f'{cpython_abi(cell["smoke-python"])}-abi3.abi3t'}
        else:
            tags = {f'{tag.removesuffix("t")}-{tag}' for tag in cell['wheel-abis']}
        files = {
            f'{prefix}-{tag}-{platform}.whl' for tag in tags for platform in platforms
        }
        if not files:
            raise ValueError(f'{artifact}: no wheels planned')
        if cell['sdist']:
            files.add(source)
        if artifact in inventory or seen & files:
            raise ValueError(f'{artifact}: duplicate distribution producer')
        inventory[artifact] = files
        seen.update(files)
    if source not in seen:
        raise ValueError(f'No producer for {source}')
    return inventory


def _entries(directory: Path, expected: set[str]) -> list[Path]:
    if directory.is_symlink() or not directory.is_dir():
        raise ValueError(f'Expected artifact directory: {directory}')
    entries = list(directory.iterdir())
    actual = {entry.name for entry in entries}
    if expected != actual:
        raise ValueError(
            f'{directory}: missing {sorted(expected - actual)}, unexpected {sorted(actual - expected)}'
        )
    return entries


def stage(
    package: str, version: str, builds: list[dict[str, Any]], root: Path, dest: Path
) -> None:
    """Move validated release files into a new directory on the same filesystem.

    Pass the normalized project name and full tagged plan. Validate every
    producer before moving any file; a move error may leave partial output.
    """
    inventory = _inventory(package, version, builds)
    # download-artifact extracts a single match directly into the requested
    # path, even with merge-multiple disabled. Only pure builds have one cell.
    if len(inventory) == 1:
        inventory = {'': next(iter(inventory.values()))}
    else:
        _entries(root, set(inventory))
    files = []
    for producer, expected in inventory.items():
        for path in _entries(root / producer, expected):
            if path.is_symlink() or not path.is_file() or path.stat().st_nlink != 1:
                raise ValueError(
                    f'Expected a regular distribution file without links: {path}'
                )
            files.append(path)
    dest.mkdir()
    for path in files:
        path.rename(dest / path.name)
