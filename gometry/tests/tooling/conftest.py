"""Checkout imports and private artifact records for tooling tests."""

from __future__ import annotations

import importlib.metadata
import json
import os
import shutil
import sys
import zipfile
from pathlib import Path

import _artifact_common as artifact_common
import artifact_content
import pytest
import quality_runtime
import runtime_artifact
from gometry import _lib

from tests.tooling._wheel_support import (
    RuntimeFixture,
    record_bytes,
    write_wheel_source_manifest,
)

GOMETRY_ROOT = Path(__file__).resolve().parents[2]
_BENCHES = GOMETRY_ROOT / 'benches'

# The parent conftest sets up tools. Add the import roots for benchmark
# scripts here so they resolve from this checkout even in single-file runs.
for _directory in ('support', 'python', 'drivers'):
    _path = str(_BENCHES / _directory)
    if _path not in sys.path:
        sys.path.insert(0, _path)


@pytest.fixture(scope='session')
def installed_runtime_fixture(
    tmp_path_factory: pytest.TempPathFactory,
) -> RuntimeFixture:
    workspace = tmp_path_factory.mktemp('installed-runtime')
    root = workspace / 'gometry'
    root.mkdir()
    for name in ('build.rs', 'src', 'native'):
        (root / name).symlink_to(
            GOMETRY_ROOT / name, target_is_directory=name != 'build.rs'
        )
    for _, logical, source in artifact_content.source_root_entries(GOMETRY_ROOT):
        destination = workspace / logical
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copytree(source, destination)
    distribution = importlib.metadata.distribution('gometry')
    package_root = Path(distribution.locate_file('')).resolve()
    for logical, source in quality_runtime._quality_fixed_input_paths(GOMETRY_ROOT):
        destination = workspace / logical
        if destination.exists():
            continue
        destination.parent.mkdir(parents=True, exist_ok=True)
        # Generated notices are wheel inputs, not tracked checkout files.
        if source.name.startswith('LICENSE-'):
            source = (
                package_root
                / f'gometry-{distribution.version}.dist-info'
                / 'licenses'
                / source.name
            )
        destination.symlink_to(source.resolve(strict=True))
    (root / 'python').mkdir()
    (root / 'python' / 'gometry').symlink_to(
        package_root / 'gometry', target_is_directory=True
    )
    python_members = artifact_content.python_member_hashes(package_root / 'gometry')
    prepared = artifact_common._prepared_input_record(
        artifact_common._prepared_output_hashes(root)
    )
    info = _lib.__build_info__
    target = info['target']
    profile_family = info['profile_family']
    assert profile_family in {'debug', 'release'}, info
    release = profile_family == 'release'
    source = {
        **artifact_content.source_input_digests(root),
        'version': distribution.version,
        'python_members': python_members,
    }
    wheel_metadata = distribution.read_text('WHEEL')
    assert wheel_metadata is not None
    tag = next(
        line.removeprefix('Tag: ')
        for line in wheel_metadata.splitlines()
        if line.startswith('Tag: ')
    )
    archive_directory = workspace / 'artifacts'
    archive_directory.mkdir()
    assert distribution.files is not None
    members = {
        str(member): Path(distribution.locate_file(member)).read_bytes()
        for member in distribution.files
    }
    record_name = next(name for name in members if name.endswith('.dist-info/RECORD'))
    record = record_bytes(members)
    installed_record = Path(distribution.locate_file(record_name)).read_bytes()
    source_receipt_path = quality_runtime.quality_receipt_path(GOMETRY_ROOT)
    source_receipt = (
        quality_runtime.read_quality_receipt(GOMETRY_ROOT)
        if not release and source_receipt_path.is_file()
        else None
    )
    source_wheel = None
    if installed_record != record:
        if (
            source_receipt is not None
            and Path(source_receipt['package_root']).resolve() == package_root
            and source_receipt['python_members'] == python_members
        ):
            source_wheel = GOMETRY_ROOT.parent / source_receipt['wheel']['path']
        else:
            raise AssertionError(
                'installed gometry RECORD is stale and no matching producer wheel is available'
            )
    if source_wheel is None:
        wheel = archive_directory / f'gometry-{distribution.version}-{tag}.whl'
        if release:
            # The installed RECORD covers installer metadata too. It has already
            # been checked above, but these files are not distribution payloads.
            dist_info = Path(record_name).parent
            for name in ('INSTALLER', 'REQUESTED', 'direct_url.json', 'uv_cache.json'):
                members.pop((dist_info / name).as_posix(), None)
            record = record_bytes(members)
        members[record_name] = record
        with zipfile.ZipFile(wheel, 'w', compression=zipfile.ZIP_STORED) as archive:
            for name, payload in members.items():
                archive.writestr(name, payload)
        wheel_digest = artifact_common.sha256_file(wheel)
    else:
        wheel_digest = artifact_common.sha256_file(source_wheel)
        if wheel_digest != source_receipt['wheel']['sha256']:
            raise AssertionError('quality receipt wheel archive digest is corrupt')
        wheel = source_wheel
    content_directory = archive_directory / wheel_digest
    content_directory.mkdir()
    if source_wheel is None:
        wheel = wheel.rename(content_directory / wheel.name)
    else:
        local_wheel = content_directory / wheel.name
        local_wheel.symlink_to(wheel.resolve())
        wheel = local_wheel
    inspection = artifact_content.inspect_wheel(
        wheel,
        release=release,
        expected_prepared_inputs=prepared['files'],
    )
    extension_member, extension = inspection['extension_members'].popitem()
    if source_wheel is None and (
        artifact_content.wheel_python_members(inspection['members']) != python_members
    ):
        raise AssertionError(
            'synthetic wheel Python members differ from installed package'
        )
    if source_wheel is not None and (
        extension_member != source_receipt['wheel']['extension_member']
        or artifact_common._sha256_bytes(extension)
        != source_receipt['wheel']['extension_sha256']
    ):
        raise AssertionError('producer wheel extension differs from its receipt')
    if artifact_common.sha256_file(
        Path(_lib.__file__)
    ) != artifact_common._sha256_bytes(extension):
        raise AssertionError('quality fixture wheel differs from the loaded extension')
    # Quality receipts describe a dev build, not a release distribution. Admit
    # optimized, stripped bytes through the real wheel-subject path instead.
    if release:
        write_wheel_source_manifest(wheel, source, prepared, target)
        return RuntimeFixture(wheel, wheel, source, prepared, target)

    interpreter = runtime_artifact._runtime_interpreter()
    environment = os.environ.copy()
    for name in artifact_common.RELEASE_ENV_VARS:
        environment.pop(name, None)
    environment.pop('MATURIN_PEP517_ARGS', None)
    environment.update({
        'CARGO_BUILD_TARGET': target,
        'NIX_DONT_SET_RPATH': '1',
        f'NIX_DONT_SET_RPATH_{target.replace("-", "_")}': '1',
        'PYO3_PYTHON': interpreter['resolved_executable'],
    })
    dependencies = {
        'lock_sha256': artifact_common.sha256_file(workspace / 'Cargo.lock'),
        'required_sources': [{'name': 'artifact-fixture'}],
    }
    receipt = {
        'schema': 1,
        'kind': 'gometry-quality-runtime',
        'package_root': str(package_root),
        'profile': 'dev',
        'source': {
            **source,
            'cargo': dependencies,
        },
        'prepared_inputs': prepared,
        'build': {
            'profile': 'dev',
            'target': target,
            'raw_target_arch': target.split('-', 1)[0],
            'interpreter': interpreter,
            'compiler': {'observed_at': 'before-build', 'rustc_vv': 'artifact fixture'},
            'cargo': {'version': 'artifact fixture', 'dependencies': dependencies},
            'maturin_version': artifact_common.MATURIN_VERSION,
            'settings': quality_runtime.quality_settings(root, environment),
            'command': ['artifact-fixture'],
        },
        'wheel': {
            'path': wheel.relative_to(workspace).as_posix(),
            'filename': wheel.name,
            'sha256': wheel_digest,
            'generator': inspection['generator'],
            'extension_member': extension_member,
            'extension_sha256': artifact_common._sha256_bytes(extension),
        },
        'python_members': python_members,
    }
    path = quality_runtime.quality_receipt_path(root)
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps(receipt), encoding='utf-8')
    quality_runtime.read_quality_receipt(root)
    quality_runtime.validate_quality_producer_inputs(root, receipt)
    return RuntimeFixture(path, wheel.resolve(), source, prepared, target)
