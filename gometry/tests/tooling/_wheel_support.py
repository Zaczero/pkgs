"""Helpers for constructing synthetic wheel records in tooling tests."""

from __future__ import annotations

import base64
import csv
import hashlib
import io
import json
import tarfile
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import _artifact_common as artifact_common
import runtime_artifact
import source_artifact

if TYPE_CHECKING:
    from pathlib import Path

    from benchmark_runtime import BenchmarkRuntime


@dataclass(frozen=True)
class RuntimeFixture:
    """An installed runtime represented by a private, unattributed benchmark subject."""

    subject_path: Path
    wheel_path: Path
    source: dict[str, Any]
    prepared_inputs: dict[str, Any]
    target: str

    def verify_loaded(self) -> BenchmarkRuntime:
        """Bind the already-imported test runtime to this subject's verified bytes."""
        # Consumers of this fixture install the benchmark support import path.
        import benchmark_runtime

        subject = benchmark_runtime.load_subject(self.subject_path)
        package_root = benchmark_runtime.package_root_for_subject(subject)
        admission, wheel_path, wheel_item = benchmark_runtime._inspect_subject(
            subject, package_root
        )
        # Unlike a benchmark child, pytest has already imported Gometry. The
        # post-import verifier checks those resident module paths and hashes.
        runtime = runtime_artifact.verify_admitted_runtime(admission)
        return benchmark_runtime.BenchmarkRuntime(
            subject=subject,
            admission=admission,
            runtime=runtime,
            receipt_path=self.subject_path.resolve(),
            receipt_sha256=subject['receipt_sha256'],
            wheel_path=wheel_path,
            wheel_item=wheel_item,
            package_root=package_root,
        )


def write_wheel_source_manifest(
    wheel: Path,
    source: dict[str, Any],
    prepared: dict[str, Any],
    target: str,
) -> None:
    """Create the null-commit source sidecar for a test-only wheel subject."""
    version = source['version']
    sdist_name = f'gometry-{version}.tar.gz'
    sdist = wheel.with_name(sdist_name)
    metadata = f'Metadata-Version: 2.4\nName: gometry\nVersion: {version}\n'.encode()
    with tarfile.open(sdist, 'w:gz') as archive:
        member = tarfile.TarInfo(f'gometry-{version}/PKG-INFO')
        member.size = len(metadata)
        archive.addfile(member, io.BytesIO(metadata))
    manifest = {
        'schema': source_artifact.SOURCE_MANIFEST_SCHEMA,
        'kind': 'gometry-source-manifest',
        'package': 'gometry',
        'commit': None,
        'source_inputs_format': artifact_common.SOURCE_INPUTS_FORMAT,
        'source_inputs_sha256': source['source_inputs_sha256'],
        'python_members': source['python_members'],
        'native_source_inputs_format': artifact_common.SOURCE_INPUTS_FORMAT,
        'native_source_inputs_sha256': source['native_source_inputs_sha256'],
        'prepared_inputs': prepared,
        'generated_output_hashes': prepared['files'],
        'sdist': {
            'filename': sdist_name,
            'sha256': artifact_common.sha256_file(sdist),
            'version': version,
        },
        'cargo': {
            'lock_preimage_sha256': 'a' * 64,
            'lock_normalized_sha256': 'b' * 64,
            'required_sources': [{'name': 'test fixture'}],
        },
        'toolchain': {
            'channel': 'nightly',
            'maturin': artifact_common.MATURIN_VERSION,
            'cargo': 'cargo fixture',
            'rustc': f'rustc fixture\nhost: {target}',
            'maturin_pep517_args': artifact_common.RELEASE_MATURIN_ARGS,
        },
    }
    source_artifact.validate_source_identity(source_artifact.source_identity(manifest))
    wheel.with_name(source_artifact.SOURCE_MANIFEST_NAME).write_text(
        json.dumps(manifest), encoding='utf-8'
    )


def record_digest(payload: bytes) -> str:
    encoded = base64.urlsafe_b64encode(hashlib.sha256(payload).digest())
    return 'sha256=' + encoded.rstrip(b'=').decode('ascii')


def record_bytes(
    members: dict[str, bytes],
    *,
    rows: list[tuple[str, str, str]] | None = None,
) -> bytes:
    if rows is None:
        record_name = next(
            name for name in members if name.endswith('.dist-info/RECORD')
        )
        existing = members[record_name]
        if existing:
            source_rows = csv.reader(
                io.StringIO(existing.decode('utf-8'), newline=''),
                strict=True,
            )
            rows = []
            recorded: set[str] = set()
            signatures = {
                name
                for name in members
                if name.endswith(('/RECORD.jws', '/RECORD.p7s'))
            }
            for row in source_rows:
                if len(row) != 3:
                    raise AssertionError('wheel RECORD rows must have three columns')
                name = row[0]
                if name == record_name:
                    rows.append((name, '', ''))
                    recorded.add(name)
                elif name in members and name not in signatures:
                    rows.append((
                        name,
                        record_digest(members[name]),
                        str(len(members[name])),
                    ))
                    recorded.add(name)
            rows.extend(
                (
                    name,
                    record_digest(members[name]),
                    str(len(members[name])),
                )
                for name in sorted(set(members) - recorded - signatures)
            )
        else:
            rows = [
                (name, record_digest(payload), str(len(payload)))
                for name, payload in sorted(members.items())
                if not name.endswith(('/RECORD.jws', '/RECORD.p7s'))
                and not name.endswith('/RECORD')
            ]
            rows.append((record_name, '', ''))
    stream = io.StringIO(newline='')
    writer = csv.writer(stream, lineterminator='\n')
    writer.writerows(rows)
    return stream.getvalue().encode('utf-8')
