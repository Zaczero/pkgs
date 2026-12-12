"""Admit and identify the Python process that produces a benchmark result."""

from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import platform
import selectors
import signal
import sys
import sysconfig
import subprocess
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any
from zipfile import ZipFile

if TYPE_CHECKING:
    from collections.abc import Callable

_GOMETRY_ROOT = Path(__file__).resolve().parents[2]
_TOOLS = _GOMETRY_ROOT / 'tools'
_DRIVERS = _GOMETRY_ROOT / 'benches' / 'drivers'
for _path in (_TOOLS, _DRIVERS):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from _artifact_common import _runtime_interpreter, sha256_file
from bench_doctor import (
    PACKAGES,
    _package_identity,
    _distribution_owned_paths,
    _ENGINE_LIBRARY_TOKENS,
    _native_library_paths,
    _run,
    _source_inputs_digest,
    _uv_lock_identity,
    benchmark_source_inputs_identity,
)
import quality_runtime
import release_artifact
import runtime_artifact
import source_artifact
from benchmark_identity import (
    IDENTITY_SCHEMA_VERSION,
    identity_for_arm,
    validate_producer_identity,
)
from benchmark_observation import validate_observation
from benchmark_evidence import expand_artifact, read_admission
from benchmark_evidence import identity_digest as identity_sha256


def _file_identity(path: Path) -> dict[str, Any]:
    resolved = path.resolve()
    return {
        'path': str(resolved),
        'sha256': sha256_file(resolved),
        'size_bytes': resolved.stat().st_size,
    }


def _distribution_identity(distribution: Any) -> dict[str, Any]:
    dist_info = Path(distribution._path)
    metadata = dist_info / 'METADATA'
    record = dist_info / 'RECORD'
    return {
        'name': 'gometry',
        'version': distribution.version,
        'location': str(Path(distribution.locate_file('')).resolve()),
        'metadata': _file_identity(metadata),
        'record': _file_identity(record) if record.is_file() else None,
        'record_available': record.is_file(),
    }


def _benchmark_libraries(
    packages: dict[str, Any], extension_path: Path
) -> list[dict[str, Any]]:
    owned_paths = {
        path
        for package in packages.values()
        for path in (_distribution_owned_paths(package['distribution']) or ())
    }
    engine_tokens = tuple(
        token for name in packages for token in _ENGINE_LIBRARY_TOKENS.get(name, ())
    )
    libraries = [
        _file_identity(path)
        for path in _native_library_paths()
        if str(path.resolve()) in owned_paths
        or path.resolve() == extension_path
        or any(token in path.name.lower() for token in engine_tokens)
    ]
    if not any(item['path'] == str(extension_path) for item in libraries):
        libraries.append(_file_identity(extension_path))
    return libraries


def default_subject_path(root: Path = _GOMETRY_ROOT) -> Path:
    return quality_runtime.quality_receipt_path(root).resolve()


def load_subject(
    receipt_path: Path | None = None,
    *,
    expected_receipt_sha256: str | None = None,
) -> dict[str, Any]:
    """Read a selected source-attributed wheel or prepared quality runtime."""
    selected_path = (
        default_subject_path() if receipt_path is None else receipt_path.resolve()
    )
    if selected_path.suffix == '.whl':
        digest = sha256_file(selected_path)
        if expected_receipt_sha256 is not None and digest != expected_receipt_sha256:
            raise AssertionError('selected benchmark wheel changed')
        manifest_path = selected_path.parent / source_artifact.SOURCE_MANIFEST_NAME
        manifest = json.loads(manifest_path.read_text())
        source = source_artifact.source_identity(manifest)
        with ZipFile(selected_path) as archive:
            members = [
                name
                for name in archive.namelist()
                if name.startswith('gometry/_lib.') and name.endswith(('.so', '.pyd'))
            ]
            if len(members) != 1:
                raise AssertionError(
                    'benchmark wheel must contain one native extension'
                )
            member = members[0]
            extension = hashlib.sha256()
            with archive.open(member) as stream:
                while chunk := stream.read(256 * 1024):
                    extension.update(chunk)
        wheel = {
            'filename': selected_path.name,
            'sha256': digest,
            'extension_member': member,
            'extension_sha256': extension.hexdigest(),
        }
        target = next(
            line.removeprefix('host: ')
            for line in source['toolchain']['rustc'].splitlines()
            if line.startswith('host: ')
        )
        runtime_receipt = {
            'kind': 'gometry-benchmark-wheel',
            'source': source,
            'wheel': wheel,
            'python_members': source['python_members'],
            'prepared_inputs': manifest['prepared_inputs']['files'],
            'build': {
                'profile': release_artifact.RELEASE_PROFILE,
                'target': target,
                'interpreter': _runtime_interpreter(),
            },
        }
        return {
            'kind': 'wheel',
            'path': str(selected_path),
            'receipt_sha256': digest,
            'profile': release_artifact.RELEASE_PROFILE,
            'source': source,
            'wheels': [wheel],
            'runtime_receipt': runtime_receipt,
        }
    if expected_receipt_sha256 is None:
        return release_artifact.validate_benchmark_receipt(selected_path)
    return release_artifact.read_benchmark_receipt(
        selected_path,
        expected_receipt_sha256,
    )


def package_root_for_subject(
    subject: dict[str, Any],
    explicit: Path | str | None = None,
) -> Path:
    """Resolve the exact parent directory that the child must prepend to PYTHONPATH."""
    if subject.get('kind') == 'quality':
        root = Path(subject['package_root']).resolve()
        if explicit is not None and Path(explicit).resolve() != root:
            raise AssertionError('explicit package root differs from quality receipt')
        return root
    if explicit is not None:
        return Path(explicit).resolve()
    spec = importlib.util.find_spec('gometry')
    origin = spec.origin if spec is not None else None
    if not isinstance(origin, str):
        raise TypeError(
            'wheel benchmark subjects require an explicit installed package root'
        )
    return Path(origin).resolve().parent.parent


def environment_for_subject(
    subject: dict[str, Any],
    package_root: Path,
    *,
    invocation_id: str,
    control: bool,
    base: dict[str, str] | None = None,
) -> dict[str, str]:
    """Build a child environment with its admitted package root explicitly selected."""
    environment = dict(os.environ if base is None else base)
    old_path = environment.get('PYTHONPATH')
    environment['PYTHONPATH'] = os.pathsep.join(
        item
        for item in (
            str(package_root.resolve()),
            # Safe-path interpreters omit the script directory; focused cases
            # import their observation and validation helpers from here.
            str(_GOMETRY_ROOT / 'benches' / 'cases'),
            old_path,
        )
        if item
    )
    environment['GOMETRY_BENCH_SUBJECT_PATH'] = str(Path(subject['path']).resolve())
    environment['GOMETRY_BENCH_SUBJECT_SHA256'] = subject['receipt_sha256']
    environment['GOMETRY_BENCH_PACKAGE_ROOT'] = str(package_root.resolve())
    environment['GOMETRY_BENCH_INVOCATION_ID'] = invocation_id
    reference = subject.get('run_admission')
    if reference is not None:
        environment['GOMETRY_BENCH_ADMISSION_PATH'] = reference['path']
        environment['GOMETRY_BENCH_ADMISSION_SHA256'] = reference['sha256']
    else:
        environment.pop('GOMETRY_BENCH_ADMISSION_PATH', None)
        environment.pop('GOMETRY_BENCH_ADMISSION_SHA256', None)
    if control:
        environment['GOMETRY_BENCH_CONTROL'] = '1'
    else:
        environment['GOMETRY_BENCH_CONTROL'] = '0'
    return environment


@dataclass(slots=True)
class BenchmarkRuntime:
    subject: dict[str, Any]
    admission: Any
    runtime: tuple[Any, Any, dict[str, Any]]
    receipt_path: Path
    receipt_sha256: str
    wheel_path: Path
    wheel_item: dict[str, Any]
    package_root: Path
    identity: dict[str, Any] | None = None
    run_admission: dict[str, Any] | None = None
    phase_seconds: dict[str, float] | None = None
    modules: dict[str, Any] | None = None

    def collect_identity(self) -> dict[str, Any]:
        started = time.perf_counter()
        if self.identity is not None:
            raise AssertionError('benchmark process identity was already collected')
        _, extension_module, _ = self.runtime
        extension_path = self.admission.extension_path
        extension = {
            **_file_identity(extension_path),
            'build_info': getattr(extension_module, '__build_info__', None),
        }
        build_info = extension['build_info']
        source = self.subject['source']
        expected_source = source.get('source_inputs_sha256')
        override = os.environ.get('GOMETRY_BENCH_SOURCE_INPUTS_SHA256')
        if override is not None and override != expected_source:
            raise AssertionError(
                'GOMETRY_BENCH_SOURCE_INPUTS_SHA256 differs from selected subject'
            )
        source_digest = benchmark_source_inputs_identity(
            build_info,
            None if self.run_admission is not None else _source_inputs_digest(),
            expected_source,
        )
        facade_identity = _file_identity(self.admission.facade_path)
        distribution = _distribution_identity(self.admission.distribution)
        packages = {
            name: identity
            for name in PACKAGES
            if name in sys.modules
            if (identity := _package_identity(name)) is not None
        }
        packages['gometry'] = {
            'available': True,
            'version': distribution['version'],
            'display_name': PACKAGES['gometry'],
            'module': facade_identity,
            'distribution': distribution,
            'native_libraries': [],
        }
        binding = {
            'kind': self.subject['kind'],
            'path': str(self.receipt_path),
            'sha256': self.receipt_sha256,
            'profile': self.admission.receipt['build']['profile'],
            'package_root': str(self.package_root),
            'facade': facade_identity,
            'extension': extension,
            'wheel': {
                'path': str(self.wheel_path),
                'filename': self.wheel_item['filename'],
                'archive': (
                    self.run_admission['wheel_archive']
                    if self.run_admission is not None
                    else _file_identity(self.wheel_path)
                ),
                'extension_member': self.wheel_item['extension_member'],
                'extension_sha256': self.wheel_item['extension_sha256'],
            },
            'distribution': distribution,
            'python_members': dict(self.admission.python_members),
        }
        if self.run_admission is not None:
            binding['admission_sha256'] = self.subject['run_admission']['sha256']
        if binding['wheel']['archive']['sha256'] != self.wheel_item['sha256']:
            raise AssertionError('selected benchmark wheel changed after admission')
        if (
            self.subject['kind'] == 'quality'
            and self.admission.package_root != self.package_root
        ):
            raise AssertionError('quality package root differs from runtime admission')

        native_libraries = _benchmark_libraries(packages, extension_path)
        native_libraries = [
            extension if item.get('path') == extension['path'] else item
            for item in native_libraries
        ]
        harness_commit = (
            self.run_admission['harness_commit']
            if self.run_admission is not None
            else _run(['git', 'rev-parse', 'HEAD'])
        )
        if not harness_commit:
            raise AssertionError('cannot identify benchmark harness commit')
        python_build = {
            'implementation': platform.python_implementation(),
            'version': platform.python_version(),
            'build': platform.python_build(),
            'debug': bool(sysconfig.get_config_var('Py_DEBUG')),
        }
        interpreter_binary = _file_identity(Path(sys.executable))
        if (
            self.run_admission is not None
            and interpreter_binary != self.run_admission['interpreter_binary']
        ):
            raise AssertionError('worker interpreter bytes differ from run admission')
        gil_probe = getattr(sys, '_is_gil_enabled', None)
        source_commit = source.get('commit')
        common = {
            'identity_schema_version': IDENTITY_SCHEMA_VERSION,
            'harness_commit': harness_commit,
            'source_inputs_sha256': source_digest,
            'extension': extension,
            'uv_lock': (
                self.run_admission['uv_lock']
                if self.run_admission is not None
                else _uv_lock_identity()
            ),
            'packages': packages,
            'loaded_native_libraries': native_libraries,
            'python': {
                'executable': sys.executable,
                'resolved_executable': str(Path(sys.executable).resolve()),
                'prefix': sys.prefix,
                'version': sys.version,
                'implementation': platform.python_implementation(),
                'cache_tag': sys.implementation.cache_tag,
                'ext_suffix': sysconfig.get_config_var('EXT_SUFFIX'),
                'gil_disabled': bool(sysconfig.get_config_var('Py_GIL_DISABLED')),
                'gil_enabled': bool(gil_probe()) if callable(gil_probe) else True,
                'build': python_build,
                'binary': interpreter_binary,
            },
            'runtime_binding': binding,
            'source_commit': source_commit,
            'source_receipt': (
                {
                    'path': binding['path'],
                    'sha256': binding['sha256'],
                }
                if source_commit is not None
                else None
            ),
            'source_wheel': (
                {
                    'filename': binding['wheel']['filename'],
                    'sha256': binding['wheel']['archive']['sha256'],
                    'extension_member': binding['wheel']['extension_member'],
                    'extension_sha256': binding['wheel']['extension_sha256'],
                }
                if source_commit is not None
                else None
            ),
        }
        validate_identity_for_subject(
            common,
            self.subject,
            side='A',
            row='benchmark-runtime',
            verify_archive=False,
        )
        self.identity = common
        self.modules = {
            name: module
            for name, module in tuple(sys.modules.items())
            if name.split('.', 1)[0] in packages
        }
        if self.phase_seconds is not None:
            self.phase_seconds['identity'] = time.perf_counter() - started
        return common

    def complete(self) -> dict[str, Any]:
        started = time.perf_counter()
        if self.identity is None:
            raise AssertionError(
                'benchmark process completed before identity collection'
            )
        if (
            self.run_admission is None
            and sha256_file(self.receipt_path) != self.receipt_sha256
        ):
            raise AssertionError('benchmark subject receipt changed during measurement')
        if self.run_admission is None and (
            sha256_file(self.wheel_path)
            != self.identity['runtime_binding']['wheel']['archive']['sha256']
        ):
            raise AssertionError('benchmark subject wheel changed during measurement')
        runtime_artifact.verify_runtime_completion(self.admission, self.runtime)
        if _file_identity(Path(sys.executable)) != self.identity['python']['binary']:
            raise AssertionError(
                'benchmark interpreter bytes changed during measurement'
            )
        if self.modules is not None and any(
            sys.modules.get(name) is not module for name, module in self.modules.items()
        ):
            raise AssertionError('benchmark module objects changed during measurement')
        for name, package in self.identity['packages'].items():
            if name != 'gometry' and _package_identity(name) != package:
                raise AssertionError(
                    f'benchmark package changed during measurement: {name}'
                )
        libraries = _benchmark_libraries(
            self.identity['packages'], self.admission.extension_path
        )
        expected_libraries = [
            {key: item[key] for key in ('path', 'sha256', 'size_bytes')}
            for item in self.identity['loaded_native_libraries']
        ]
        if libraries != expected_libraries:
            raise AssertionError(
                'benchmark native libraries changed during measurement'
            )
        if self.run_admission is not None:
            _verify_distribution(self.admission, self.run_admission)
            if (
                sha256_file(Path(self.subject['run_admission']['path']))
                != self.subject['run_admission']['sha256']
            ):
                raise AssertionError(
                    'benchmark run admission changed during measurement'
                )
        if self.phase_seconds is not None:
            self.phase_seconds['completion'] = time.perf_counter() - started
        return self.identity


def _inspect_subject(
    subject: dict[str, Any], selected_package_root: Path
) -> tuple[Any, Path, dict[str, Any]]:
    if subject['kind'] == 'wheel':
        runtime_receipt = {
            **subject['runtime_receipt'],
            'package_root': str(selected_package_root),
        }
        wheel_path = Path(subject['path'])
        wheel_item = runtime_receipt['wheel']
        admission = runtime_artifact.inspect_runtime_inputs(
            _GOMETRY_ROOT,
            expected_wheel=wheel_path,
            build_receipt=runtime_receipt,
        )
    else:
        runtime_receipt = subject['runtime_receipt']
        root = Path(subject['path']).parents[2]
        wheel = runtime_receipt['wheel']
        wheel_path = (root.parent / wheel['path']).resolve()
        wheel_item = {
            'filename': wheel['filename'],
            'sha256': wheel['sha256'],
            'extension_member': wheel['extension_member'],
            'extension_sha256': wheel['extension_sha256'],
        }
        admission = runtime_artifact.inspect_runtime_inputs(
            root,
            expected_wheel=wheel_path,
            build_receipt=runtime_receipt,
        )
    actual_package_root = admission.package_dir.parent.resolve()
    if actual_package_root != selected_package_root:
        raise AssertionError(
            'admitted Gometry package root differs from the selected path: '
            f'{actual_package_root} != {selected_package_root}'
        )
    return admission, wheel_path, wheel_item


def prepare_run_admission(
    subject: dict[str, Any], package_root: Path, path: Path
) -> dict[str, Any]:
    """Inspect shared artifacts once before any fresh benchmark workers start."""
    started = time.perf_counter()
    if 'run_admission' in subject:
        raise AssertionError('benchmark subject already belongs to a run admission')
    admission, wheel_path, _ = _inspect_subject(subject, package_root)
    record = {
        'kind': 'gometry-benchmark-admission',
        'subject': dict(subject),
        'runtime': runtime_artifact.admission_record(admission),
        'distribution': _distribution_identity(admission.distribution),
        'wheel_archive': _file_identity(wheel_path),
        'harness_commit': _run(['git', 'rev-parse', 'HEAD']),
        'uv_lock': _uv_lock_identity(),
        'interpreter_binary': _file_identity(Path(sys.executable)),
    }
    with path.open('x', encoding='utf-8') as stream:
        json.dump(record, stream, sort_keys=True, indent=2)
        stream.write('\n')
    subject['run_admission'] = {
        'path': str(path.resolve()),
        'sha256': sha256_file(path),
        'seconds': time.perf_counter() - started,
    }
    return record


def _verify_distribution(admission: Any, record: dict[str, Any]) -> None:
    if _distribution_identity(admission.distribution) != record['distribution']:
        raise AssertionError('worker distribution ownership differs from run admission')


def complete_run_admission(subject: dict[str, Any]) -> dict[str, float]:
    """Revalidate shared bytes and source evidence before accepting the run."""
    started = time.perf_counter()
    reference = subject['run_admission']
    path = Path(reference['path'])
    record = read_admission(path, reference['sha256'])
    original = record['subject']
    current = load_subject(
        Path(original['path']),
        expected_receipt_sha256=original['receipt_sha256'],
    )
    if current != original:
        raise AssertionError('benchmark subject evidence changed during run')
    admission, _, _ = _inspect_subject(
        current, Path(record['runtime']['package_dir']).parent
    )
    if runtime_artifact.admission_record(admission) != record['runtime']:
        raise AssertionError('benchmark artifact evidence changed during run')
    _verify_distribution(admission, record)
    if _uv_lock_identity() != record['uv_lock']:
        raise AssertionError('benchmark dependency lock changed during run')
    if _file_identity(Path(sys.executable)) != record['interpreter_binary']:
        raise AssertionError('benchmark interpreter bytes changed during run')
    return {'completion': time.perf_counter() - started}


def admit_runtime(
    receipt_path: Path | None = None,
    *,
    expected_receipt_sha256: str | None = None,
    package_root: Path | str | None = None,
) -> BenchmarkRuntime:
    started = time.perf_counter()
    record_path = os.environ.get('GOMETRY_BENCH_ADMISSION_PATH')
    record_digest = os.environ.get('GOMETRY_BENCH_ADMISSION_SHA256')
    if (record_path is None) != (record_digest is None):
        raise AssertionError('benchmark admission path and digest must be paired')
    record = None
    if record_path is not None:
        path = Path(record_path)
        assert record_digest is not None
        record = read_admission(path, record_digest)
        subject = dict(record['subject'])
        if (
            receipt_path is not None and str(receipt_path.resolve()) != subject['path']
        ) or (
            expected_receipt_sha256 is not None
            and expected_receipt_sha256 != subject['receipt_sha256']
        ):
            raise AssertionError('worker subject differs from run admission')
        subject['run_admission'] = {'path': str(path), 'sha256': record_digest}
        selected_package_root = package_root_for_subject(subject, package_root)
        admission = runtime_artifact.admitted_runtime_inputs(record['runtime'])
        if admission.package_dir.parent != selected_package_root:
            raise AssertionError('worker package root differs from run admission')
        _verify_distribution(admission, record)
        wheel_path = Path(record['wheel_archive']['path'])
        wheel_item = admission.receipt['wheel']
    else:
        subject = load_subject(
            receipt_path, expected_receipt_sha256=expected_receipt_sha256
        )
        selected_package_root = package_root_for_subject(subject, package_root)
        admission, wheel_path, wheel_item = _inspect_subject(
            subject, selected_package_root
        )
    runtime_artifact.check_runtime_resolution(admission)
    admitted = time.perf_counter()
    runtime = runtime_artifact.verify_admitted_runtime(admission)
    imported = time.perf_counter()
    return BenchmarkRuntime(
        subject=subject,
        admission=admission,
        runtime=runtime,
        receipt_path=Path(subject['path']),
        receipt_sha256=subject['receipt_sha256'],
        wheel_path=wheel_path,
        wheel_item=wheel_item,
        package_root=selected_package_root,
        run_admission=record,
        phase_seconds={'admission': admitted - started, 'import': imported - admitted},
    )


def validate_identity_for_subject(
    identity: dict[str, Any],
    subject: dict[str, Any],
    *,
    side: str,
    row: str,
    verify_archive: bool = True,
) -> dict[str, Any]:
    """Bind an actual-process identity to the selected receipt before timing."""
    binding = identity.get('runtime_binding')
    if not isinstance(binding, dict):
        raise TypeError('case process did not report runtime admission')
    reference = subject.get('run_admission')
    if reference is not None and binding.get('admission_sha256') != reference['sha256']:
        raise AssertionError('worker admission reference differs from selected run')
    if (
        binding.get('kind') != subject.get('kind')
        or binding.get('path') != subject.get('path')
        or binding.get('sha256') != subject.get('receipt_sha256')
    ):
        raise AssertionError(
            'case process runtime binding differs from selected subject'
        )
    if binding.get('python_members') != subject.get('python_members') and (
        binding.get('python_members') != subject.get('source', {}).get('python_members')
    ):
        raise AssertionError('case process Python members differ from selected subject')
    packages = identity.get('packages')
    gometry = packages.get('gometry') if isinstance(packages, dict) else None
    if not isinstance(gometry, dict):
        raise TypeError('case process identity has no gometry package')
    implementation = identity.get('implementation')
    arm = identity.get('arm')
    if implementation is not None or arm is not None:
        attributed = identity
        if (
            not isinstance(implementation, dict)
            or implementation.get('runtime') != 'gometry'
            or implementation.get('row') != row
            or not isinstance(arm, dict)
            or arm != {'side': side, 'row': row}
        ):
            raise AssertionError('case process identity has different arm attribution')
    else:
        attributed = identity_for_arm(
            identity,
            side=side,
            row=row,
            runtime='gometry',
            module=gometry['module'],
            distribution=gometry['distribution'],
            native_libraries=[
                {
                    key: identity['extension'][key]
                    for key in ('path', 'sha256', 'size_bytes')
                }
            ],
            native_library_status='identified',
            source_commit=identity.get('source_commit'),
            source_receipt=identity.get('source_receipt'),
            source_wheel=identity.get('source_wheel'),
        )
    validate_producer_identity(attributed)
    receipt_facts = release_artifact.match_benchmark_receipt(
        subject,
        identity['extension'],
        gometry['distribution'],
        runtime_binding=binding,
        verify_archive=verify_archive,
    )
    source_commit = attributed['implementation']['source_commit']
    source_receipt = attributed['implementation']['source_receipt']
    source_wheel = attributed['implementation']['source_wheel']
    if source_commit != receipt_facts['source_commit']:
        raise AssertionError('case process source commit differs from selected subject')
    if receipt_facts['source_commit'] is None:
        if source_receipt is not None or source_wheel is not None:
            raise AssertionError('unattributed producer contains receipt fields')
    elif source_receipt != {
        'path': receipt_facts['receipt_path'],
        'sha256': receipt_facts['receipt_sha256'],
    } or source_wheel != {
        'filename': receipt_facts['wheel_filename'],
        'sha256': receipt_facts['wheel_sha256'],
        'extension_member': receipt_facts['extension_member'],
        'extension_sha256': receipt_facts['extension_sha256'],
    }:
        raise AssertionError('case process source attribution differs from subject')
    return attributed


def _stop_controlled_process(process: subprocess.Popen[bytes]) -> None:
    try:
        os.killpg(process.pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait()


class ControlledCaseTimeout(SystemExit):
    """The controlled child exceeded its deadline and has been stopped."""


def run_controlled_process(
    command: list[str],
    *,
    case: Path,
    side: str,
    subject: dict[str, Any],
    package_root: Path,
    timeout: int,
    environment: dict[str, str] | None = None,
    pass_fds: tuple[int, ...] = (),
    result_path: Path | None = None,
    on_ready: Callable[[dict[str, Any]], None] | None = None,
    on_permission: Callable[[dict[str, Any]], None] | None = None,
    on_measurement_done: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Run one case through ready/permission/done before accepting its artifact."""
    invocation_id = (environment or {}).get(
        'GOMETRY_BENCH_INVOCATION_ID'
    ) or uuid.uuid4().hex
    row = str(case.resolve())
    child_environment = environment_for_subject(
        subject,
        package_root,
        invocation_id=invocation_id,
        control=True,
        base=environment,
    )
    child_environment['GOMETRY_BENCH_SIDE'] = side
    child_environment['GOMETRY_BENCH_ROW'] = row
    expected_case = {
        'path': row,
        'sha256': hashlib.sha256(case.read_bytes()).hexdigest(),
    }
    process = subprocess.Popen(
        command,
        cwd=_GOMETRY_ROOT,
        env=child_environment,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
        bufsize=0,
        pass_fds=pass_fds,
    )
    assert process.stdin is not None
    assert process.stdout is not None
    assert process.stderr is not None
    selector = selectors.DefaultSelector()
    stdout_fd = process.stdout.fileno()
    stderr_fd = process.stderr.fileno()
    for descriptor in (stdout_fd, stderr_fd):
        os.set_blocking(descriptor, False)
        selector.register(descriptor, selectors.EVENT_READ)
    buffers = {stdout_fd: bytearray(), stderr_fd: bytearray()}
    stdout_lines: list[bytes | bytearray] = []
    stderr_bytes = bytearray()
    ready: dict[str, Any] | None = None
    measurement_done: dict[str, Any] | None = None
    done: dict[str, Any] | None = None
    result_line: bytes | bytearray | None = None
    started_ns: int | None = None
    measurement_done_ns: int | None = None
    measurement_acknowledged = False
    ended_ns: int | None = None
    deadline = time.monotonic() + timeout

    def consume_stdout(line: bytes | bytearray) -> None:
        nonlocal ready, measurement_done, done, result_line
        try:
            payload = json.loads(line)
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            raise SystemExit(
                f'{case}: controlled case emitted non-JSON stdout: {line[:500]!r}'
            ) from error
        control = (
            payload.get('benchmark_control') if isinstance(payload, dict) else None
        )
        if isinstance(control, dict):
            if control.get('invocation_id') != invocation_id:
                raise SystemExit(f'{case}: controlled case invocation does not match')
            if control.get('type') == 'ready':
                if ready is not None or done is not None or result_line is not None:
                    raise SystemExit(f'{case}: duplicate or out-of-order ready record')
                if control.get('case') != expected_case:
                    raise SystemExit(f'{case}: controlled case source changed')
                identity = control.get('identity')
                if not isinstance(identity, dict):
                    raise SystemExit(f'{case}: ready record has no producer identity')
                try:
                    attributed = validate_identity_for_subject(
                        identity,
                        subject,
                        side=side,
                        row=row,
                        verify_archive=False,
                    )
                except (AssertionError, TypeError, ValueError) as error:
                    raise SystemExit(
                        f'{case}: case identity rejected before timing: {error}'
                    ) from error
                if attributed != identity:
                    raise SystemExit(f'{case}: ready identity changed during admission')
                ready = control
                if on_ready is not None:
                    on_ready(control)
                return
            if control.get('type') == 'measurement-done':
                if (
                    ready is None
                    or measurement_done is not None
                    or done is not None
                    or result_line is not None
                ):
                    raise SystemExit(
                        f'{case}: measurement completion arrived out of order'
                    )
                if (
                    control.get('pid') != ready.get('pid')
                    or control.get('case') != ready.get('case')
                    or control.get('identity_sha256')
                    != identity_sha256(ready['identity'])
                ):
                    raise SystemExit(
                        f'{case}: measurement completion differs from ready identity'
                    )
                measurement_done = control
                return
            if control.get('type') == 'done':
                if (
                    ready is None
                    or measurement_done is None
                    or not measurement_acknowledged
                    or done is not None
                    or result_line is not None
                ):
                    raise SystemExit(f'{case}: completion arrived out of order')
                if (
                    control.get('pid') != ready.get('pid')
                    or control.get('case') != ready.get('case')
                    or control.get('identity_sha256')
                    != identity_sha256(ready['identity'])
                ):
                    raise SystemExit(f'{case}: completion differs from ready identity')
                done = control
                return
            raise SystemExit(f'{case}: controlled case sent an unknown message')
        if done is None or result_path is not None or result_line is not None:
            raise SystemExit(f'{case}: result output arrived outside its completion')
        result_line = line

    try:
        while selector.get_map():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise subprocess.TimeoutExpired(command, timeout)
            for key, _mask in selector.select(remaining):
                descriptor = key.fd
                data = os.read(descriptor, 65536)
                if not data:
                    selector.unregister(descriptor)
                    pending = buffers[descriptor]
                    if descriptor == stdout_fd and pending:
                        line = bytes(pending)
                        stdout_lines.append(line)
                        consume_stdout(line)
                        pending.clear()
                    continue
                pending = buffers[descriptor]
                if descriptor == stderr_fd:
                    stderr_bytes.extend(data)
                    continue
                pending.extend(data)
                while b'\n' in pending:
                    line, _, remainder = pending.partition(b'\n')
                    pending[:] = remainder
                    stdout_lines.append(line + b'\n')
                    consume_stdout(line)
                    if ready is not None and started_ns is None:
                        if on_permission is not None:
                            on_permission(ready)
                        started_ns = time.monotonic_ns()
                        process.stdin.write(
                            json.dumps(
                                {
                                    'command': 'measure',
                                    'invocation_id': invocation_id,
                                },
                                sort_keys=True,
                            ).encode()
                            + b'\n'
                        )
                        process.stdin.flush()
                    if measurement_done is not None and measurement_done_ns is None:
                        measurement_done_ns = time.monotonic_ns()
                        if on_measurement_done is not None:
                            on_measurement_done(measurement_done)
                        process.stdin.write(
                            json.dumps(
                                {
                                    'command': 'measurement-done-ack',
                                    'invocation_id': invocation_id,
                                },
                                sort_keys=True,
                            ).encode()
                            + b'\n'
                        )
                        process.stdin.flush()
                        measurement_acknowledged = True
                    if done is not None and ended_ns is None:
                        ended_ns = time.monotonic_ns()
                        process.stdin.close()
        returncode = process.wait(timeout=max(0.0, deadline - time.monotonic()))
        stdout = b''.join(stdout_lines).decode(errors='replace')
        stderr = bytes(stderr_bytes).decode(errors='replace')
        if returncode != 0:
            # A traceback's final line leads with the rejection reason, then
            # may print paths long enough to fill the entire stderr tail.
            diagnostic = stderr.rstrip()
            final_line = diagnostic.rpartition('\n')[2]
            excerpt_size = 400
            if len(final_line) > 2 * excerpt_size:
                excerpt = f'{final_line[:excerpt_size]} … {final_line[-excerpt_size:]}'
            elif len(final_line) > excerpt_size:
                excerpt = final_line
            else:
                excerpt = diagnostic[-excerpt_size:]
            raise SystemExit(
                f'{case}: controlled case failed with status {returncode}; '
                f'stdout={stdout!r}; stderr={excerpt!r}'
            )
        if (
            ready is None
            or measurement_done is None
            or done is None
            or started_ns is None
            or measurement_done_ns is None
            or ended_ns is None
        ):
            raise SystemExit(
                f'{case}: controlled case omitted ready, measurement completion, or final completion'
            )
        if result_path is None:
            if result_line is None:
                raise SystemExit(f'{case}: controlled case omitted its observation')
            try:
                payload = json.loads(result_line)
            except json.JSONDecodeError as error:
                raise SystemExit(f'{case}: observation JSON is malformed') from error
            if (
                not isinstance(payload, dict)
                or 'observation' not in payload
                or set(payload) - {'observation', 'benchmark_evidence', 'phase_seconds'}
            ):
                raise SystemExit(f'{case}: case stdout contains an unexpected result')
        else:
            try:
                payload = json.loads(result_path.read_text(encoding='utf-8'))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
                raise SystemExit(
                    f'{case}: controlled case result file is unreadable: {error}'
                ) from error
        if not isinstance(payload, dict):
            raise SystemExit(f'{case}: controlled case result is not an object')
        reference = subject.get('run_admission')
        payload = expand_artifact(
            payload,
            (
                read_admission(Path(reference['path']), reference['sha256'])
                if reference is not None
                else None
            ),
            reference['sha256'] if reference is not None else None,
        )
        case_process = payload.get('case_process')
        identity = payload.get('producer_identity')
        if result_path is None:
            observation = payload.get('observation')
            if not isinstance(observation, dict):
                raise SystemExit(f'{case}: observation is malformed')
            case_process = observation.get('case_process')
            identity = observation.get('producer_identity')
            validate_observation(observation)
        if (
            not isinstance(case_process, dict)
            or case_process.get('pid') != ready.get('pid')
            or case_process.get('invocation_id') != invocation_id
            or case_process.get('case') != expected_case
            or case_process.get('identity_sha256') != identity_sha256(ready['identity'])
            or identity != ready['identity']
        ):
            raise SystemExit(
                f'{case}: final result differs from measured process identity'
            )
        return {
            'command': command,
            'returncode': returncode,
            'timeout': False,
            'elapsed_seconds': (ended_ns - started_ns) / 1_000_000_000,
            'started_monotonic_ns': started_ns,
            'measurement_done_monotonic_ns': measurement_done_ns,
            'ended_monotonic_ns': ended_ns,
            'stdout_tail': stdout[-10_000:],
            'stderr_tail': stderr[-10_000:],
            'case_stdout': stdout,
            'case_stderr': stderr,
            'case_process': case_process,
            'producer_identity': identity,
            'observation': payload.get('observation'),
            'result': payload,
        }
    except subprocess.TimeoutExpired as error:
        _stop_controlled_process(process)
        raise ControlledCaseTimeout(
            f'{case}: controlled case exceeded {timeout}s'
        ) from error
    except BaseException:
        if process.poll() is None:
            _stop_controlled_process(process)
        raise
    finally:
        selector.close()
        process.stdin.close()
        process.stdout.close()
        process.stderr.close()
