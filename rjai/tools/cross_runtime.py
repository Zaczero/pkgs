"""Select Cargo runtime artifacts, verify their identity and stage cross-target runtimes."""

from __future__ import annotations

import json
import os
import re
import secrets
import shutil
import signal
import stat
import subprocess
import tempfile
from contextlib import contextmanager
from pathlib import Path

AARCH64_TARGET = 'aarch64-unknown-linux-gnu'
RUNTIME_ARCHIVE_NAMES = {
    'runtime': 'libjai_runtime.a',
    'foreign_support': 'libjai_foreign_support.a',
    'i128_builtins': 'libjai_i128_builtins.a',
}
LIBC_LINKER_SCRIPT = (
    'OUTPUT_FORMAT(elf64-littleaarch64)\n'
    'GROUP ( /lib/libc.so.6 /lib/libc_nonshared.a '
    'AS_NEEDED ( /lib/ld-linux-aarch64.so.1 ) )\n'
)


class SetupError(Exception):
    pass


@contextmanager
def staging_deadline(seconds: int):
    """Bound a Linux cross-runtime operation without changing later signal handling."""

    def interrupt(signum, _frame):
        if signum == signal.SIGALRM:
            raise SetupError('AArch64 runtime staging timed out')
        raise SetupError(f'cancelled by {signal.Signals(signum).name}')

    signals = (signal.SIGALRM, signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
    previous = {sig: signal.signal(sig, interrupt) for sig in signals}
    try:
        signal.setitimer(signal.ITIMER_REAL, seconds)
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def runtime_source_files(repository: Path) -> list[Path]:
    manifest = repository / 'tools/aarch64-runtime-inputs.txt'
    try:
        entries = [
            line.strip()
            for line in manifest.read_text(encoding='utf-8').splitlines()
            if line.strip() and not line.lstrip().startswith('#')
        ]
    except OSError as error:
        raise SetupError(
            f'cannot read runtime input manifest {manifest}: {error}'
        ) from error
    files: set[Path] = set()
    for entry in entries:
        relative = Path(entry)
        if relative.is_absolute() or '..' in relative.parts:
            raise SetupError(f'invalid path in runtime input manifest: {entry!r}')
        source = repository / relative
        try:
            metadata = source.lstat()
        except OSError as error:
            raise SetupError(
                f'runtime build input is missing at {source}: {error}'
            ) from error
        if stat.S_ISLNK(metadata.st_mode):
            raise SetupError(f'runtime build input must not be a symlink: {source}')
        if stat.S_ISREG(metadata.st_mode):
            files.add(source)
            continue
        if not stat.S_ISDIR(metadata.st_mode):
            raise SetupError(
                f'runtime build input is not a regular file or directory: {source}'
            )
        for directory, subdirectories, filenames in os.walk(source, followlinks=False):
            base = Path(directory)
            for name in subdirectories:
                child = base / name
                if child.is_symlink():
                    raise SetupError(
                        f'runtime source directory contains a symlink: {child}'
                    )
            for name in filenames:
                child = base / name
                if child.is_symlink() or not child.is_file():
                    raise SetupError(f'runtime source is not a regular file: {child}')
                files.add(child)
    return sorted(files, key=lambda path: path.relative_to(repository).as_posix())


def runtime_source_payload(repository: Path) -> bytes:
    payload = bytearray(b'jai-aarch64-runtime-source-v1\0')
    for path in runtime_source_files(repository):
        relative = path.relative_to(repository).as_posix().encode('utf-8')
        contents = path.read_bytes()
        payload.extend(len(relative).to_bytes(8, 'big'))
        payload.extend(relative)
        payload.extend(len(contents).to_bytes(8, 'big'))
        payload.extend(contents)
    return bytes(payload)


def runtime_source_hash(
    repository: Path, xxhsum: Path, scratch_directory: Path, *, runner=None
) -> str:
    payload = runtime_source_payload(repository)
    with tempfile.TemporaryDirectory(
        prefix='.aarch64-runtime-source-', dir=scratch_directory
    ) as temporary:
        source = Path(temporary) / 'source-inputs.bin'
        source.write_bytes(payload)
        command = [xxhsum, '-H3', '--tag', source]
        if runner is None:
            result = subprocess.run(
                command, check=True, stdout=subprocess.PIPE, text=True
            )
        else:
            result = runner(
                command, label='hashing AArch64 runtime sources with XXH3', capture=True
            )
    # Old xxhsum releases use BSD format for XXH3, newer ones default to
    # GNU format. Request the same tagged record on both.
    match = re.fullmatch(
        r'XXH3 \(.*\) = ([a-fA-F0-9]{16})', (result.stdout or '').strip(), re.DOTALL
    )
    if match is None:
        raise SetupError(
            f'XXH3 returned an invalid runtime source digest: {result.stdout!r}'
        )
    return match.group(1).lower()


def runtime_receipt_path(target_directory: Path) -> Path:
    return target_directory / 'runtime.receipt'


def valid_runtime_receipt(
    receipt_path: Path,
    expected_source_hash: str | None = None,
    *,
    for_replacement: bool = False,
) -> bool:
    """Only replacement of an owned SDK can accept the former flat receipt."""
    fields: dict[str, str] = {}
    for line in receipt_path.read_text(encoding='utf-8').splitlines():
        key, separator, value = line.partition('=')
        if not separator or key in fields:
            return False
        fields[key] = value
    required = {
        'target',
        'source_hash_xxh3',
        'runtime_archive_identity',
        'runtime',
        'foreign_support',
        'i128_builtins',
    }
    if not for_replacement or 'runtime_source_identity' in fields:
        required.add('runtime_source_identity')
        if not re.fullmatch(r'[0-9a-f]{64}', fields.get('runtime_source_identity', '')):
            return False
    if set(fields) != required:
        return False
    if (
        fields.get('target') != AARCH64_TARGET
        or not re.fullmatch(r'[0-9a-f]{16}', fields['source_hash_xxh3'])
        or (
            expected_source_hash is not None
            and fields['source_hash_xxh3'] != expected_source_hash
        )
        or not re.fullmatch(r'[0-9a-f]{64}', fields.get('runtime_archive_identity', ''))
    ):
        return False
    return all(
        fields[name] == filename for name, filename in RUNTIME_ARCHIVE_NAMES.items()
    )


def validate_runtime_bundle(
    target_directory: Path, expected_source_hash: str, *, for_replacement: bool = False
) -> bool:
    try:
        if target_directory.is_symlink() or not target_directory.is_dir():
            return False
        receipt_path = runtime_receipt_path(target_directory)
        if receipt_path.is_symlink() or not receipt_path.is_file():
            return False
        if not valid_runtime_receipt(
            receipt_path, expected_source_hash, for_replacement=for_replacement
        ):
            return False
        for filename in RUNTIME_ARCHIVE_NAMES.values():
            path = target_directory / filename
            if path.is_symlink() or not path.is_file() or path.stat().st_size == 0:
                return False
        sysroot = target_directory / 'sysroot'
        for relative in (
            'lib/ld-linux-aarch64.so.1',
            'lib/libc.so.6',
            'lib/libc.so',
            'lib/crt1.o',
            'lib/crti.o',
            'lib/crtn.o',
            f'usr/lib/gcc/{AARCH64_TARGET}',
        ):
            if not (sysroot / relative).exists():
                return False
        gcc_root = sysroot / 'usr/lib/gcc' / AARCH64_TARGET
        gcc_versions = [path for path in gcc_root.iterdir() if path.is_dir()]
        if len(gcc_versions) != 1:
            return False
        for filename in ('libgcc.a', 'libgcc_eh.a'):
            path = gcc_versions[0] / filename
            if not path.is_file() or path.stat().st_size == 0:
                return False
    except (OSError, TypeError, ValueError, json.JSONDecodeError):
        return False
    return True


def copy_link_sysroot(source: Path, destination: Path) -> None:
    """Copy the target loader/link inputs as regular files for installation."""
    lib = source / 'lib'
    gcc = source / 'usr/lib/gcc'
    if destination.exists():
        raise SetupError(f'refusing to replace existing target sysroot: {destination}')
    destination.mkdir(parents=True)
    try:
        shutil.copytree(lib, destination / 'lib', symlinks=False)
        shutil.copytree(gcc, destination / 'usr/lib/gcc', symlinks=False)
    except OSError as error:
        raise SetupError(
            f'cannot stage target AArch64 sysroot from {source}: {error}'
        ) from error
    for directory, _subdirectories, files in os.walk(destination, topdown=True):
        directory_path = Path(directory)
        os.chmod(directory_path, stat.S_IMODE(directory_path.stat().st_mode) | 0o700)
        for name in files:
            path = Path(directory) / name
            if path.is_symlink() or not path.is_file():
                raise SetupError(
                    f'staged target sysroot contains a non-regular file: {path}'
                )
            with path.open('rb') as file:
                os.fsync(file.fileno())


def runtime_artifacts(
    messages: list[dict[str, object]], triple: str
) -> tuple[dict[str, Path], str, str]:
    """Select the Rust archive and C companions from the same Cargo capture."""
    outputs = [
        message.get('filenames')
        for message in messages
        if message.get('reason') == 'compiler-artifact'
        and isinstance(message.get('target'), dict)
        and message['target'].get('name') == 'jai_runtime_staticlib'
        and Path(str(message.get('manifest_path', ''))).parent.name
        == 'jai_runtime_staticlib'
        and 'staticlib' in message['target'].get('crate_types', [])
    ]
    filenames = outputs[0] if len(outputs) == 1 else None
    if not isinstance(filenames, list) or not all(
        isinstance(f, str) for f in filenames
    ):
        raise SetupError(
            f'Expected one jai_runtime_staticlib compiler-artifact with filenames '
            f'for {triple}; got {outputs!r}'
        )
    msvc = triple.endswith('-msvc')
    name = 'jai_runtime_staticlib.lib' if msvc else 'libjai_runtime_staticlib.a'

    def matches(path: Path) -> bool:
        if path.name == name:
            return True
        # Driver builds consume the hashed Cargo artifact dependency. Match
        # the filename to the enclosing unit, not just a filename prefix.
        unit = path.parent.parent.parent.name
        return (
            path.parent.parts[-2:] == ('artifact', 'staticlib')
            and re.fullmatch(r'[0-9a-f]{16}', unit) is not None
            and path.name == f'{Path(name).stem}-{unit}{Path(name).suffix}'
        )

    archives = [f for f in filenames if matches(Path(f))]
    if len(archives) != 1:
        raise SetupError(f'Expected one {name} for {triple}; got {filenames!r}')
    rust_archive = Path(archives[0])
    allowed = {rust_archive, Path(str(rust_archive) + '.cargo-sbom.json')}
    if msvc:
        allowed.add(rust_archive.with_suffix('.pdb'))
    paths = set(map(Path, filenames))
    if len(paths) != len(filenames) or not allowed.issuperset(paths):
        raise SetupError(
            f'Unexpected outputs beside {name} for {triple}: {filenames!r}'
        )

    runtime_records: list[dict[str, object]] = []
    for message in messages:
        out_directory = message.get('out_dir')
        if (
            message.get('reason') == 'build-script-executed'
            and isinstance(out_directory, str)
            and message.get('package_id', '').split('#')[0].endswith('/jai_runtime')
        ):
            runtime_records.append(message)
    matching = []
    for message in runtime_records:
        environment_values = message.get('env')
        if not isinstance(environment_values, list):
            continue
        variables = {
            pair[0]: pair[1]
            for pair in environment_values
            if isinstance(pair, list)
            and len(pair) == 2
            and all(isinstance(value, str) for value in pair)
        }
        if variables.get('JAI_RUNTIME_TARGET_TRIPLE') == triple:
            matching.append((message, variables))
    if len(matching) != 1:
        raise SetupError(
            f'Cargo reported {len(matching)} target-qualified jai_runtime build-script '
            f'records for {triple}; expected one. '
            f'Runtime build-script records: {runtime_records!r}'
        )
    runtime_record, variables = matching[0]
    out_directory = runtime_record.get('out_dir')
    if not isinstance(out_directory, str):
        raise SetupError("Cargo's target runtime build-script record has no out_dir")

    def identity(role: str) -> str:
        key = f'JAI_RUNTIME_{role}_IDENTITY'
        value = variables.get(key, '')
        if not re.fullmatch(r'[0-9a-f]{64}', value):
            raise SetupError(
                f"Cargo's target runtime record has missing or invalid {key}: {value!r}"
                f' (out_dir: {out_directory}). If reusing Cargo artifacts across '
                'checkouts, retry with fresh Cargo target and build directories.'
            )
        return value

    archive_paths = {
        'runtime': rust_archive,
        'foreign_support': Path(
            variables.get('JAI_RUNTIME_FOREIGN_SUPPORT_ARCHIVE', '')
        ),
        'i128_builtins': Path(variables.get('JAI_RUNTIME_I128_BUILTINS_ARCHIVE', '')),
    }
    for name, path in archive_paths.items():
        if not path.is_file() or path.stat().st_size == 0:
            raise SetupError(
                f"Cargo's target runtime record did not produce the exact {name} archive "
                f'reported at {path}'
            )
    if any(
        path.parent != Path(out_directory)
        for path in archive_paths.values()
        if path != rust_archive
    ):
        raise SetupError(
            "target C archive paths do not belong to Cargo's jai_runtime build-script out_dir"
        )
    return archive_paths, identity('ARCHIVE'), identity('SOURCE')


def write_runtime_receipt(
    target_directory: Path,
    triple: str,
    expected_source_hash: str | None,
    runtime_identity: str,
    source_identity: str,
    names: dict[str, str],
) -> None:
    if (triple == AARCH64_TARGET) != (expected_source_hash is not None):
        raise SetupError('only the Linux ARM64 runtime requires an XXH3 source hash')
    receipt_path = runtime_receipt_path(target_directory)
    with receipt_path.open('x', encoding='utf-8') as file:
        file.write(f'target={triple}\n')
        if expected_source_hash is not None:
            file.write(f'source_hash_xxh3={expected_source_hash}\n')
        file.write(f'runtime_archive_identity={runtime_identity}\n')
        file.write(f'runtime_source_identity={source_identity}\n')
        for name, archive in names.items():
            file.write(f'{name}={archive}\n')
        file.flush()
        os.fsync(file.fileno())


def install_target_runtime(
    generation: Path,
    expected_source_hash: str,
    archive_paths: dict[str, Path],
    runtime_identity: str,
    source_identity: str,
) -> None:
    """Install the runtime receipt, archives and relocatable linker sysroot."""
    target_directory = generation / AARCH64_TARGET
    if target_directory.exists():
        raise SetupError(
            f'refusing to replace target runtime directory: {target_directory}'
        )
    target_directory.mkdir()
    for name, source in archive_paths.items():
        destination = target_directory / RUNTIME_ARCHIVE_NAMES[name]
        shutil.copyfile(source, destination)
        with destination.open('rb') as file:
            os.fsync(file.fileno())
    copy_link_sysroot(generation / 'sysroot', target_directory / 'sysroot')

    write_runtime_receipt(
        target_directory,
        AARCH64_TARGET,
        expected_source_hash,
        runtime_identity,
        source_identity,
        RUNTIME_ARCHIVE_NAMES,
    )
    directory_fd = os.open(target_directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory_fd)
    finally:
        os.close(directory_fd)
    if not validate_runtime_bundle(target_directory, expected_source_hash):
        raise SetupError(
            f'staged AArch64 runtime archive set failed validation: {target_directory}'
        )


def manifest_bytes(manifest: dict[str, object]) -> bytes:
    return (json.dumps(manifest, sort_keys=True, indent=2) + '\n').encode()


def write_manifest(generation: Path, manifest: dict[str, object]) -> None:
    temporary = generation / f'.sdk.json.{secrets.token_hex(8)}'
    with temporary.open('xb') as file:
        file.write(manifest_bytes(manifest))
        file.flush()
        os.fsync(file.fileno())
    os.replace(temporary, generation / 'sdk.json')


def publish(destination: Path, generation: Path, original_target: Path | None) -> None:
    if destination.is_symlink():
        current_target = (destination.parent / os.readlink(destination)).resolve()
        if original_target is None or current_target != original_target:
            raise SetupError(
                f'SDK destination changed during setup; refusing to replace {destination}'
            )
        if current_target == generation.resolve():
            return
        temporary_link = destination.parent / (
            f'.{destination.name}.publish-{secrets.token_hex(8)}'
        )
        temporary_link.symlink_to(generation)
        try:
            os.replace(temporary_link, destination)
        finally:
            temporary_link.unlink(missing_ok=True)
    elif destination.exists():
        raise SetupError(
            f'refusing to replace a destination created during setup: {destination}'
        )
    else:
        if original_target is not None:
            raise SetupError(
                f'SDK destination was removed during setup; refusing to publish {destination}'
            )
        destination.symlink_to(generation)
