#!/usr/bin/env python3
"""Provision and validate the repository's pinned hosted AArch64 SDK."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import re
import secrets
import shlex
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path

# Cross-runtime installation reuses the source hash and Cargo selection on
# Windows too. Only the Linux SDK setup uses POSIX locking and signals.
if os.name == 'posix':
    import fcntl

ROOT = Path(__file__).resolve().parents[1]
EXPRESSION = ROOT / 'tools/aarch64-environment.nix'
FIXTURES = ROOT / 'tools/aarch64-sdk-tests'
DEFAULT_DESTINATION = ROOT / 'target/aarch64-environment'
DEFAULT_TIMEOUT = 1800
SCHEMA_VERSION = 1
TARGET_TRIPLE = 'aarch64-unknown-linux-gnu'
TARGET_LOADER = '/lib/ld-linux-aarch64.so.1'
RUNTIME_ARCHIVE_NAMES = {
    'runtime': 'libjai_runtime.a',
    'foreign_support': 'libjai_foreign_support.a',
    'i128_builtins': 'libjai_i128_builtins.a',
}
HANDLED_SIGNALS = (
    (
        signal.SIGALRM,
        signal.SIGINT,
        signal.SIGTERM,
        signal.SIGHUP,
    )
    if os.name == 'posix'
    else ()
)
LIBC_LINKER_SCRIPT = (
    'OUTPUT_FORMAT(elf64-littleaarch64)\n'
    'GROUP ( /lib/libc.so.6 /lib/libc_nonshared.a '
    'AS_NEEDED ( /lib/ld-linux-aarch64.so.1 ) )\n'
)
HOST_ARCHITECTURES = {
    'x86_64': ('x86_64-linux', 'Advanced Micro Devices X86-64'),
    'aarch64': ('aarch64-linux', 'AArch64'),
}
ROOT_NAMES = {
    'nixpkgs': 'source',
    'glibc': 'glibc',
    'headers': 'headers',
    'gcc': 'gcc',
    'libgcc': 'libgcc',
    'qemu-user': 'qemu',
    'xxhash': 'xxhash',
}

DEADLINE: float | None = None
ABORTING = False
COMMITTED = False
SPAWNING = False
DEFERRED_SIGNAL: int | None = None


class SetupError(Exception):
    pass


class DeadlineExceededError(SetupError):
    pass


class SetupInterruptedError(SetupError):
    pass


class CommandError(SetupError):
    def __init__(
        self,
        label: str,
        result: subprocess.CompletedProcess[str],
        expected_status: int,
    ):
        self.label = label
        self.result = result
        super().__init__(
            f'{label} exited with status {result.returncode}, expected {expected_status}'
        )


def report(message: str) -> None:
    print(f'setup-aarch64: {message}', file=sys.stderr, flush=True)


def local_build_diagnostic(output: str) -> str | None:
    for line in output.splitlines():
        lowered = line.lower()
        if 'build-offload:' in lowered and (
            'compiling locally' in lowered
            or 'local compilation' in lowered
            or 'compute is unreachable' in lowered
            or 'compute unavailable' in lowered
        ):
            return line.strip()
    return None


def remaining_time() -> float:
    global ABORTING
    if DEADLINE is None:
        raise RuntimeError('the setup deadline has not started')
    remaining = DEADLINE - time.monotonic()
    if remaining <= 0:
        ABORTING = True
        raise DeadlineExceededError('the setup deadline expired')
    return remaining


def stop_process_group(process: subprocess.Popen[str]) -> None:
    try:
        os.killpg(process.pid, signal.SIGTERM)
    except ProcessLookupError:
        pass

    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    process.wait()


def run(
    command: list[str | Path],
    *,
    label: str,
    capture: bool = False,
    env: dict[str, str] | None = None,
    expected_status: int = 0,
    reject_local_build: bool = False,
) -> subprocess.CompletedProcess[str]:
    global ABORTING, DEFERRED_SIGNAL, SPAWNING
    arguments = [str(argument) for argument in command]
    report(label)
    output = subprocess.PIPE if capture else sys.stderr
    process: subprocess.Popen[str] | None = None
    spawn_error: BaseException | None = None
    spawn_traceback = None
    try:
        SPAWNING = True
        try:
            process = subprocess.Popen(
                arguments,
                stdin=subprocess.DEVNULL,
                stdout=output,
                stderr=subprocess.PIPE if capture else sys.stderr,
                text=True,
                env=env,
                start_new_session=True,
            )
        # Any exception can unwind after process creation has started.
        except BaseException as error:
            spawn_error = error
            spawn_traceback = error.__traceback__
        finally:
            SPAWNING = False

        try:
            raise_deferred_signal()
        except (DeadlineExceededError, SetupInterruptedError) as cancellation:
            if spawn_error is not None:
                raise cancellation from spawn_error
            raise

        # Popen creation may not be interruptible while the OS or its exec
        # error-pipe wait is blocked. Enforce the same total deadline as soon
        # as construction returns and the process handle is owned.
        remaining_time()
        if spawn_error is not None:
            if isinstance(spawn_error, FileNotFoundError):
                raise SetupError(
                    f'required command {arguments[0]!r} is unavailable on PATH'
                ) from spawn_error
            raise spawn_error.with_traceback(spawn_traceback)
        assert process is not None
        while True:
            try:
                stdout, stderr = process.communicate(
                    timeout=min(30.0, remaining_time())
                )
                break
            except subprocess.TimeoutExpired as timeout_error:
                report(f'{label} is still running')
                if reject_local_build:
                    partial_stderr = timeout_error.stderr
                    if isinstance(partial_stderr, bytes):
                        text = partial_stderr.decode(errors='replace')
                    else:
                        text = partial_stderr or ''
                    diagnostic = local_build_diagnostic(text)
                    if diagnostic is not None:
                        ABORTING = True
                        stop_process_group(process)
                        raise SetupError(
                            'offloaded target compilation reported local compilation; '
                            f'refusing to publish runtime archives: {diagnostic}'
                        ) from timeout_error
    except DeadlineExceededError as error:
        ABORTING = True
        if process is not None:
            stop_process_group(process)
        DEFERRED_SIGNAL = None
        raise DeadlineExceededError(
            f'{label} exceeded the total setup deadline'
        ) from error
    except BaseException as error:
        ABORTING = True
        if process is not None:
            stop_process_group(process)
        DEFERRED_SIGNAL = None
        if (
            spawn_error is not None
            and isinstance(error, SetupInterruptedError)
            and error.__cause__ is None
        ):
            raise error from spawn_error
        raise
    assert process is not None

    result = subprocess.CompletedProcess(arguments, process.returncode, stdout, stderr)
    if reject_local_build:
        diagnostic = local_build_diagnostic(result.stderr or '')
        if diagnostic is not None:
            raise SetupError(
                'offloaded target compilation reported local compilation; '
                f'refusing to publish runtime archives: {diagnostic}'
            )
    if result.returncode != expected_status:
        if capture:
            if result.stdout:
                print(result.stdout, file=sys.stderr, end='', flush=True)
            if result.stderr:
                print(result.stderr, file=sys.stderr, end='', flush=True)
        raise CommandError(label, result, expected_status)
    return result


def handle_deadline(_signum: int, _frame: object) -> None:
    handle_signal_number(signal.SIGALRM)


def handle_signal(signum: int, _frame: object) -> None:
    handle_signal_number(signum)


def handle_signal_number(signum: int) -> None:
    global DEFERRED_SIGNAL
    if COMMITTED or ABORTING:
        return
    if SPAWNING or DEFERRED_SIGNAL is not None:
        if DEFERRED_SIGNAL is None:
            DEFERRED_SIGNAL = signum
        return
    raise_signal(signum)


def raise_signal(signum: int) -> None:
    global ABORTING, DEFERRED_SIGNAL
    ABORTING = True
    DEFERRED_SIGNAL = None
    if signum == signal.SIGALRM:
        raise DeadlineExceededError('the setup deadline expired')
    name = signal.Signals(signum).name
    raise SetupInterruptedError(f'cancelled by {name}')


def raise_deferred_signal() -> None:
    if DEFERRED_SIGNAL is not None:
        raise_signal(DEFERRED_SIGNAL)


def install_deadline(seconds: int) -> None:
    global DEADLINE
    DEADLINE = time.monotonic() + seconds
    for signum in HANDLED_SIGNALS:
        handler = handle_deadline if signum == signal.SIGALRM else handle_signal
        signal.signal(signum, handler)
    signal.setitimer(signal.ITIMER_REAL, seconds)


def clear_deadline() -> None:
    signal.setitimer(signal.ITIMER_REAL, 0)


def host_system() -> tuple[str, str]:
    if sys.platform != 'linux':
        raise SetupError('the AArch64 Linux-user SDK setup requires a Linux host')
    machine = platform.machine()
    try:
        return HOST_ARCHITECTURES[machine]
    except KeyError as error:
        raise SetupError(
            f'unsupported host architecture {machine!r}; use x86-64 or AArch64 Linux'
        ) from error


def find_tool(name: str, *overrides: str) -> Path:
    source = next((key for key in overrides if os.environ.get(key)), None)
    selected = os.environ[source] if source else name
    if '/' in selected:
        candidate = Path(selected).expanduser()
        if not candidate.is_absolute():
            candidate = Path.cwd() / candidate
        candidate = Path(os.path.abspath(candidate))
    else:
        found = shutil.which(selected)
        candidate = Path(os.path.abspath(found)) if found else Path(selected)
    if not candidate.is_file() or not os.access(candidate, os.X_OK):
        raise SetupError(
            f'cannot execute {selected!r} selected from {source or "PATH"}; '
            'install the tool or set JAI_CLANG to a compatible Clang executable'
            if name == 'clang'
            else f'cannot find executable {name!r} on PATH'
        )
    return candidate


def parse_arguments() -> argparse.Namespace:
    class FixedWidthHelpFormatter(argparse.HelpFormatter):
        def __init__(self, prog: str, **kwargs: object):
            super().__init__(prog, width=88, **kwargs)

    parser = argparse.ArgumentParser(
        prog='tools/setup-aarch64.sh',
        description="Set up and validate the repository's pinned hosted AArch64 Linux runtime environment.",
        epilog="""Requires Linux, Nix, Python 3, a Clang with AArch64 Linux support,
ld.lld, and llvm-readelf on PATH. Set JAI_CLANG to select Clang explicitly;
otherwise setup and its execution fixtures use the project shell's
JAI_AARCH64_CLANG default, then clang from PATH. Package outputs come only from
cache.nixos.org and local Nix builds are disabled. The pinned nixpkgs source
archive may be fetched by Nix.

The default destination is the worktree's target/aarch64-environment. It is an
atomic symlink to a generation containing sdk.json, bin/qemu-aarch64, sysroot/,
and the target-qualified runtime archives. Setup builds those archives with one
ordinary offloaded Cargo target build. The default total monotonic deadline is
1800 seconds, including lock wait, Nix evaluation and cache acquisition,
compiler probes, runtime archive production, and QEMU execution. Process
creation can delay cancellation while the operating system or Python's
exec-error-pipe wait is blocked; setup checks the same deadline as soon as
process creation returns, then terminates and reaps the owned child before
reporting failure.

Compile with --target=aarch64-unknown-linux-gnu, --sysroot=SDK/sysroot,
--gcc-toolchain=SDK/sysroot/usr, and -fuse-ld=lld. Run a program with
SDK/bin/qemu-aarch64 -L SDK/sysroot
-E LD_LIBRARY_PATH=SDK/sysroot/lib PROGRAM.""",
        formatter_class=FixedWidthHelpFormatter,
    )
    parser.add_argument(
        '--destination',
        type=Path,
        default=DEFAULT_DESTINATION,
        metavar='PATH',
        help='publish the SDK here (default: worktree/target/aarch64-environment)',
    )
    parser.add_argument(
        '--timeout',
        type=int,
        default=DEFAULT_TIMEOUT,
        metavar='SECONDS',
        help=f'set the positive total setup deadline (default: {DEFAULT_TIMEOUT})',
    )
    arguments = parser.parse_args()
    if arguments.timeout <= 0:
        parser.error('--timeout must be a positive number of seconds')
    return arguments


def normalized_destination(path: Path) -> Path:
    expanded = path.expanduser()
    absolute = Path(os.path.abspath(expanded))
    parent = absolute.parent.resolve()
    parent.mkdir(parents=True, exist_ok=True)
    return parent / absolute.name


def managed_directory(destination: Path) -> Path:
    return destination.parent / f'.{destination.name}.generations'


def lock_destination(destination: Path) -> int:
    lock_path = destination.parent / f'.{destination.name}.setup.lock'
    flags = os.O_CREAT | os.O_RDWR
    if hasattr(os, 'O_NOFOLLOW'):
        flags |= os.O_NOFOLLOW
    try:
        descriptor = os.open(lock_path, flags, 0o600)
    except OSError as error:
        raise SetupError(f'cannot open setup lock {lock_path}: {error}') from error
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
    except BaseException as error:
        os.close(descriptor)
        if isinstance(error, OSError):
            raise SetupError(
                f'cannot acquire setup lock {lock_path}: {error}'
            ) from error
        raise
    return descriptor


def ensure_managed_directory(path: Path, destination: Path) -> None:
    created = False
    try:
        path.mkdir()
        created = True
    except FileExistsError:
        if not path.is_dir() or path.is_symlink():
            raise SetupError(
                f'managed generation path is not a directory: {path}'
            ) from None

    marker = path / '.owner.json'
    expected = {'schema': SCHEMA_VERSION, 'destination': str(destination)}
    serialized = json.dumps(expected, sort_keys=True, indent=2) + '\n'
    if created:
        try:
            with marker.open('x', encoding='utf-8') as file:
                file.write(serialized)
                file.flush()
                os.fsync(file.fileno())
        except BaseException:
            try:
                marker.unlink(missing_ok=True)
                path.rmdir()
            except OSError:
                pass
            raise
    else:
        try:
            if marker.is_symlink():
                raise OSError('owner marker must not be a symlink')
            current = json.loads(marker.read_text(encoding='utf-8'))
        except (OSError, json.JSONDecodeError) as error:
            raise SetupError(
                f'refusing to use unowned generation directory {path}; '
                'its .owner.json marker is missing or invalid'
            ) from error
        if current != expected:
            raise SetupError(
                f'generation directory {path} belongs to another destination'
            )


def store_components(identity: dict[str, object]) -> dict[str, str]:
    raw_components = identity.get('components')
    if not isinstance(raw_components, dict):
        raise SetupError('Nix expression did not return a components object')
    expected_keys = {'glibc', 'headers', 'gcc', 'libgcc', 'qemu', 'xxhash'}
    if set(raw_components) != expected_keys:
        raise SetupError(
            'Nix expression returned an unexpected component set: '
            + ', '.join(sorted(str(key) for key in raw_components))
        )
    components = {str(name): str(path) for name, path in raw_components.items()}
    source = identity.get('source')
    if not isinstance(source, str):
        raise SetupError('Nix expression did not return the pinned nixpkgs source')
    if identity.get('targetSystem') != 'aarch64-linux':
        raise SetupError('Nix expression did not select the aarch64-linux target')
    versions = identity.get('versions')
    if not isinstance(versions, dict) or not all(
        isinstance(versions.get(name), str)
        for name in ('glibc', 'gcc', 'qemu', 'xxhash')
    ):
        raise SetupError('Nix expression did not return the package versions')
    for name, path in [('nixpkgs', source), *components.items()]:
        if not path.startswith('/nix/store/'):
            raise SetupError(f'Nix returned a non-store path for {name}: {path}')
    return {
        'nixpkgs': source,
        'glibc': components['glibc'],
        'headers': components['headers'],
        'gcc': components['gcc'],
        'libgcc': components['libgcc'],
        'qemu-user': components['qemu'],
        'xxhash': components['xxhash'],
    }


def sdk_manifest(
    components: dict[str, str], runtime_source_hash: str
) -> dict[str, object]:
    return {
        'schema': SCHEMA_VERSION,
        'components': components,
        'runtime': {
            'target': TARGET_TRIPLE,
            'source_hash_xxh3': runtime_source_hash,
        },
    }


def acquire_hash_tool_root(nix: Path, generations: Path, store_path: str) -> Path:
    root = generations / '.runtime-hash-tool'
    if root.is_symlink():
        if os.readlink(root) != store_path:
            raise SetupError(f'unexpected existing runtime hash-tool root: {root}')
    elif root.exists():
        raise SetupError(f'refusing to replace unowned runtime hash-tool path: {root}')
    else:
        run(
            [
                nix,
                'build',
                '--max-jobs',
                '0',
                '--option',
                'builders',
                '',
                '--option',
                'fallback',
                'false',
                '--option',
                'substituters',
                'https://cache.nixos.org/',
                '--out-link',
                root,
                store_path,
            ],
            label='acquiring the pinned XXH3 source hasher',
        )
    if not root.is_symlink() or os.readlink(root) != store_path:
        raise SetupError(f'Nix did not create the exact XXH3 tool root: {root}')
    return root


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
    repository: Path, xxhsum: Path, scratch_directory: Path, *, runner=run
) -> str:
    payload = runtime_source_payload(repository)
    with tempfile.TemporaryDirectory(
        prefix='.aarch64-runtime-source-', dir=scratch_directory
    ) as temporary:
        source = Path(temporary) / 'source-inputs.bin'
        source.write_bytes(payload)
        result = runner(
            [xxhsum, '-H3', '--tag', source],
            label='hashing AArch64 runtime sources with XXH3',
            capture=True,
        )
    # Old xxhsum releases use BSD format for XXH3, newer ones default to
    # GNU format. Request the same tagged record on both (Jammy and Nix).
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
        fields.get('target') != TARGET_TRIPLE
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
            f'usr/lib/gcc/{TARGET_TRIPLE}',
        ):
            if not (sysroot / relative).exists():
                return False
        gcc_root = sysroot / 'usr/lib/gcc' / TARGET_TRIPLE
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


def relocated_linker_script(path: Path) -> str | None:
    """Return the script with target-rooted library names, never rewrite ELF inputs."""
    if path.suffix != '.so' or not path.is_file():
        return None
    with path.open('rb') as stream:
        prefix = stream.read(4)
        if prefix == b'\x7fELF':
            return None
        contents = prefix + stream.read()
    if b'/nix/store/' not in contents:
        return None
    try:
        script = contents.decode('utf-8')
    except UnicodeDecodeError as error:
        raise SetupError(
            f'cannot relocate target linker script {path}: {error}'
        ) from error
    relocated = re.sub(r'/nix/store/[^/\s()]+/lib/', '/lib/', script)
    if '/nix/store/' in relocated:
        raise SetupError(f'target linker script retains a Nix store path: {path}')
    return relocated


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
    for directory, _subdirectories, filenames in os.walk(destination / 'lib'):
        for name in filenames:
            if not name.endswith('.so'):
                continue
            path = Path(directory) / name
            relocated = relocated_linker_script(path)
            if relocated is None:
                continue
            mode = stat.S_IMODE(path.stat().st_mode)
            path.chmod(mode | stat.S_IWUSR)
            try:
                path.write_text(relocated, encoding='utf-8')
            finally:
                path.chmod(mode)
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


def cargo_messages(output: str) -> list[dict[str, object]]:
    messages: list[dict[str, object]] = []
    for line_number, line in enumerate(output.splitlines(), start=1):
        if not line.startswith('{'):
            continue
        try:
            message = json.loads(line)
        except json.JSONDecodeError as error:
            raise SetupError(
                f'Cargo emitted invalid JSON at output line {line_number}: {error}'
            ) from error
        if not isinstance(message, dict):
            raise SetupError(
                f'Cargo emitted a non-object JSON message at line {line_number}'
            )
        messages.append(message)
    return messages


def build_target_runtime(
    generation: Path,
    identity: dict[str, object],
    expected_source_hash: str,
    clang: Path,
) -> None:
    components = identity['components']
    assert isinstance(components, dict)
    headers = Path(str(components['headers'])) / 'include'
    if not headers.is_dir():
        raise SetupError(f'target C headers are missing from the pinned SDK: {headers}')
    sysroot = generation / 'sysroot'
    flags = [
        f'--sysroot={sysroot}',
        f'--gcc-toolchain={sysroot / "usr"}',
        '-isystem',
        str(headers),
    ]
    environment = os.environ.copy()
    environment['CC_aarch64_unknown_linux_gnu'] = str(clang)
    environment['CFLAGS_aarch64_unknown_linux_gnu'] = shlex.join(flags)
    archiver = shutil.which('ar')
    if archiver is not None:
        environment['AR_aarch64_unknown_linux_gnu'] = archiver

    result = run(
        [
            'cargo',
            'build',
            '--locked',
            '-p',
            'jai_runtime_staticlib',
            '--target',
            TARGET_TRIPLE,
            '--message-format=json-render-diagnostics',
        ],
        label='building the target-qualified hosted AArch64 runtime archives',
        capture=True,
        env=environment,
        reject_local_build=True,
    )
    for line in (result.stderr or '').splitlines():
        if line.startswith('build-offload:'):
            report(line)
    messages = cargo_messages(result.stdout or '')

    artifacts = runtime_artifacts(messages, TARGET_TRIPLE)
    actual_source_hash = runtime_source_hash(
        ROOT, Path(generation / 'bin/xxhsum'), generation
    )
    if actual_source_hash != expected_source_hash:
        raise SetupError(
            'runtime sources changed while Cargo built the AArch64 archive set; '
            'rerun tools/setup-aarch64.sh'
        )
    install_target_runtime(generation, expected_source_hash, *artifacts)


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
    if (triple == TARGET_TRIPLE) != (expected_source_hash is not None):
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
    target_directory = generation / TARGET_TRIPLE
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
        TARGET_TRIPLE,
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
    report(f'staged target runtime archive set at {target_directory}')


def manifest_bytes(manifest: dict[str, object]) -> bytes:
    return (json.dumps(manifest, sort_keys=True, indent=2) + '\n').encode()


def generation_digest(manifest: dict[str, object]) -> str:
    return hashlib.sha256(manifest_bytes(manifest)).hexdigest()


def write_manifest(generation: Path, manifest: dict[str, object]) -> None:
    temporary = generation / f'.sdk.json.{secrets.token_hex(8)}'
    with temporary.open('xb') as file:
        file.write(manifest_bytes(manifest))
        file.flush()
        os.fsync(file.fileno())
    os.replace(temporary, generation / 'sdk.json')


def link_exact(destination: Path, source: str | Path) -> None:
    target = str(source)
    if destination.is_symlink():
        if os.readlink(destination) != target:
            raise SetupError(f'unexpected existing SDK link {destination}')
        return
    if destination.exists():
        raise SetupError(f'refusing to overwrite non-link SDK input {destination}')
    destination.symlink_to(target)


def validate_generation(
    generation: Path,
    manifest: dict[str, object],
    identity: dict[str, object],
) -> bool:
    if generation.is_symlink() or not generation.is_dir():
        return False
    try:
        if (generation / 'sdk.json').read_bytes() != manifest_bytes(manifest):
            return False
        roots = generation / 'gc-roots'
        for name, component in ROOT_NAMES.items():
            expected = str(manifest['components'][name])  # type: ignore[index]
            root = roots / component
            if not root.is_symlink() or os.readlink(root) != expected:
                return False

        components = identity['components']
        glibc = Path(components['glibc'])  # type: ignore[index]
        headers = Path(components['headers'])  # type: ignore[index]
        gcc = Path(components['gcc'])  # type: ignore[index]
        libgcc = Path(components['libgcc'])  # type: ignore[index]
        qemu = Path(components['qemu'])  # type: ignore[index]
        xxhash = Path(components['xxhash'])  # type: ignore[index]
        gcc_version = identity['versions']['gcc']  # type: ignore[index]
        sysroot = generation / 'sysroot'
        if os.readlink(generation / 'bin/qemu-aarch64') != str(
            qemu / 'bin/qemu-aarch64'
        ):
            return False
        if os.readlink(generation / 'bin/xxhsum') != str(xxhash / 'bin/xxhsum'):
            return False
        if os.readlink(sysroot / 'lib64') != 'lib':
            return False
        if os.readlink(sysroot / 'usr/include') != str(headers / 'include'):
            return False
        if os.readlink(
            sysroot / 'usr/lib/gcc' / TARGET_TRIPLE / str(gcc_version)
        ) != str(gcc / 'lib/gcc' / TARGET_TRIPLE / str(gcc_version)):
            return False
        if (sysroot / 'lib/libc.so').is_symlink():
            return False
        if (sysroot / 'lib/libc.so').read_text(encoding='utf-8') != LIBC_LINKER_SCRIPT:
            return False
        # Old SDKs linked additional GNU ld scripts straight into the store.
        # They may be replaced, but cannot be reused as relocatable sysroots.
        for member in (glibc / 'lib').glob('*.so'):
            if member.name == 'libc.so':
                continue
            script = relocated_linker_script(member)
            if script is not None:
                installed = sysroot / 'lib' / member.name
                if (
                    installed.is_symlink()
                    or installed.read_text(encoding='utf-8') != script
                ):
                    return False
        if os.readlink(sysroot / 'lib/libgcc_s.so.1') != str(
            libgcc / 'lib/libgcc_s.so.1'
        ):
            return False
        if os.readlink(sysroot / 'lib/libgcc_s.so') != 'libgcc_s.so.1':
            return False
        runtime = manifest['runtime']  # type: ignore[index]
        return (
            (glibc / 'lib/libc.so').is_file()
            and isinstance(runtime, dict)
            and runtime.get('target') == TARGET_TRIPLE
            and validate_runtime_bundle(
                generation / TARGET_TRIPLE,
                str(runtime.get('source_hash_xxh3', '')),
            )
        )
    except (KeyError, OSError, TypeError, ValueError):
        return False


def validate_published_destination(
    destination: Path,
    generations: Path,
    owner_marker: dict[str, object],
) -> Path | None:
    if not destination.is_symlink():
        if destination.exists():
            raise SetupError(
                f'refusing to replace existing non-symlink destination {destination}'
            )
        return None
    target = (destination.parent / os.readlink(destination)).resolve()
    try:
        target.relative_to(generations.resolve())
    except ValueError as error:
        raise SetupError(
            f'refusing to replace unowned SDK symlink {destination} -> {target}'
        ) from error
    marker = generations / '.owner.json'
    try:
        current_owner = json.loads(marker.read_text(encoding='utf-8'))
    except (OSError, json.JSONDecodeError) as error:
        raise SetupError(
            f'refusing to replace SDK symlink without an owned generation directory: {destination}'
        ) from error
    if current_owner != owner_marker:
        raise SetupError(f'generation directory {generations} belongs elsewhere')

    generation_owner = {
        'schema': SCHEMA_VERSION,
        'destination': str(destination),
        'generation': target.name,
    }
    try:
        if target.parent != generations.resolve():
            raise ValueError(
                'generation is not a direct child of its managed directory'
            )
        if (
            json.loads((target / '.owner.json').read_text(encoding='utf-8'))
            != generation_owner
        ):
            raise ValueError('generation owner marker does not match')
        manifest = json.loads((target / 'sdk.json').read_text(encoding='utf-8'))
        if not isinstance(manifest, dict) or manifest.get('schema') != SCHEMA_VERSION:
            raise ValueError('generation manifest has an unsupported schema')
        components = manifest.get('components')
        if not isinstance(components, dict) or set(components) not in (
            set(ROOT_NAMES),
            set(ROOT_NAMES) - {'xxhash'},
        ):
            raise ValueError('generation manifest has an unsupported shape')
        if not all(
            isinstance(path, str) and path.startswith('/nix/store/')
            for path in components.values()
        ):
            raise ValueError('generation manifest contains an invalid store path')
        for name, root_name in ROOT_NAMES.items():
            if name not in components:
                continue
            root = target / 'gc-roots' / root_name
            if not root.is_symlink() or os.readlink(root) != components[name]:
                raise ValueError(f'generation is missing its {name} GC root')
        if os.readlink(target / 'bin/qemu-aarch64') != (
            f'{components["qemu-user"]}/bin/qemu-aarch64'
        ):
            raise ValueError('generation has an invalid host runner')
        if os.readlink(target / 'sysroot/usr/include') != (
            f'{components["headers"]}/include'
        ):
            raise ValueError('generation has an invalid target headers link')
        if os.readlink(target / 'sysroot/lib64') != 'lib':
            raise ValueError('generation has an invalid target library link')
        if (target / 'sysroot/lib/libc.so').read_text(
            encoding='utf-8'
        ) != LIBC_LINKER_SCRIPT:
            raise ValueError('generation has an invalid target libc linker script')
        runtime = manifest.get('runtime')
        if 'xxhash' in components:
            source_hash = (
                runtime.get('source_hash_xxh3')
                if isinstance(runtime, dict) and runtime.get('target') == TARGET_TRIPLE
                else None
            )
            current_bundle = isinstance(source_hash, str) and validate_runtime_bundle(
                target / TARGET_TRIPLE, source_hash, for_replacement=True
            )
            legacy_bundle = isinstance(
                source_hash, str
            ) and validate_legacy_runtime_bundle_for_replacement(
                target / TARGET_TRIPLE, source_hash
            )
            if not current_bundle and not legacy_bundle:
                raise ValueError('generation has an invalid target runtime archive set')
            if not isinstance(runtime, dict) or runtime.get('target') != TARGET_TRIPLE:
                raise ValueError('generation manifest has an invalid target runtime')
            if os.readlink(target / 'bin/xxhsum') != (
                f'{components["xxhash"]}/bin/xxhsum'
            ):
                raise ValueError('generation has an invalid XXH3 source hasher')
        elif runtime is not None:
            raise ValueError('legacy SDK manifest unexpectedly names a target runtime')
    except (KeyError, OSError, TypeError, ValueError, json.JSONDecodeError) as error:
        raise SetupError(
            f'refusing to replace incomplete SDK symlink {destination} -> {target}: {error}'
        ) from error
    return target


def validate_legacy_runtime_bundle_for_replacement(
    target_directory: Path, expected_source_hash: str
) -> bool:
    try:
        receipt_path = target_directory / 'runtime.json'
        if (
            target_directory.is_symlink()
            or not target_directory.is_dir()
            or receipt_path.is_symlink()
            or not receipt_path.is_file()
        ):
            return False
        receipt = json.loads(receipt_path.read_text(encoding='utf-8'))
        if (
            not isinstance(receipt, dict)
            or set(receipt)
            != {
                'archives',
                'runtime_archive_identity',
                'rustc',
                'schema',
                'source_hash_xxh3',
                'target',
            }
            or receipt.get('schema') != SCHEMA_VERSION
            or receipt.get('target') != TARGET_TRIPLE
            or receipt.get('source_hash_xxh3') != expected_source_hash
            or not isinstance(receipt.get('rustc'), str)
            or not re.fullmatch(
                r'[0-9a-f]{64}', str(receipt.get('runtime_archive_identity', ''))
            )
            or receipt.get('archives') != RUNTIME_ARCHIVE_NAMES
        ):
            return False
        for filename in RUNTIME_ARCHIVE_NAMES.values():
            archive = target_directory / filename
            if (
                archive.is_symlink()
                or not archive.is_file()
                or archive.stat().st_size == 0
            ):
                return False
        sysroot = target_directory / 'sysroot'
        for relative in (
            'lib/ld-linux-aarch64.so.1',
            'lib/libc.so.6',
            'lib/libc.so',
            'lib/crt1.o',
            'lib/crti.o',
            'lib/crtn.o',
            f'usr/lib/gcc/{TARGET_TRIPLE}',
        ):
            if not (sysroot / relative).exists():
                return False
        gcc_root = sysroot / 'usr/lib/gcc' / TARGET_TRIPLE
        gcc_versions = [path for path in gcc_root.iterdir() if path.is_dir()]
        if len(gcc_versions) != 1:
            return False
        return all(
            (gcc_versions[0] / filename).is_file()
            for filename in ('libgcc.a', 'libgcc_eh.a')
        )
    except (OSError, TypeError, ValueError, json.JSONDecodeError):
        return False


def evaluate_identity(nix: Path, host: str) -> dict[str, object]:
    expression = (
        f'(import (builtins.toPath {json.dumps(str(EXPRESSION))})) '
        f'{{ hostSystem = {json.dumps(host)}; }}'
    )
    try:
        result = run(
            [nix, 'eval', '--impure', '--json', '--expr', expression],
            label=f'evaluating the pinned Nix package set for {host}',
            capture=True,
        )
    except CommandError as error:
        raise SetupError(
            'could not evaluate the pinned nixpkgs source; check Nix and its '
            'network access to the pinned source archive'
        ) from error
    try:
        value = json.loads(result.stdout)
    except (json.JSONDecodeError, TypeError) as error:
        raise SetupError('Nix evaluation did not return valid JSON') from error
    if not isinstance(value, dict) or value.get('hostSystem') != host:
        raise SetupError('Nix evaluation returned an unexpected host package set')
    return value


def acquire_components(
    nix: Path,
    generation: Path,
    components: dict[str, str],
) -> None:
    root_directory = generation / 'gc-roots'
    root_directory.mkdir()
    for name, store_path in components.items():
        root_path = root_directory / ROOT_NAMES[name]
        report(f'fetching pinned {name} from cache.nixos.org (local builds disabled)')
        try:
            run(
                [
                    nix,
                    'build',
                    '--max-jobs',
                    '0',
                    '--option',
                    'builders',
                    '',
                    '--option',
                    'fallback',
                    'false',
                    '--option',
                    'substituters',
                    'https://cache.nixos.org/',
                    '--out-link',
                    root_path,
                    store_path,
                ],
                label=f'acquiring {name}',
            )
        except CommandError as error:
            raise SetupError(
                f'could not acquire pinned component {name} from cache.nixos.org; '
                'package builds and fallback are disabled'
            ) from error
        if not root_path.is_symlink() or os.readlink(root_path) != store_path:
            raise SetupError(f'Nix did not create the expected GC root for {name}')


def verify_roots(nix_store: Path, components: dict[str, str], generation: Path) -> None:
    command = [nix_store, '--query', '--roots', *components.values()]
    result = run(command, label='verifying persistent Nix GC roots', capture=True)
    for name, store_path in components.items():
        root = generation / 'gc-roots' / ROOT_NAMES[name]
        expected = f'{root} -> {store_path}'
        if expected not in result.stdout.splitlines():
            raise SetupError(
                f'Nix does not report {root} as a GC root for {name}; '
                'the SDK generation cannot be safely published'
            )


def assemble_generation(
    generation: Path,
    identity: dict[str, object],
) -> None:
    paths = {name: Path(path) for name, path in identity['components'].items()}  # type: ignore[index]
    glibc = paths['glibc']
    headers = paths['headers'] / 'include'
    gcc_package = paths['gcc']
    libgcc = paths['libgcc'] / 'lib/libgcc_s.so.1'
    qemu = paths['qemu']
    xxhsum = paths['xxhash'] / 'bin/xxhsum'
    versions = identity['versions']  # type: ignore[assignment]

    gcc_root = gcc_package / 'lib/gcc' / TARGET_TRIPLE
    try:
        gcc_versions = list(gcc_root.iterdir())
    except OSError as error:
        raise SetupError(
            f'cannot inspect target GCC support files at {gcc_root}: {error}'
        ) from error
    if len(gcc_versions) != 1 or gcc_versions[0].name != versions['gcc']:
        raise SetupError(
            f'target GCC {gcc_package} has an unexpected layout under {gcc_root}: '
            f'{[path.name for path in gcc_versions]}'
        )
    gcc = gcc_versions[0]

    for label, path in [
        ('glibc', glibc),
        ('glibc headers', headers),
        ('target GCC', gcc),
        ('target libgcc', libgcc),
        ('host qemu-user', qemu),
        ('host XXH3 source hasher', xxhsum),
    ]:
        if not path.exists():
            raise SetupError(
                f'pinned {label} is missing after cache acquisition: {path}'
            )

    sysroot = generation / 'sysroot'
    (generation / 'bin').mkdir()
    (sysroot / 'lib').mkdir(parents=True)
    (sysroot / 'usr/lib/gcc' / TARGET_TRIPLE).mkdir(parents=True)
    link_exact(generation / 'bin/qemu-aarch64', qemu / 'bin/qemu-aarch64')
    link_exact(generation / 'bin/xxhsum', xxhsum)
    for member in (glibc / 'lib').iterdir():
        if member.name == 'libc.so':
            continue  # Validated and installed below.
        script = relocated_linker_script(member)
        if script is None:
            link_exact(sysroot / 'lib' / member.name, member)
        else:
            (sysroot / 'lib' / member.name).write_text(script, encoding='utf-8')
    link_exact(sysroot / 'lib64', 'lib')
    link_exact(sysroot / 'usr/include', headers)
    link_exact(sysroot / 'usr/lib/gcc' / TARGET_TRIPLE / gcc.name, gcc)
    link_exact(sysroot / 'lib/libgcc_s.so.1', libgcc)
    link_exact(sysroot / 'lib/libgcc_s.so', 'libgcc_s.so.1')
    for name in ('libgcc.a', 'libgcc_eh.a', 'crtbegin.o', 'crtend.o'):
        link_exact(sysroot / 'lib' / name, gcc / name)

    original_libc_script = glibc / 'lib/libc.so'
    try:
        original_script = original_libc_script.read_text(encoding='utf-8')
    except (OSError, UnicodeDecodeError) as error:
        raise SetupError(
            f'cannot read pinned glibc linker script {original_libc_script}'
        ) from error
    if 'OUTPUT_FORMAT(elf64-littleaarch64)' not in original_script:
        raise SetupError(
            f'pinned glibc linker script has an unexpected target format: {original_libc_script}'
        )
    (sysroot / 'lib/libc.so').write_text(LIBC_LINKER_SCRIPT, encoding='utf-8')


def checked_command(
    command: list[str | Path],
    *,
    label: str,
    expected_status: int = 0,
    contains: str | None = None,
    env: dict[str, str] | None = None,
) -> str:
    result = run(
        command,
        label=label,
        capture=True,
        env=env,
        expected_status=expected_status,
    )
    combined = (result.stdout or '') + (result.stderr or '')
    if contains is not None and contains not in combined:
        raise SetupError(f'{label} did not report {contains!r}\n{combined}')
    return combined


def validate_with_compiler(
    generation: Path,
    identity: dict[str, object],
    clang: Path,
    lld: Path,
    readelf: Path,
    host_elf_name: str,
) -> None:
    components = identity['components']  # type: ignore[assignment]
    versions = identity['versions']  # type: ignore[assignment]
    qemu = Path(components['qemu']) / 'bin/qemu-aarch64'
    sysroot = generation / 'sysroot'
    try:
        version = checked_command(
            [clang, '--version'], label=f'checking selected Clang {clang}'
        )
    except CommandError as error:
        raise SetupError(
            f'cannot run selected Clang {clang}; set JAI_CLANG to a compatible '
            'unwrapped Clang executable'
        ) from error
    first_line = (
        version.splitlines()[0] if version.splitlines() else 'version unavailable'
    )
    report(f'selected compiler: {clang} ({first_line})')

    qemu_version = checked_command(
        [qemu, '--version'], label='checking host qemu-aarch64'
    )
    if str(versions['qemu']) not in qemu_version:
        raise SetupError(
            f'pinned qemu-user {versions["qemu"]} does not match {qemu}: {qemu_version.strip()}'
        )
    qemu_elf = checked_command(
        [readelf, '-h', qemu],
        label='checking that qemu-aarch64 is a host executable',
    )
    if host_elf_name not in qemu_elf or 'ELF64' not in qemu_elf:
        raise SetupError(
            f'qemu-aarch64 is not an ELF64 {host_elf_name} host executable'
        )
    common = [
        clang,
        f'--target={TARGET_TRIPLE}',
        f'--sysroot={sysroot}',
        f'--gcc-toolchain={sysroot / "usr"}',
        '-fuse-ld=lld',
        '-O0',
        '-g',
        f'-Wl,--dynamic-linker={TARGET_LOADER}',
    ]
    compiler_env = os.environ.copy()
    compiler_env['PATH'] = f'{lld.parent}{os.pathsep}{compiler_env.get("PATH", "")}'
    compiler_failure = (
        f'AArch64 compiler probe failed for {clang}; set JAI_CLANG to an '
        'unwrapped Clang with AArch64 Linux support. A PATH wrapper that adds '
        'host headers, startup files, or libraries is not a cross toolchain.'
    )
    with tempfile.TemporaryDirectory(
        prefix='.aarch64-sdk-probe-', dir=generation.parent
    ) as temporary:
        scratch = Path(temporary)
        hello = scratch / 'hello'
        hosted = scratch / 'hosted'
        plugin = scratch / 'libprobe.so'
        missing_sysroot = scratch / 'missing-sysroot'
        missing_sysroot.mkdir()
        try:
            checked_command(
                [*common, FIXTURES / 'hello.c', '-o', hello],
                label='compiling the AArch64 startup and argv control',
                env=compiler_env,
            )
            checked_command(
                [
                    *common,
                    FIXTURES / 'hosted.c',
                    '-lm',
                    '-pthread',
                    '-ldl',
                    '-o',
                    hosted,
                ],
                label='compiling the pthread, TLS, dlopen, HFA, and callback controls',
                env=compiler_env,
            )
            checked_command(
                [
                    *common,
                    '-shared',
                    '-fPIC',
                    FIXTURES / 'plugin.c',
                    '-o',
                    plugin,
                ],
                label='compiling the AArch64 shared-library control',
                env=compiler_env,
            )
        except CommandError as error:
            raise SetupError(f'{compiler_failure}\n{error}') from error

        for name in ('crt1.o', 'libgcc.a', 'libgcc_eh.a'):
            result = run(
                [
                    clang,
                    f'--target={TARGET_TRIPLE}',
                    f'--sysroot={sysroot}',
                    f'--gcc-toolchain={sysroot / "usr"}',
                    f'-print-file-name={name}',
                ],
                label=f'resolving the target {name}',
                capture=True,
            )
            resolved = Path(result.stdout.strip())
            if not resolved.is_file():
                raise SetupError(
                    f'selected Clang cannot resolve target {name} from {sysroot}; '
                    f'set JAI_CLANG to an unwrapped AArch64-capable Clang. '
                    f'It returned {result.stdout.strip()!r}.'
                )

        elf = checked_command(
            [readelf, '-h', '-l', '-d', hosted],
            label='checking AArch64 ELF machine, interpreter, and loader paths',
        )
        if 'ELF64' not in elf or 'Machine:' not in elf or 'AArch64' not in elf:
            raise SetupError('the hosted control is not an ELF64 AArch64 executable')
        if TARGET_LOADER not in elf:
            raise SetupError(f'the hosted control does not request {TARGET_LOADER}')
        if '(RPATH)' in elf or '(RUNPATH)' in elf:
            raise SetupError(
                'the hosted control unexpectedly embeds a library search path'
            )

        runner = [qemu, '-L', sysroot, '-E', f'LD_LIBRARY_PATH={sysroot / "lib"}']
        checked_command(
            [*runner, hello, 'argument-ok'],
            label='running the AArch64 startup, argv, pointer-width, and exit-status control',
            expected_status=7,
            contains=(
                f'hello aarch64 glibc={versions["glibc"]} ptr=8 argc=2 arg=argument-ok'
            ),
        )
        checked_command(
            [*runner, hosted, plugin],
            label='running pthread, TLS, dlopen, HFA, and callback controls',
            contains='counter=20000 tls=11,22,91 hfa=2,4,6 callback=32',
        )
        checked_command(
            [qemu, '-L', missing_sysroot, hello],
            label='checking the missing target-loader diagnostic',
            expected_status=255,
            contains=TARGET_LOADER,
        )
        checked_command(
            [*runner, hosted, scratch / 'missing-library.so'],
            label='checking the missing shared-library diagnostic',
            expected_status=15,
            contains='dlopen:',
        )


def reusable_generation(
    generations: Path,
    manifest: dict[str, object],
    identity: dict[str, object],
    digest: str,
    published: Path | None,
) -> Path | None:
    candidates: list[Path] = []
    if published is not None and published.name.startswith(digest + '-'):
        candidates.append(published)
    candidates.extend(
        path
        for path in sorted(generations.glob(f'{digest}-*'))
        if path not in candidates
    )
    for generation in candidates:
        if validate_generation(generation, manifest, identity):
            return generation
    return None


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


def clean_unpublished_generation(generation: Path | None) -> None:
    if generation is None or not generation.exists():
        return
    try:
        shutil.rmtree(generation)
    except OSError as error:
        report(f'could not remove unpublished generation {generation}: {error}')


def perform_setup(arguments: argparse.Namespace) -> Path:
    install_deadline(arguments.timeout)
    host, host_elf_name = host_system()
    nix = find_tool('nix')
    nix_store = find_tool('nix-store')
    clang = find_tool('clang', 'JAI_CLANG', 'JAI_AARCH64_CLANG')
    lld = find_tool('ld.lld')
    readelf = find_tool('llvm-readelf')
    destination = normalized_destination(arguments.destination)
    generations = managed_directory(destination)
    lock_descriptor = lock_destination(destination)
    candidate: Path | None = None
    published = False
    try:
        owner_marker = {
            'schema': SCHEMA_VERSION,
            'destination': str(destination),
        }
        if not destination.is_symlink() and destination.exists():
            raise SetupError(
                f'refusing to replace existing non-symlink destination {destination}'
            )
        ensure_managed_directory(generations, destination)
        original_target = validate_published_destination(
            destination, generations, owner_marker
        )

        identity = evaluate_identity(nix, host)
        components = store_components(identity)
        hash_root = acquire_hash_tool_root(nix, generations, components['xxhash'])
        xxhsum = hash_root / 'bin/xxhsum'
        if not xxhsum.is_file() or not os.access(xxhsum, os.X_OK):
            raise SetupError(f'pinned XXH3 source hasher is missing: {xxhsum}')
        source_hash = runtime_source_hash(ROOT, xxhsum, generations)
        manifest = sdk_manifest(components, source_hash)
        digest = generation_digest(manifest)
        generation = reusable_generation(
            generations,
            manifest,
            identity,
            digest,
            original_target,
        )

        if generation is None:
            candidate = generations / f'{digest}-{secrets.token_hex(8)}'
            candidate.mkdir()
            owner = {
                'schema': SCHEMA_VERSION,
                'destination': str(destination),
                'generation': candidate.name,
            }
            (candidate / '.owner.json').write_text(
                json.dumps(owner, sort_keys=True, indent=2) + '\n',
                encoding='utf-8',
            )
            roots = dict(components.items())
            acquire_components(nix, candidate, roots)
            verify_roots(nix_store, roots, candidate)
            assemble_generation(candidate, identity)
            generation = candidate
            report(f'assembled unpublished SDK generation {generation}')
        else:
            report(f'reusing validated AArch64 SDK generation {generation}')
            verify_roots(nix_store, components, generation)

        validate_with_compiler(
            generation,
            identity,
            clang,
            lld,
            readelf,
            host_elf_name,
        )

        if candidate is not None:
            build_target_runtime(candidate, identity, source_hash, clang)
            write_manifest(candidate, manifest)
            if not validate_generation(candidate, manifest, identity):
                raise SetupError(
                    f'assembled SDK generation failed validation: {candidate}'
                )
        remaining_time()
        # The symlink swap and COMMITTED state form one cancellation boundary.
        blocked_signals = set(HANDLED_SIGNALS)
        previous_mask = signal.pthread_sigmask(signal.SIG_BLOCK, blocked_signals)
        try:
            remaining_time()
            publish(destination, generation, original_target)
            published = True
            global COMMITTED
            COMMITTED = True
            clear_deadline()
        finally:
            signal.pthread_sigmask(signal.SIG_SETMASK, previous_mask)
        report(f'published validated AArch64 SDK at {destination}')
        return destination
    finally:
        if candidate is not None and not published:
            clean_unpublished_generation(candidate)
        os.close(lock_descriptor)
        clear_deadline()


def main() -> int:
    arguments = parse_arguments()
    try:
        destination = perform_setup(arguments)
    except SetupError as error:
        clear_deadline()
        report(str(error))
        return 1
    except OSError as error:
        clear_deadline()
        report(str(error))
        return 1
    try:
        print(destination, flush=True)
    except BrokenPipeError:
        try:
            sys.stdout.close()
        except OSError:
            pass
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
