"""Assemble fresh compiler distributions from stable, captured inputs."""

from __future__ import annotations

import hashlib
import json
import lzma
import os
import platform
import re
import runpy
import shlex
import shutil
import socket
import stat
import subprocess
import sys
import tarfile
import tempfile
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, replace
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable, Generator

RELEASE_LLVM_VERSION = '23.1.4'
BINDING_NOTICES = {'LLVM.txt', 'Clang.txt'}
RELEASE_LLVM_NOTICE = f'lib/jai/licenses/LLVM-{RELEASE_LLVM_VERSION}.txt'
# llvm/LICENSE.TXT from the llvmorg-23.1.4 tag (not clang/LICENSE.TXT).
RELEASE_LLVM_NOTICE_SHA256 = (
    '8d85c1057d742e597985c7d4e6320b015a9139385cff4cbae06ffc0ebe89afee'
)
# lld/LICENSE.TXT has different legacy attribution from llvm/LICENSE.TXT.
RELEASE_LLD_NOTICE = f'LLD-{RELEASE_LLVM_VERSION}.txt'
RELEASE_LLD_NOTICE_SHA256 = (
    'f7891568956e34643eb6a0db1462db30820d40d7266e2a78063f2fe233ece5a0'
)
# Executable members of the same authenticated release archive as libclang.
RELEASE_CHILD_TOOLS = {
    'lld-linux': '0f8d53acaf6ff4990506a26739c12fb90315fdcc0430ec4c305ca75115774d4b',
    'llvm-ar': 'b4a89f7b23b7b8bc552a2250fc7a76557391d79dce97ab8b454ac405cd6b6a5a',
}
STATIC_COMPILER_RECEIPT = 'lib/jai/static-llvm.sha256'
DEV_ARCHIVE_DIAGNOSTIC = (
    'development archive: use stage-release to produce a release candidate'
)
BINDING_PARSER_LIBRARY = f'lib/libclang.so.{RELEASE_LLVM_VERSION}'
BINDING_PARSER_RESOURCES = 'lib/clang/23'
# Selected regular members of the authenticated LLVM 23.1.4 Linux X64 archive.
BINDING_PARSER_SHA256 = (
    '8a03b201bb15a628412c815e76e72ad0d5460cf9ae76637aace6e05f91882bf7'
)
BINDING_HEADERS_SHA256 = (
    '18b182d3296bb6fdb75800eadbf1f57419c7ce414a5bf1bc35c86dc015e2f31c'
)
BINDING_PARSER_PREFIX = PurePosixPath('lib/jai/binding-parser')
BINDING_PARSER_INSTALLED_LIBRARY = BINDING_PARSER_PREFIX / 'lib/libclang.so.23.1'
# MiB ceilings for the stripped, pinned LLVM members, not the compiler.
STRIPPED_LLVM_MIB = {
    PurePosixPath('bin/lld-linux'): 140,
    PurePosixPath('bin/llvm-ar'): 45,
    BINDING_PARSER_INSTALLED_LIBRARY: 144,
}
BINDING_PARSER_INSTALLED_RESOURCES = BINDING_PARSER_PREFIX / BINDING_PARSER_RESOURCES
BINDING_PARSER_CONFIG = PurePosixPath(
    'modules/Bindings_Generator/parser_distribution.jai'
)
BINDING_PARSER_NOTICE_PATH = PurePosixPath('lib/jai/licenses/binding-parser')
BINDING_PARSER_NOTICE_SHA256 = (
    'ebcd9bbf783a73d05c53ba4d586b8d5813dcdf3bbec50265860ccc885e606f47'
)
HOST_ARCHIVES = (
    'libjai_runtime.a',
    'libjai_foreign_support.a',
    'libjai_i128_builtins.a',
)
AARCH64_TARGET = 'aarch64-unknown-linux-gnu'
AARCH64_PREFIX = f'lib/jai/{AARCH64_TARGET}'
PROVIDER_INVENTORY = 'lib/jai/native-providers.json'
PRELOAD_MODULE = 'modules/Preload/module.jai'
COMPILER_MODULE = 'modules/Compiler/module.jai'
AARCH64_REQUIRED = (
    'runtime.receipt',
    *HOST_ARCHIVES,
    'sysroot/lib/ld-linux-aarch64.so.1',
    'sysroot/lib/libc.so.6',
    'sysroot/lib/libc.so',
    'sysroot/lib/crt1.o',
    'sysroot/lib/crti.o',
    'sysroot/lib/crtn.o',
)


class StageError(Exception):
    pass


@dataclass(frozen=True)
class HostLayout:
    compiler: str
    linker: str
    archiver: str
    archives: tuple[str, ...]
    debugger_launchers: tuple[str, ...] = ('bin/jai-gdb', 'bin/jai-lldb')

    def debugger_files(self) -> tuple[str, ...]:
        # The DWARF formatters can also be loaded directly for cross debugging.
        return (*self.debugger_launchers, 'lib/jai/jai_gdb.py', 'lib/jai/jai_lldb.py')

    def required(self) -> set[str]:
        return {
            self.compiler,
            self.linker,
            self.archiver,
            *self.debugger_files(),
            PRELOAD_MODULE,
            COMPILER_MODULE,
            *(f'lib/jai/{name}' for name in self.archives),
        }


LINUX_LAYOUT = HostLayout('bin/jai', 'bin/lld-linux', 'bin/llvm-ar', HOST_ARCHIVES)


def development_layout() -> HostLayout:
    # Match CompilerDistribution and RuntimeArchiveNames. Cross runtime
    # directories always use the target's names, never the installer host's.
    if sys.platform == 'win32':
        return HostLayout(
            'bin/jai.exe',
            'bin/lld.exe',
            'bin/llvm-ar.exe',
            ('jai_runtime.lib', 'jai_foreign_support.lib', 'jai_i128_builtins.lib'),
            debugger_launchers=(),  # No Bash dependency on Windows.
        )
    if sys.platform == 'darwin':
        return replace(LINUX_LAYOUT, linker='bin/lld')
    return LINUX_LAYOUT


def find_tool(requested: str) -> str | None:
    if sys.platform != 'win32':
        return requested if '/' in requested else shutil.which(requested)
    # No implicit working directory or PATHEXT script lookup on Windows.
    name = requested if requested.lower().endswith('.exe') else requested + '.exe'
    for entry in ('',) if os.path.dirname(name) else os.get_exec_path():
        candidate = Path(entry) / name
        try:
            candidate.stat()
        except FileNotFoundError:
            continue
        return str(candidate.absolute())
    return None


def resolve_lld_source() -> Path:
    default = {'win32': 'lld-link', 'darwin': 'ld64.lld'}.get(sys.platform, 'ld.lld')
    requested = os.environ.get('JAI_LLD', default)
    found = find_tool(requested)
    if found is None and sys.platform == 'darwin' and 'JAI_LLD' not in os.environ:
        found = find_tool('ld.lld')
    if found is None:
        if 'JAI_LLD' in os.environ:
            raise StageError(
                f"JAI_LLD command '{requested}' was not found on PATH; "
                f'it does not fall back to {default}'
            )
        raise StageError(
            f"cannot stage compiler home: executable '{default}' was not found "
            'on PATH; set JAI_LLD to a multicall LLD executable'
        )
    return _check_lld(Path(found))


def _check_lld(candidate: Path) -> Path:
    if not candidate.is_file():
        raise StageError(f"selected LLD '{candidate}' is not a regular file")
    if not os.access(candidate, os.X_OK):
        raise StageError(f"selected LLD '{candidate}' is not executable")
    source = candidate.resolve(strict=True)
    # A dedicated wrapper can ignore -flavor and always print its version.
    for flavor in ('Gnu', 'link', 'wasm', 'darwin', 'invalid'):
        try:
            result = subprocess.run(
                [source, '-flavor', flavor, '--version'],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                timeout=30,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as error:
            raise StageError(
                f"selected LLD source '{source}' failed '-flavor {flavor} --version': {error}"
            ) from error
        if flavor == 'invalid':
            if result.returncode == 0:
                raise StageError(
                    f"selected LLD source '{source}' accepted an invalid flavor"
                )
            if result.returncode == 1:
                continue
        if result.returncode:
            raise StageError(
                f"selected LLD source '{source}' failed '-flavor {flavor} --version' "
                f'(exit status {result.returncode})\nstdout:\n{os.fsdecode(result.stdout)}'
                f'stderr:\n{os.fsdecode(result.stderr)}'
            )
    return source


def resolve_archive_source() -> Path:
    explicit = 'JAI_LLVM_AR' in os.environ
    requested = os.environ.get('JAI_LLVM_AR', 'llvm-ar')
    found = find_tool(requested)
    if not found:
        label = 'JAI_LLVM_AR' if explicit else 'llvm-ar'
        raise StageError(
            f"selected {label} '{requested}' was not found; no fallback is used"
        )
    candidate = Path(found)
    if not candidate.is_file() or not os.access(candidate, os.X_OK):
        raise StageError(
            f'selected llvm-ar is not an executable regular file: {candidate}'
        )
    source = candidate.resolve(strict=True)
    try:
        with tempfile.TemporaryDirectory(prefix='jai-archive-probe-') as directory:
            archive = Path(directory) / 'probe.a'
            # COFF and Darwin archives can contain symbol tables even when
            # empty. Check a real member, aligned to Darwin's 8-byte boundary.
            member = Path(directory) / 'probe.o'
            payload = b'jai-test'
            member.write_bytes(payload)
            for operation, arg in (('rcsD', member), ('p', member.name)):
                result = subprocess.run(
                    [source, operation, archive, arg],
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    timeout=30,
                    check=False,
                )
                if result.returncode:
                    raise StageError(
                        f"selected llvm-ar '{source}' failed '{operation}' "
                        f'(exit status {result.returncode}): {os.fsdecode(result.stderr)}'
                    )
                if operation == 'rcsD':
                    with archive.open('rb') as stream:
                        if stream.read(8) != b'!<arch>\n':
                            raise StageError(
                                f"selected llvm-ar '{source}' wrote an invalid archive"
                            )
                elif result.stdout != payload:
                    raise StageError(
                        f"selected llvm-ar '{source}' did not preserve the archive member"
                    )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise StageError(f"cannot run selected llvm-ar '{source}': {error}") from error
    return source


def regular_directory(metadata: os.stat_result) -> bool:
    return stat.S_ISDIR(metadata.st_mode) and not (
        getattr(metadata, 'st_file_attributes', 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
    )


def regular_source(path: Path, directory: bool = False) -> os.stat_result:
    path = path.absolute()
    for parent in reversed(path.parents):
        if not regular_directory(parent.lstat()):
            raise StageError(f'source parent is not a real directory: {parent}')
    metadata = path.lstat()
    if not (
        regular_directory(metadata) if directory else stat.S_ISREG(metadata.st_mode)
    ):
        raise StageError(
            f'source is not a regular {"directory" if directory else "file"}: {path}'
        )
    return metadata


def digest(path: Path) -> bytes:
    with path.open('rb') as source:
        return hashlib.file_digest(source, 'sha256').digest()


def relative_path(value: str) -> PurePosixPath:
    if os.name == 'nt' and ('\\' in value or ':' in value):
        raise StageError(f'invalid Windows payload destination: {value}')
    path = PurePosixPath(value)
    if path.is_absolute() or not path.parts or '..' in path.parts:
        raise StageError(f'invalid payload destination: {value}')
    return path


@dataclass(frozen=True)
class FileInput:
    source: Path
    destination: PurePosixPath
    sha256: bytes

    @property
    def mode(self) -> int:
        # Checkout permissions and the producer's umask are not install policy.
        parts = self.destination.parts
        if parts[0] == 'bin' or parts == ('setup.sh',):
            return 0o755
        return 0o644


@dataclass(frozen=True)
class PayloadPlan:
    files: tuple[FileInput, ...]
    directories: frozenset[PurePosixPath]


def capture(source: Path, destination: str, *, nonempty: bool = True) -> FileInput:
    metadata = regular_source(source)
    if nonempty and metadata.st_size == 0:
        raise StageError(f'empty distribution input: {source}')
    target = relative_path(destination)
    if os.name != 'nt' and target.parts[0] == 'bin' and not metadata.st_mode & 0o111:
        raise StageError(f'non-executable distribution input: {target}')
    return FileInput(source.absolute(), target, digest(source))


def exclude_release_module_input(target: PurePosixPath, directory: bool) -> bool:
    # Keep runtime assets, headers and notices. Vulkan imports generated.jai;
    # its generator and pinned Khronos sources belong together in the checkout.
    return (directory and target.name in {'tests', 'fixtures', 'examples'}) or str(
        target
    ) in {
        'modules/Curl/generate.jai',
        'modules/Curl/generate_provider.jai',
        'modules/Curl/reference.c',
        'modules/GL/generate.py',
        'modules/Vulkan/source',
        'modules/Vulkan/generate.py',
        'modules/Vulkan/generate.jai',
        'modules/ImGui/abi_oracle.cpp',
        'modules/ImGui/backend_abi_oracle.cpp',
        'modules/ImGui/abi-linux-x86_64.txt',
        'modules/ImGui/backend-abi-linux-x86_64.txt',
        'modules/X11/candidate.jai',
    }


def tree_inputs(
    root: Path,
    destination: str,
    *,
    exclude: Callable[[PurePosixPath, bool], bool] | None = None,
    validate_only: Callable[[Path], bool] | None = None,
) -> tuple[list[FileInput], set[PurePosixPath]]:
    regular_source(root, directory=True)
    prefix = relative_path(destination)
    files = []
    directories = {prefix}

    def walk(directory, publish=True):
        for path in sorted(directory.iterdir()):
            target = prefix / path.relative_to(root).as_posix()
            metadata = path.lstat()
            is_directory = stat.S_ISDIR(metadata.st_mode)
            if exclude and exclude(target, is_directory):
                continue
            if is_directory:
                regular_source(path, directory=True)
                include = publish and not (validate_only and validate_only(path))
                if include:
                    directories.add(target)
                walk(path, include)
            elif not publish:
                regular_source(path)
            else:
                # Ordinary source modules may be empty; links are not inputs.
                files.append(capture(path, str(target), nonempty=False))

    walk(root)
    return files, directories


@dataclass(frozen=True)
class BindingParserSource:
    """An extracted stock LLVM release and its tagged Clang license."""

    llvm_root: Path
    clang_notice: Path


def linux_arm64() -> bool:
    # Both staging and unpacked preflight are native. Never infer the required
    # target set from an optional directory in the input being verified.
    machine = platform.machine()
    if machine not in ('x86_64', 'aarch64'):
        raise StageError(f'unsupported Linux release host: {machine}')
    return machine == 'aarch64'


def llvm_digests(root: Path) -> tuple[dict[str, str], str]:
    if not linux_arm64():
        return RELEASE_CHILD_TOOLS, BINDING_PARSER_SHA256
    # The producer captures these immediately after verifying and extracting
    # the pinned ARM64 tarball. Never take paths from its sha256sum output.
    receipt = root / 'linux-arm64.sha256'
    regular_source(receipt)
    rows = receipt.read_bytes().splitlines()
    paths = ('bin/lld', 'bin/llvm-ar', BINDING_PARSER_LIBRARY)
    if len(rows) != len(paths) or any(
        not re.fullmatch(b'[0-9a-f]{64}  ' + re.escape(path.encode()), row)
        for row, path in zip(rows, paths, strict=True)
    ):
        raise StageError(f'invalid LLVM extraction receipt: {receipt}')
    lld, ar, parser = (row[:64].decode('ascii') for row in rows)
    return {'lld-linux': lld, 'llvm-ar': ar}, parser


def parser_configuration() -> str:
    return (
        '// Generated from the staged parser payload. Paths are relative to compiler home.\n'
        '#scope_module\n\n'
        f'PACKAGED_PARSER :: Packaged_Parser.{{library = "{BINDING_PARSER_INSTALLED_LIBRARY}", '
        f'resources = "{BINDING_PARSER_INSTALLED_RESOURCES}"}};\n'
    )


def verify_parser_headers(
    headers: list[FileInput], include_path: PurePosixPath
) -> None:
    identity = hashlib.sha256()
    for header in sorted(headers, key=lambda file: file.destination.as_posix()):
        identity.update(
            header.destination.relative_to(include_path).as_posix().encode() + b'\0'
        )
        identity.update(header.sha256)
    if identity.hexdigest() != BINDING_HEADERS_SHA256:
        raise StageError(
            'binding parser resource headers do not match the selected LLVM release'
        )


@contextmanager
def _prepare_binding_parser(
    source: BindingParserSource,
    expected_digest: str,
) -> Generator[tuple[FileInput, ...], None, None]:
    """Capture the selected payload and keep its generated Jai input alive."""
    llvm_root, clang_notice = source.llvm_root, source.clang_notice
    # Install the parser under its SONAME; the host baseline supplies
    # libstdc++, zlib and the shared unwinder through ordinary loader lookup.
    library_path = BINDING_PARSER_INSTALLED_LIBRARY
    library = capture(llvm_root / BINDING_PARSER_LIBRARY, str(library_path))
    if library.sha256.hex() != expected_digest:
        raise StageError(
            f'binding parser does not match the selected LLVM release: {library.source}'
        )
    resource_path = BINDING_PARSER_INSTALLED_RESOURCES
    include_path = resource_path / 'include'
    headers, _ = tree_inputs(
        llvm_root / BINDING_PARSER_RESOURCES / 'include', str(include_path)
    )
    verify_parser_headers(headers, include_path)
    notice = capture(
        clang_notice,
        str(BINDING_PARSER_NOTICE_PATH / f'Clang-{RELEASE_LLVM_VERSION}.txt'),
    )
    if notice.sha256.hex() != BINDING_PARSER_NOTICE_SHA256:
        raise StageError(
            f'binding parser notice does not match the selected Clang release: {clang_notice}'
        )

    with tempfile.TemporaryDirectory(prefix='jai-binding-parser-') as temporary:
        configuration = Path(temporary) / BINDING_PARSER_CONFIG.name
        configuration.write_text(parser_configuration(), encoding='utf-8')
        yield (
            library,
            *headers,
            notice,
            capture(configuration, str(BINDING_PARSER_CONFIG)),
        )


def provider_files(transport: Path) -> list[FileInput]:
    regular_source(transport)
    data = json.loads(transport.read_bytes())
    if (
        not isinstance(data, dict)
        or data.get('file_mode') != 0o644
        or not isinstance(data.get('files'), list)
    ):
        raise StageError('invalid provider installation transport')
    files = []
    for record in data['files']:
        if not isinstance(record, dict):
            raise StageError('invalid provider installation file')
        values = []
        for key in ('source', 'destination', 'blake3'):
            value = record.get(key)
            if not isinstance(value, list) or any(
                type(byte) is not int or not 0 <= byte <= 255 for byte in value
            ):
                raise StageError(f'invalid provider transport bytes: {key}')
            values.append(bytes(value))
        source, destination, identity = values
        if len(identity) != 32:
            raise StageError('invalid provider BLAKE3 identity')
        # Rust authenticates the frozen source against the canonical BLAKE3
        # receipt before this boundary; retain a content capture through copying.
        files.append(
            capture(
                Path(os.fsdecode(source)),
                os.fsdecode(destination),
                nonempty=False,
            )
        )
    return files


@dataclass(frozen=True)
class DistributionTools:
    """Explicitly selected linker and archiver executables."""

    lld: Path
    archive_tool: Path


@dataclass(frozen=True)
class BuildArtifact:
    """A file and its SHA-256 (raw bytes) from the trusted build capture."""

    path: Path
    sha256: bytes

    def capture(self, destination: str) -> FileInput:
        file = capture(self.path, destination)
        if file.sha256 != self.sha256:
            raise StageError(
                f'artifact differs from the release build capture: {self.path}'
            )
        return file


@dataclass(frozen=True)
class ReleaseBuild:
    """Artifacts from one guarded static-LLVM host compiler build.

    The producer must identify the executable and Rust staticlib from Cargo's
    compiler artifacts, and both companion archives from that runtime build
    script's target-qualified out_dir, and hash them while still in its custody.
    Neither an ELF dependency list nor new hashes computed from arbitrary staging
    files can establish the compiler's static LLVM or same-build lineage.
    """

    compiler: BuildArtifact
    runtime: BuildArtifact
    foreign_support: BuildArtifact
    i128_builtins: BuildArtifact


@dataclass(frozen=True)
class ReleasePayloadSource:
    """All non-provider release inputs; nothing is discovered from overrides.

    On x64, aarch64_runtime names the immutable, already source-qualified hosted runtime
    directory from setup-aarch64, not the managed SDK symlink or a cross recipe's
    build sysroot. tools names the preselected stock executables. All
    input trees must remain stable until admission and its consumers settle.
    """

    build: ReleaseBuild
    binding_parser: BindingParserSource
    llvm_notice: Path
    notices: Path
    aarch64_runtime: Path | None
    tools: DistributionTools
    readelf: Path


HOST_NEEDED = frozenset({
    'libc.so.6',
    'libgcc_s.so.1',
    'libm.so.6',
    'libdl.so.2',
    'librt.so.1',
    'libpthread.so.0',
})
LLVM_NEEDED = frozenset({
    'libc.so.6',
    'libgcc_s.so.1',
    'libm.so.6',
    'libz.so.1',
    'libstdc++.so.6',
})
LLVM_RUNPATH = '$ORIGIN/../lib:$ORIGIN/../lib/{triple}'
RELEASE_GLIBC = (2, 35, 0)

# GNU unwinder version definitions through GCC 12 (Jammy updates).
HOST_UNWIND_VERSIONS = frozenset(
    f'GCC_{version}'
    for version in (
        '3.0',
        '3.3',
        '3.3.1',
        '3.4',
        '3.4.2',
        '3.4.4',
        '4.0.0',
        '4.2.0',
        '4.3.0',
        '4.7.0',
        '4.8.0',
        '7.0.0',
        '12.0.0',
    )
)


def validate_release_elf(
    binary: Path,
    readelf: Path,
    *,
    llvm_member: PurePosixPath | None = None,
    glibc_floor: tuple[int, int, int] = RELEASE_GLIBC,
) -> tuple[list[str], str, set[str]]:
    """Check ABI and return DT_NEEDED, dynamic symbols and section names."""
    if linux_arm64():
        machine = 'AArch64'
        interpreter = '/lib/ld-linux-aarch64.so.1'
        triples = (AARCH64_TARGET, 'aarch64-linux-gnu')
    else:
        machine = 'Advanced Micro Devices X86-64'
        interpreter = '/lib64/ld-linux-x86-64.so.2'
        triples = ('x86_64-unknown-linux-gnu',)
    llvm = llvm_member is not None
    label = str(llvm_member) if llvm else 'release compiler'
    parser = llvm_member == BINDING_PARSER_INSTALLED_LIBRARY
    try:
        result = subprocess.run(
            [
                readelf,
                '--wide',
                '--file-header',
                '--section-headers',
                '--program-headers',
                '--dynamic',
                '--version-info',
                '--dyn-syms',
                binary,
            ],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            env={'LC_ALL': 'C'},
            timeout=60,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise StageError(f'cannot inspect {label} ELF: {error}') from error
    if result.returncode or result.stderr:
        raise StageError(
            f'cannot inspect {label} ELF {binary}: {os.fsdecode(result.stderr)}'
        )
    elf = os.fsdecode(result.stdout)
    for field, expected in (
        ('Class', 'ELF64'),
        ('Machine', machine),
    ):
        if re.findall(rf'^  {field}: +([^\n]+)$', elf, re.MULTILINE) != [expected]:
            raise StageError(f'{label} ELF must have {field} {expected}: {binary}')
    interp = re.findall(r'\[Requesting program interpreter: ([^\]]+)\]', elf)
    if interp != ([] if parser else [interpreter]):
        raise StageError(f'{label} unexpected interpreter: {interp}')
    if not re.search(r'^  Type: +DYN\b', elf, re.MULTILINE):
        raise StageError(f'{label} must be ET_DYN')
    flags = re.findall(r'^ +0x[0-9a-f]+ +\(FLAGS_1\) +Flags: (.*)$', elf, re.MULTILINE)
    if ('PIE' in ' '.join(flags).split()) != (not parser):
        raise StageError(f'{label} unexpected PIE flag')
    if not re.search(r'^ +0x[0-9a-f]+ +\(FLAGS\) +.*\bBIND_NOW\b', elf, re.MULTILINE):
        raise StageError(f'{label} requires BIND_NOW')
    # GNU readelf --wide: program type, five hex fields, flags and alignment.
    segments = re.findall(
        r'^  (\S+) +(?:0x[0-9a-f]+ +){5}([RWE ]+) +\S+ *$', elf, re.MULTILINE
    )
    if not any(kind == 'GNU_RELRO' for kind, _ in segments):
        raise StageError(f'{label} requires GNU_RELRO')
    stacks = [flags for kind, flags in segments if kind == 'GNU_STACK']
    if len(stacks) != 1 or 'E' in stacks[0]:
        raise StageError(f'{label} requires non-executable GNU_STACK')
    if any('W' in flags and 'E' in flags for _, flags in segments):
        raise StageError(f'{label} contains writable executable segment')
    forbidden = re.findall(
        r'^ +0x[0-9a-f]+ +\((RPATH|RUNPATH|AUDIT|DEPAUDIT|FILTER|AUXILIARY)\)',
        elf,
        re.MULTILINE,
    )
    runpaths = re.findall(r'\(RUNPATH\) +Library runpath: \[([^\]]+)\]', elf)
    if (
        llvm
        and any(runpaths == [LLVM_RUNPATH.format(triple=t)] for t in triples)
        and 'RUNPATH' in forbidden
    ):
        forbidden.remove('RUNPATH')
    if forbidden:
        raise StageError(
            f'{label} contains forbidden ELF dynamic tags: {", ".join(forbidden)}'
        )
    needed = re.findall(r'\(NEEDED\) +Shared library: \[([^\]]+)\]', elf)
    allowed = (LLVM_NEEDED if llvm else HOST_NEEDED) | {Path(interpreter).name}
    if (
        'libc.so.6' not in needed
        or set(needed) - allowed
        or len(needed) != len(re.findall(r'\(NEEDED\)', elf))
    ):
        raise StageError(
            f'{label} has unexpected DT_NEEDED libraries: {sorted(needed)}'
        )

    # Examine imported versions, not arbitrary strings in debug information or
    # export version definitions. Actual baseline symbol resolution remains a gate.
    versions = elf.partition("Version needs section '")[2]
    required = re.findall(r'\bName: (\S+) +Flags:', versions)
    if not any(version.startswith('GLIBC_') for version in required):
        raise StageError(f'{label} has no inspectable glibc version requirements')
    if not set(re.findall(r'\bFile: (\S+) +Cnt:', versions)) <= set(needed):
        raise StageError(f'{label} ELF names unexpected symbol version providers')
    ceilings = {'GLIBC': glibc_floor}
    if llvm:
        ceilings.update(GLIBCXX=(3, 4, 30), CXXABI=(1, 3, 13))
    for version in required:
        if version in HOST_UNWIND_VERSIONS:
            continue
        if version == 'GLIBC_ABI_DT_RELR' and glibc_floor >= (2, 36, 0):
            continue
        if llvm and version in {'ZLIB_1.2.0', 'ZLIB_1.2.2', 'ZLIB_1.2.2.3'}:
            continue
        match = re.fullmatch(r'(\w+)_(\d+)\.(\d+)(?:\.(\d+))?', version)
        if (
            match
            and match[1] in ceilings
            and tuple(int(n or 0) for n in match.groups()[1:]) <= ceilings[match[1]]
        ):
            continue
        raise StageError(f'{label} requires unsupported symbol version: {version}')

    symbols = elf.partition("Symbol table '.dynsym'")[2].partition('\n\n')[0]
    if not symbols:
        raise StageError(f'{label} has no inspectable dynamic symbol table')
    sections = set(re.findall(r'^ +\[ *\d+\] +(\.\S+)', elf, re.MULTILINE))
    if '.dynsym' not in sections:
        raise StageError(f'{label} has no inspectable section headers')
    if not llvm:
        _check_private_symbols(symbols)
    return needed, symbols, sections


def _check_private_symbols(symbols: str) -> None:
    # A private static dependency must not interpose on a host DSO loaded by Jai.
    private_prefixes = (
        'LLVM',
        '_Z',
        'deflate',
        'inflate',
        'zlib',
        'zError',
        'crc32',
        'adler32',
        'compress',
        'uncompress',
        'gz',
        'ZSTD_',
    )
    for line in symbols.splitlines():
        fields = line.split(maxsplit=8)
        if (
            len(fields) >= 8
            and re.fullmatch(r'[0-9]+:', fields[0])
            and fields[6] != 'UND'
            and fields[7].startswith(private_prefixes)
        ):
            raise StageError(
                f'release compiler exposes private dependency symbol: {fields[7]}'
            )


def _capture_payload(
    repository: Path,
    host_files: tuple[FileInput, ...],
    tools: DistributionTools,
    aarch64_runtime: Path | None,
    parser_files: tuple[FileInput, ...],
    *,
    release_tools: dict[str, str] | None = None,
    layout: HostLayout = LINUX_LAYOUT,
) -> PayloadPlan:
    """Capture the installation independent of the later provider plan."""
    release = release_tools is not None
    for source, label in (
        (tools.lld, 'selected LLD'),
        (tools.archive_tool, 'selected llvm-ar'),
    ):
        metadata = regular_source(source)
        if os.name != 'nt' and not metadata.st_mode & 0o111:
            raise StageError(f'{label} is not executable: {source}')

    def exclude_linux_module(target, directory):
        return exclude_release_module_input(target, directory) or (
            str(target) == 'modules/ImGui/linux-x64' and linux_arm64()
        )

    modules, directories = tree_inputs(
        repository / 'modules',
        'modules',
        exclude=exclude_linux_module if release else None,
    )
    overlays = {PurePosixPath(COMPILER_MODULE)}
    if parser_files:
        overlays.add(BINDING_PARSER_CONFIG)
    files = [file for file in modules if file.destination not in overlays]
    if release:
        notice = capture(
            repository / 'licenses' / RELEASE_LLD_NOTICE,
            f'lib/jai/licenses/{RELEASE_LLD_NOTICE}',
        )
        if notice.sha256.hex() != RELEASE_LLD_NOTICE_SHA256:
            raise StageError(
                f'LLD notice does not match LLVM {RELEASE_LLVM_VERSION}: {notice.source}'
            )
        files.append(notice)
    else:
        files.extend(
            capture(repository / 'licenses' / name, f'lib/jai/licenses/{name}')
            for name in sorted(BINDING_NOTICES)
        )
    files.extend(host_files)
    files.extend(parser_files)
    specifications = (
        (tools.lld, layout.linker),
        (tools.archive_tool, layout.archiver),
        *(
            (repository / 'crates/jai_driver/debugger' / Path(target).name, target)
            for target in layout.debugger_files()
        ),
        (
            repository / 'crates/jai_compiler_schema/generated/compiler_module.jai',
            COMPILER_MODULE,
        ),
    )
    files.extend(capture(source, target) for source, target in specifications)
    if release and aarch64_runtime is not None:
        # setup-aarch64 also prepares the producer's GNU sysroot. Only
        # project archives and their receipt are redistributable here.
        files.extend(
            capture(aarch64_runtime / name, f'{AARCH64_PREFIX}/{name}')
            for name in ('runtime.receipt', *HOST_ARCHIVES)
        )
    elif aarch64_runtime is not None:
        _check_runtime_receipt(aarch64_runtime)
        for name in AARCH64_REQUIRED:
            if regular_source(aarch64_runtime / name).st_size == 0:
                raise StageError(f'empty AArch64 runtime input: {name}')
        # GCC's plugin headers and generator state belong to the build SDK,
        # not the installed linker kit. Still reject non-regular inputs there.
        gcc = aarch64_runtime / 'sysroot/usr/lib/gcc' / AARCH64_TARGET
        target_files, target_directories = tree_inputs(
            aarch64_runtime,
            AARCH64_PREFIX,
            validate_only=lambda path: (
                path.name == 'plugin' and path.parent.parent == gcc
            ),
        )
        files.extend(target_files)
        directories.update(target_directories)
    plan = _payload_plan(files, directories, required=layout.required())
    for file in plan.files:
        if file.destination.parent != PurePosixPath('bin'):
            continue
        name = file.destination.name
        if (
            release_tools is not None
            and name in release_tools
            and file.sha256.hex() != release_tools[name]
        ):
            raise StageError(
                f'{name} does not match stock LLVM {RELEASE_LLVM_VERSION}: {file.source}'
            )
    return plan


def _payload_plan(
    files: list[FileInput], directories: set[PurePosixPath], *, required: set[str]
) -> PayloadPlan:
    directories = directories.copy()
    destinations = set()
    for file in files:
        if file.destination in destinations:
            raise StageError(f'duplicate payload destination: {file.destination}')
        destinations.add(file.destination)
        directories.update(
            parent for parent in file.destination.parents if parent.parts
        )
        if (
            str(file.destination) in required
            and file.sha256 == hashlib.sha256(b'').digest()
        ):
            raise StageError(f'empty required distribution input: {file.destination}')
    if destinations & directories:
        raise StageError('payload file/directory collision')
    if not {relative_path(path) for path in required} <= destinations:
        raise StageError('missing required distribution payload')
    return PayloadPlan(
        tuple(sorted(files, key=lambda file: file.destination)), frozenset(directories)
    )


def _with_providers(plan: PayloadPlan, transport: Path) -> PayloadPlan:
    providers = provider_files(transport)
    protected = {
        relative_path(path)
        for path in (*development_layout().required(), RELEASE_LLVM_NOTICE)
    }
    protected.add(BINDING_PARSER_CONFIG)
    destinations = set()
    for file in providers:
        path = file.destination
        if (
            path in protected
            or path.is_relative_to(BINDING_PARSER_PREFIX)
            or path.is_relative_to(PurePosixPath('lib/jai/licenses'))
            or path.is_relative_to(PurePosixPath(AARCH64_PREFIX))
        ):
            raise StageError(
                'provider installation collides with distribution-owned file'
            )
        destinations.add(path)
    files = [
        file
        for file in plan.files
        if file.destination not in destinations
        or file.destination.parts[0] != 'modules'
    ]
    return _payload_plan(
        files + providers, set(plan.directories), required={PROVIDER_INVENTORY}
    )


def create_payload_plan(
    repository: Path,
    compiler: Path,
    tools: DistributionTools,
    runtime_archive: Path,
    runtime_output: Path,
    provider_transport: Path,
    aarch64_runtime: Path | None = None,
    *,
    _binding_parser_files: tuple[FileInput, ...] = (),
) -> PayloadPlan:
    layout = development_layout()
    host_files = (
        capture(compiler, layout.compiler),
        *(
            capture(source, f'lib/jai/{name}')
            for source, name in zip(
                (
                    runtime_archive,
                    *(runtime_output / name for name in layout.archives[1:]),
                ),
                layout.archives,
                strict=True,
            )
        ),
    )
    return _with_providers(
        _capture_payload(
            repository,
            host_files,
            tools,
            aarch64_runtime,
            _binding_parser_files,
            layout=layout,
        ),
        provider_transport,
    )


def installed_mode_matches(metadata: os.stat_result, mode: int) -> bool:
    # Windows chmod controls only the read-only attribute. Verify that bit,
    # not fabricated Unix group and execute permissions.
    mask = stat.S_IWUSR if os.name == 'nt' else 0o7777
    return stat.S_IMODE(metadata.st_mode) & mask == mode & mask


def verify_tree(root: Path, plan: PayloadPlan) -> None:
    files, directories = set(), set()
    for path in root.rglob('*'):
        relative = PurePosixPath(path.relative_to(root).as_posix())
        metadata = path.lstat()
        if regular_directory(metadata):
            directories.add(relative)
            if not installed_mode_matches(metadata, 0o755):
                raise StageError(f'directory mode mismatch: {relative}')
        elif stat.S_ISREG(metadata.st_mode):
            files.add(relative)
        else:
            raise StageError(f'unexpected payload file type: {relative}')
    if (
        files != {file.destination for file in plan.files}
        or directories != plan.directories
    ):
        raise StageError('payload inventory mismatch')
    for file in plan.files:
        path = root / str(file.destination)
        if (not installed_mode_matches(path.stat(), file.mode)) or digest(
            path
        ) != file.sha256:
            raise StageError(f'payload content or mode mismatch: {file.destination}')


def _copy_payload(root: Path, plan: PayloadPlan) -> None:
    root.chmod(0o755)
    for directory in sorted(plan.directories, key=lambda path: (len(path.parts), path)):
        path = root / str(directory)
        path.mkdir()
        path.chmod(0o755)
    cp = shutil.which('cp') if sys.platform == 'linux' else None
    for file in plan.files:
        destination = root / str(file.destination)
        copy_distribution_file(file.source, destination, cp)
        destination.chmod(file.mode)


def populate(root: Path, plan: PayloadPlan) -> None:
    _copy_payload(root, plan)
    verify_tree(root, plan)


def copy_distribution_file(source: Path, destination: Path, cp: str | None) -> None:
    metadata = regular_source(source)
    with source.open('rb') as input_file:
        # Compression also reduces allocated blocks. Keep the sparse fallback
        # when the filesystem cannot report holes.
        sparse = metadata.st_size > getattr(metadata, 'st_blocks', 0) * 512
        if sparse and cp and hasattr(os, 'SEEK_HOLE'):
            try:
                sparse = input_file.seek(0, os.SEEK_HOLE) < metadata.st_size
            except OSError:
                pass
            if not sparse:
                input_file.seek(0)
        if not sparse or not cp:
            with destination.open('xb') as output:
                shutil.copyfileobj(input_file, output)
            return
    try:
        result = subprocess.run(
            [cp, '--sparse=always', '--no-clobber', '--', source, destination],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=120,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise StageError(f'cannot copy distribution input {source}: {error}') from error
    if result.returncode:
        raise StageError(
            f'cannot copy distribution input {source}: {os.fsdecode(result.stderr)}'
        )


def write_archive(output, root: Path, plan: PayloadPlan, epoch: int) -> None:
    with (
        lzma.LZMAFile(
            output, 'wb', format=lzma.FORMAT_XZ, check=lzma.CHECK_CRC64, preset=6
        ) as compressed,
        tarfile.open(
            fileobj=compressed, mode='w', format=tarfile.PAX_FORMAT
        ) as archive,
    ):
        paths = [(PurePosixPath(), None)]
        paths.extend((path, None) for path in plan.directories)
        paths.extend((file.destination, file) for file in plan.files)
        for path, file in sorted(paths, key=lambda pair: str(pair[0])):
            member = tarfile.TarInfo(str(PurePosixPath(root.name) / path))
            member.uid = member.gid = 0
            member.uname = member.gname = ''
            member.mtime = epoch
            member.mode = file.mode if file else 0o755
            member.type = tarfile.REGTYPE if file else tarfile.DIRTYPE
            if file:
                member.size = (root / str(path)).stat().st_size
                with (root / str(path)).open('rb') as source:
                    archive.addfile(member, source)
            else:
                archive.addfile(member)


def verify_archive(path: Path, name: str, plan: PayloadPlan) -> None:
    expected = {
        str(PurePosixPath(name) / file.destination): file for file in plan.files
    }
    directories = {
        str(PurePosixPath(name) / directory) for directory in plan.directories
    } | {name}
    seen = set()
    with tarfile.open(path, 'r:xz') as archive:
        for member in archive:
            if member.name in seen:
                raise StageError(f'duplicate archive member: {member.name}')
            seen.add(member.name)
            if member.name in directories:
                if not member.isdir() or member.mode != 0o755:
                    raise StageError(f'invalid archive directory: {member.name}')
            elif member.name in expected:
                file = expected[member.name]
                if not member.isfile() or member.mode != file.mode:
                    raise StageError(f'invalid archive file: {member.name}')
                with archive.extractfile(member) as source:
                    if hashlib.file_digest(source, 'sha256').digest() != file.sha256:
                        raise StageError(f'archive content mismatch: {member.name}')
            else:
                raise StageError(f'unexpected archive member: {member.name}')
    if seen != set(expected) | directories:
        raise StageError('archive inventory mismatch')


def fresh_path(path: Path) -> Path:
    path = path.absolute()
    if os.path.lexists(path):
        raise StageError(
            f'destination already exists: {path}; use a fresh versioned path'
        )
    if not path.parent.is_dir():
        raise StageError(f'destination parent does not exist: {path.parent}')
    return path.parent.resolve(strict=True) / path.name


def _macos_tool_launcher(directory: Path, name: str, tool: Path) -> Path:
    # Copying a Mach-O tool away from its LLVM prefix breaks @loader_path.
    # Keep development archives regular-file only and bind the selected
    # provider, never another program with the same name on PATH.
    if not regular_source(tool).st_size or not os.access(tool, os.X_OK):
        raise StageError(f'selected {name} is empty or not executable: {tool}')
    script = directory / name
    selected = shlex.quote(os.fsdecode(tool.resolve(strict=True)))
    script.write_bytes(os.fsencode(f'#!/bin/sh\nexec {selected} "$@"\n'))
    script.chmod(0o755)
    return script


def stage(
    requested_destination: Path,
    repository: Path,
    compiler: Path,
    tools: DistributionTools,
    runtime_archive: Path,
    runtime_output: Path,
    provider_transport: Path,
    aarch64_runtime: Path | None = None,
    archive_path: Path | None = None,
    *,
    binding_parser: BindingParserSource | None = None,
) -> None:
    destination, archive = _publication_paths(requested_destination, archive_path)
    with ExitStack() as stack:
        parser_files = (
            ()
            if binding_parser is None
            else stack.enter_context(
                _prepare_binding_parser(
                    binding_parser, llvm_digests(binding_parser.llvm_root)[1]
                )
            )
        )
        inputs = [provider_transport, repository / 'modules']
        if sys.platform == 'darwin':
            inputs.extend((tools.lld, tools.archive_tool))
            temp = stack.enter_context(tempfile.TemporaryDirectory(prefix='jai-tools-'))
            directory = Path(temp).resolve(strict=True)
            tools = DistributionTools(
                _macos_tool_launcher(directory, 'lld', tools.lld),
                _macos_tool_launcher(directory, 'llvm-ar', tools.archive_tool),
            )
        plan = create_payload_plan(
            repository,
            compiler,
            tools,
            runtime_archive,
            runtime_output,
            provider_transport,
            aarch64_runtime,
            _binding_parser_files=parser_files,
        )
        if aarch64_runtime is not None:
            inputs.append(aarch64_runtime)
        _publish(destination, archive, plan, inputs)
        if archive is not None:
            print(DEV_ARCHIVE_DIAGNOSTIC, file=sys.stderr)


def _publication_paths(
    destination: Path, archive: Path | None
) -> tuple[Path, Path | None]:
    destination = fresh_path(destination)
    archive = fresh_path(archive) if archive is not None else None
    if archive is not None and (
        archive == destination or destination in archive.parents
    ):
        raise StageError('archive destination overlaps distribution tree')
    return destination, archive


def _publish(
    destination: Path,
    archive: Path | None,
    plan: PayloadPlan,
    inputs: list[Path],
    *,
    archive_tools: tuple[Callable, Callable] | None = None,
) -> None:
    epoch = int(os.environ.get('SOURCE_DATE_EPOCH', '0'))
    if not 0 <= epoch <= 0xFFFFFFFF:
        raise StageError(
            'SOURCE_DATE_EPOCH must fit the release timestamp (0..4294967295)'
        )
    all_inputs = inputs + [file.source for file in plan.files]
    outputs = (destination,) if archive is None else (destination, archive)
    for source in dict.fromkeys(all_inputs):
        source = source.resolve(strict=True)
        for output in outputs:
            if output == source or output in source.parents or source in output.parents:
                raise StageError(
                    f'destination overlaps staged input: {output}, {source}'
                )
    owned_tree = owned_archive = False
    try:
        destination.mkdir()
        owned_tree = True
        populate(destination, plan)
        if archive is not None:
            write, verify = archive_tools or (write_archive, verify_archive)
            with archive.open('xb') as output:
                owned_archive = True
                write(output, destination, plan, epoch)
            verify(archive, destination.name, plan)
    except BaseException as primary:
        errors = []
        for owned, path, remove in (
            (owned_archive, archive, lambda path: path.unlink()),
            (owned_tree, destination, shutil.rmtree),
        ):
            if owned:
                try:
                    remove(path)
                except OSError as error:
                    errors.append(f'cannot remove created output {path}: {error}')
        if errors:
            raise StageError(f'{primary}; {"; ".join(errors)}') from primary
        raise


@dataclass
class AdmittedReleasePayload:
    """Live non-provider payload and bootstrap home owned by admission.

    Keep the context alive through the last consumer and publication. Recipes
    must pass their own captured modules to the compiler with -import_dir
    rather than writing to this common home. Ordinary imports and final
    publication use the same canonical module projection.
    """

    home: Path
    _plan: PayloadPlan
    _inputs: tuple[Path, ...]
    _preserve: bool = False

    @property
    def compiler(self) -> Path:
        return self.home / 'bin/jai'

    @property
    def parser_library(self) -> Path:
        return self.home / BINDING_PARSER_INSTALLED_LIBRARY

    @property
    def parser_resources(self) -> Path:
        return self.home / BINDING_PARSER_INSTALLED_RESOURCES

    def preserve_backing(self) -> Path:
        """Retain the private directory if a consumer may still use the inputs.

        The caller takes cleanup ownership once it can establish completion.
        This does not extend the lease of caller-owned source/tool trees.
        """
        self._preserve = True
        return self.home.parent

    def publish(
        self,
        destination: Path,
        provider_transport: Path,
        archive_path: Path | None = None,
    ) -> None:
        """Consume the existing frozen Rust provider plan with the common publisher."""
        destination, archive = _publication_paths(destination, archive_path)
        plan = _with_providers(self._plan, provider_transport)
        verify_planned_module_notices({str(f.destination): f for f in plan.files})
        for file in plan.files:
            check_release_binary(file.destination, file.source)
        _publish(
            destination,
            archive,
            plan,
            [*self._inputs, self.home, provider_transport],
        )


def _require_archive(path: Path) -> None:
    """Reject missing, empty or thin archives; lineage is checked separately."""
    if regular_source(path).st_size > 8:
        with path.open('rb') as archive:
            if archive.read(8) == b'!<arch>\n':
                return
    raise StageError(f'expected a nonempty standalone runtime archive: {path}')


def _require_imgui_bridges(home: Path) -> None:
    # The x64 distribution also supports cross-compiling for Linux ARM64.
    for arch in ('arm64',) if linux_arm64() else ('x64', 'arm64'):
        bridge = home / f'modules/ImGui/linux-{arch}/libImGuiBridge.a'
        try:
            _require_archive(bridge)
        except FileNotFoundError as error:
            raise StageError(f'missing ImGui bridge: {bridge}') from error


def _capture_release_host(build: ReleaseBuild) -> tuple[FileInput, ...]:
    """Capture exact producer bytes without inferring lineage from ELF shape."""
    host = (
        build.compiler.capture('bin/jai'),
        *(
            artifact.capture(f'lib/jai/{name}')
            for artifact, name in zip(
                (build.runtime, build.foreign_support, build.i128_builtins),
                HOST_ARCHIVES,
                strict=True,
            )
        ),
    )
    for file in host[1:]:
        _require_archive(file.source)
    return host


def _strip_llvm(home: Path, llvm_root: Path, readelf: Path) -> None:
    """Transform only verified private copies, never the upstream inputs."""
    for member, limit in STRIPPED_LLVM_MIB.items():
        path = home / member
        needed, symbols, _ = validate_release_elf(path, readelf, llvm_member=member)
        subprocess.run(
            [llvm_root / 'bin/llvm-objcopy', '--strip-all', path],
            check=True,
            timeout=60,
            stdin=subprocess.DEVNULL,
            env={'LC_ALL': 'C'},
        )
        dependencies, exports, sections = validate_release_elf(
            path, readelf, llvm_member=member
        )
        if dependencies != needed or exports != symbols:
            raise StageError(
                f'{member}: stripping changed DT_NEEDED or dynamic symbols'
            )
        if residual := sorted(
            name
            for name in sections
            if name.startswith(('.rela.text', '.debug', '.zdebug'))
            or name in {'.symtab', '.strtab'}
        ):
            raise StageError(f'{member}: unstripped ELF sections: {residual}')
        if path.stat().st_size > limit * 1024**2:
            raise StageError(f'{member}: stripped file exceeds {limit} MiB')


def _verify_release_child_tools(home: Path) -> None:
    """Launch the copied stock executables without private loader settings."""
    for name, flavor in (
        ('lld-linux', ('-flavor', 'Gnu')),
        ('lld-linux', ('-flavor', 'link')),
        ('lld-linux', ('-flavor', 'wasm')),
        ('llvm-ar', ()),
    ):
        result = subprocess.run(
            [home / 'bin' / name, *flavor, '--version'],
            check=False,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=30,
            env={'PATH': '', 'LC_ALL': 'C', 'LD_BIND_NOW': '1'},
        )
        if result.returncode or result.stderr:
            raise StageError(
                f'{name} {" ".join(flavor)} --version failed on the host (exit {result.returncode}): '
                f'{os.fsdecode(result.stderr)}{os.fsdecode(result.stdout)}'
            )


def _probe_static_backend(home: Path, work: Path) -> None:
    """Dynamic LLVM honors its explicit override. Demand emission, not --version."""
    source = work / 'probe.jai'
    source.write_text('main :: () {}\n', encoding='ascii')
    wasm = work / 'probe.wasm'
    result = subprocess.run(
        [
            home / 'bin/jai',
            'build',
            source,
            '-target',
            'wasm64',
            '-o',
            wasm,
            '--quiet',
            '-j',
            '1',
        ],
        check=False,
        cwd=work,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=60,
        env={
            'PATH': '',
            'LC_ALL': 'C',
            'JAI_MODULES_DIR': str(home / 'modules'),
            'JAI_LIBLLVM': str(work / 'intentionally-absent-libLLVM.so'),
        },
    )
    if (
        result.returncode
        or not wasm.is_file()
        or wasm.read_bytes()[:8] != b'\0asm\x01\0\0\0'
    ):
        raise StageError(
            f'static LLVM emission preflight failed: {os.fsdecode(result.stderr)}'
        )

    if b'JAI_LIBLLVM is ignored' not in result.stderr:
        raise StageError('static LLVM preflight: missing JAI_LIBLLVM warning')


def _raise_walk_error(error: OSError) -> None:
    raise error


NOTICE_PREFIX = 'lib/jai/licenses/'
NOTICE_PRODUCTS = (
    'bin/jai',
    'lib/jai/libjai_runtime.a',
    f'{AARCH64_PREFIX}/libjai_runtime.a',
)
# Module-owned notices are not generated by the Cargo notice collector.
MODULE_NOTICES = {
    'modules/Curl/COPYING',
    'modules/X11/NOTICES.txt',
    'modules/GL/LICENSE.txt',
    'modules/GL/provider.md',
    'modules/Math/cephes.jai',
    'modules/SDL/LICENSE.txt',
    'modules/Vulkan/NOTICE.txt',
    'modules/Vulkan/LICENSE.txt',
    'modules/ImGui/bridge/LICENSE.txt',
    'modules/ImGui/bridge/LICENSE-ImGui.txt',
    'modules/GetRect/assets/LICENSE.txt',
    'modules/freetype/notices/src/dlg/LICENSE',
    'modules/freetype/notices/docs/FTL.TXT',
    *(
        f'modules/stb_{name}/notices/LICENSE'
        for name in ('image', 'image_resize', 'image_write', 'vorbis')
    ),
}


def verify_planned_module_notices(files: dict[str, FileInput]) -> None:
    empty = hashlib.sha256(b'').digest()
    verify_module_notices(
        files[PROVIDER_INVENTORY].source,
        {name for name, file in files.items() if file.sha256 != empty},
    )


def verify_module_notices(manifest: Path, nonempty: set[str]) -> list[dict]:
    # Rust validates the complete per-provider notice lists before staging.
    # Check that filtering and extraction preserved them, including wasm math.
    regular_source(manifest)
    try:
        providers = json.loads(manifest.read_bytes())['providers']
        builds = [item['build'] for item in providers]
        required = MODULE_NOTICES | {
            notice['relative_path'] for build in builds for notice in build['notices']
        }
    except (ValueError, KeyError, TypeError) as error:
        raise StageError(
            f'invalid provider notice inventory in {manifest}: {error}'
        ) from error
    if not builds or any(not build['notices'] for build in builds):
        raise StageError(f'empty provider notice inventory in {manifest}')
    if missing := required - nonempty:
        raise StageError(f'missing module notices or empty files: {sorted(missing)}')
    return builds


CARGO_NOTICES = {
    'README.txt',
    'crates.json',
    'rust/COPYRIGHT-library.html',
    'rust/Cargo.lock',
    'rust/compiler-builtins/LICENSE.txt',
    'rust/compiler-builtins/libm/LICENSE.txt',
    'rust/licenses/MIT.txt',
    'rust/licenses/Apache-2.0.txt',
    'rust/licenses/Unicode-3.0.txt',
}
DESKTOP_NOTICES = CARGO_NOTICES | BINDING_NOTICES
REQUIRED_NOTICES = CARGO_NOTICES | {
    'components/glibc-startup.txt',
    'components/GCC-exception-3.1.txt',
    'components/zstd-1.4.8.txt',
    f'components/LLVM-{RELEASE_LLVM_VERSION}-third-party.txt',
    'jammy/GPL-3.txt',
    'jammy/LGPL-2.1.txt',
    'jammy/libc6-dev.txt',
    'jammy/libgcc-11-dev.txt',
}


def verify_notices(
    files: dict[str, FileInput], *, desktop_products: set[str] | None = None
) -> None:
    """Check the captured and unpacked closure against the build's inventory."""

    def document(name):
        entry = files.get(NOTICE_PREFIX + name)
        if entry is None:
            raise StageError(f'missing release notice: {name}')
        return json.loads(entry.source.read_bytes())

    index = document('inventory.json')
    crates = document('crates.json')
    desktop = desktop_products is not None
    required = (DESKTOP_NOTICES if desktop else REQUIRED_NOTICES).copy()
    products = desktop_products if desktop else set(NOTICE_PRODUCTS)
    if not desktop and linux_arm64():
        products.remove(f'{AARCH64_PREFIX}/libjai_runtime.a')
    native = set() if desktop else {'libstdc++.a', 'libzstd.a', 'libz.a'}
    if (
        not crates
        or index['crates'].keys() != crates.keys()
        or index['products'].keys() != products
        or index['native'].keys() != native
    ):
        raise StageError('release notice inventory mismatch')
    for component in index['native'].values():
        required.add(f'jammy/{component["package"]}.txt')
    for ident, license_id in crates.items():
        base = 'crates/' + ident.replace('@', '-')
        required.add(base + '.txt')
        if (
            license_id.startswith('MPL-')
            and index['files'].get(base + '.crate') != index['crates'][ident]
        ):
            raise StageError(f'missing or changed MPL source: {ident}')
    if missing := required - index['files'].keys():
        raise StageError(f'missing release notices: {sorted(missing)}')
    for group, prefix in (('files', NOTICE_PREFIX), ('products', '')):
        for path, sha in index[group].items():
            entry = files.get(prefix + path)
            if (
                not entry
                or entry.sha256.hex() != sha
                or entry.sha256 == hashlib.sha256(b'').digest()
            ):
                raise StageError(
                    f'missing or changed release notice or product: {path}'
                )


def check_release_binary(relative: PurePosixPath, source: Path) -> None:
    """Admit only known tool, runtime and provider destinations, even for
    extensionless ELF/ar inputs. GNU linker scripts are not necessarily ELF.
    """
    path = relative.as_posix()
    if path in {
        'bin/jai',
        'bin/lld-linux',
        'bin/llvm-ar',
        str(BINDING_PARSER_INSTALLED_LIBRARY),
    }:
        return
    if (
        str(relative.parent) in {'lib/jai', AARCH64_PREFIX}
        and relative.name in HOST_ARCHIVES
    ):
        return
    if re.fullmatch(
        r'modules/ImGui/linux-(?:x64|arm64)/libImGuiBridge\.a', path
    ) or re.fullmatch(
        r'modules/(stb_image|stb_image_resize|stb_image_write|stb_vorbis|freetype)/(?:(?:linux|providers/linux-aarch64-gnu)/\1(?:\.so)?|providers/wasm64/\1)',
        path,
    ):
        if relative.parts[2] in {'linux', 'linux-x64'} and linux_arm64():
            raise StageError(f'unexpected x64 provider on Linux ARM64: {path}')
        return
    with source.open('rb') as stream:
        prefix = stream.read(8)
    if (
        'sysroot' in relative.parts
        or re.search(r'\.(?:a|o|so(?:\..*)?)$', relative.name)
        or prefix.startswith((b'\x7fELF', b'!<arch>\n', b'!<thin>\n'))
    ):
        raise StageError(
            f'unexpected library, object or sysroot in release: {relative}'
        )


def _elf_receipt(files: dict[PurePosixPath, FileInput]) -> bytes:
    """sha256sum format, in fixed order; never trust paths from a receipt."""
    return ''.join(
        f'{files[path].sha256.hex()}  {path}\n'
        for path in (PurePosixPath('bin/jai'), *STRIPPED_LLVM_MIB)
    ).encode('ascii')


def preflight_release(home: Path) -> None:
    """Check the producer's admitted bytes without executing unpacked programs."""
    receipt = home / STATIC_COMPILER_RECEIPT
    if not receipt.is_file():
        raise StageError(
            f'{DEV_ARCHIVE_DIAGNOSTIC} (missing static LLVM build receipt)'
        )
    regular_source(receipt)
    # Product notices cover the Rust staticlibs, not their two companion
    # archives. Recheck every installed toolchain before executing any.
    directories = [home / 'lib/jai']
    if not linux_arm64():
        directories.append(home / AARCH64_PREFIX)
    elif (home / AARCH64_PREFIX).exists():
        raise StageError('unexpected cross runtime on Linux ARM64')
    for directory in directories:
        for archive in HOST_ARCHIVES:
            _require_archive(directory / archive)
    _require_imgui_bridges(home)
    notice_files = {}
    nonempty = set()
    for directory, dirs, files in os.walk(home, onerror=_raise_walk_error):
        for name in dirs:
            regular_source(Path(directory) / name, directory=True)
            if name == 'sysroot':
                raise StageError(f'unexpected sysroot in release: {directory}/{name}')
        for name in files:
            file = Path(directory) / name
            relative = file.relative_to(home)
            if regular_source(file).st_size:
                nonempty.add(relative.as_posix())
            check_release_binary(relative, file)
            if (
                str(relative).startswith(NOTICE_PREFIX)
                or str(relative) in NOTICE_PRODUCTS
            ):
                notice_files[str(relative)] = capture(file, str(relative))
            required = 0o555 if relative.parts[0] == 'bin' else 0o444
            if file.lstat().st_mode & required != required:
                raise StageError(
                    f'release preflight: insufficient permissions: {relative}'
                )
    installed = {
        member: capture(home / member, str(member)) for member in STRIPPED_LLVM_MIB
    }
    installed[PurePosixPath('bin/jai')] = capture(home / 'bin/jai', 'bin/jai')
    if receipt.read_bytes() != _elf_receipt(installed):
        raise StageError(
            'release preflight: compiler or LLVM tools differ from the build receipt'
        )
    for path, expected in (
        (RELEASE_LLVM_NOTICE, RELEASE_LLVM_NOTICE_SHA256),
        (NOTICE_PREFIX + RELEASE_LLD_NOTICE, RELEASE_LLD_NOTICE_SHA256),
        (
            BINDING_PARSER_NOTICE_PATH / f'Clang-{RELEASE_LLVM_VERSION}.txt',
            BINDING_PARSER_NOTICE_SHA256,
        ),
    ):
        file = home / path
        regular_source(file)
        if digest(file).hex() != expected:
            raise StageError(
                f'release preflight: {path} differs from admitted release input'
            )
    config = home / BINDING_PARSER_CONFIG
    regular_source(config)
    if config.read_bytes() != parser_configuration().encode():
        raise StageError(
            f'release preflight: missing packaged parser configuration: {config}'
        )
    include = BINDING_PARSER_INSTALLED_RESOURCES / 'include'
    headers, _ = tree_inputs(home / include, str(include))
    verify_parser_headers(headers, include)
    builds = verify_module_notices(home / PROVIDER_INVENTORY, nonempty)
    if linux_arm64() and (
        {b['abi'] for b in builds} != {'LinuxAarch64Gnu', 'Wasm64'}
        or {b['provider'] for b in builds if b['abi'] == 'LinuxAarch64Gnu'}
        != {b['provider'] for b in builds if b['abi'] == 'Wasm64'}
    ):
        raise StageError('expected matching Linux ARM64 and wasm64 providers')
    verify_notices(notice_files)


def _check_runtime_receipt(runtime: Path) -> None:
    receipt = runtime / 'runtime.receipt'
    regular_source(receipt)
    sdk = runpy.run_path(str(Path(__file__).with_name('setup-aarch64.py')))
    if not sdk['valid_runtime_receipt'](receipt):
        raise StageError(
            f'invalid hosted AArch64 runtime receipt: {receipt}; rebuild the SDK'
        )


@contextmanager
def admit_release_payload(
    repository: Path,
    source: ReleasePayloadSource,
) -> Generator[AdmittedReleasePayload, None, None]:
    """Check and retain release inputs before starting native provider recipes.

    Freeze only the bootstrap closure physically; the full installed tool and
    target closure is captured by digest and verified on final copying. Only
    the admitted bootstrap compiler/parser copies are passed to executors.
    """
    if linux_arm64():
        if source.aarch64_runtime is not None:
            raise StageError('unexpected cross runtime on Linux ARM64')
    else:
        if source.aarch64_runtime is None:
            raise StageError('release requires the hosted AArch64 runtime directory')
        _check_runtime_receipt(source.aarch64_runtime)
        for name in HOST_ARCHIVES:
            _require_archive(source.aarch64_runtime / name)
    if (
        not source.readelf.is_absolute()
        or not regular_source(source.readelf).st_mode & 0o111
    ):
        raise StageError(
            f'release inspection tool must be an explicit executable: {source.readelf}'
        )
    tools = source.tools
    host = _capture_release_host(source.build)
    notice = capture(source.llvm_notice, RELEASE_LLVM_NOTICE)
    if notice.sha256.hex() != RELEASE_LLVM_NOTICE_SHA256:
        raise StageError(
            f'LLVM backend and archiver notice does not match LLVM {RELEASE_LLVM_VERSION}: {notice.source}'
        )
    backing = Path(tempfile.mkdtemp(prefix='jai-release-inputs-'))
    admitted = None
    try:
        # The same selected parser capture supplies native recipes and the
        # final module overlay; neither path resolves an ambient libclang.
        child_tools, parser_digest = llvm_digests(source.binding_parser.llvm_root)
        with _prepare_binding_parser(source.binding_parser, parser_digest) as parser:
            notices, _ = tree_inputs(source.notices, 'lib/jai/licenses')
            plan = _capture_payload(
                repository,
                (*host, notice, *notices),
                tools,
                source.aarch64_runtime,
                parser,
                release_tools=child_tools,
            )
            verify_notices({str(file.destination): file for file in plan.files})
            home = backing / 'home'
            home.mkdir()
            retained = {file.destination for file in (*host, *parser)}
            retained.update(PurePosixPath('bin') / name for name in child_tools)
            bootstrap = _payload_plan(
                [
                    file
                    for file in plan.files
                    if file.destination in retained
                    or file.destination.parts[0] == 'modules'
                ],
                {path for path in plan.directories if path.parts[0] == 'modules'},
                required={'bin/jai', PRELOAD_MODULE, COMPILER_MODULE},
            )
            populate(home, bootstrap)
            _require_imgui_bridges(home)
            validate_release_elf(home / 'bin/jai', source.readelf)
            _strip_llvm(home, source.binding_parser.llvm_root, source.readelf)
            # Publish the same admitted bytes used by the provider recipes.
            retained_files = {
                file.destination: capture(
                    home / file.destination, str(file.destination)
                )
                if file.destination in STRIPPED_LLVM_MIB
                else replace(file, source=home / file.destination)
                for file in bootstrap.files
            }
            _verify_release_child_tools(home)
            _probe_static_backend(home, backing)
            receipt = backing / 'static-llvm.sha256'
            receipt.write_bytes(_elf_receipt(retained_files))
            files = [retained_files.get(file.destination, file) for file in plan.files]
            files.append(capture(receipt, STATIC_COMPILER_RECEIPT))
            plan = _payload_plan(files, set(plan.directories), required=set())
            admitted = AdmittedReleasePayload(
                home,
                plan,
                (
                    repository / 'modules',
                    tools.lld,
                    tools.archive_tool,
                    *((source.aarch64_runtime,) if source.aarch64_runtime else ()),
                    source.binding_parser.llvm_root,
                    source.binding_parser.clang_notice,
                    source.llvm_notice,
                    source.notices,
                    *(file.source for file in host),
                ),
            )
        yield admitted
    finally:
        if admitted is None or not admitted._preserve:
            shutil.rmtree(backing)


# Internal parent/child deadline: admission and each recipe have their own bounds.
RELEASE_CHILD_SECONDS = 10_800


def _release_exchange(
    control: socket.socket,
    payload: AdmittedReleasePayload,
    destination: Path,
    archive: Path | None,
) -> None:
    """Transfer one borrow, then publish the existing transport or abort."""
    names = [payload.compiler, payload.parser_library, payload.parser_resources]
    encoded = [os.fsencode(name) for name in names]
    if any(b'\n' in name or len(name) > 4096 for name in encoded):
        raise StageError('release bootstrap path cannot be transferred')
    # EOF, a broken channel, and an expired deadline do not settle a borrower.
    backing = payload.preserve_backing()
    print(f'release bootstrap backing: {backing}', file=sys.stderr, flush=True)
    control.sendall(b'ready\n' + b'\n'.join(encoded) + b'\n')
    with control.makefile('rb') as channel:
        request = channel.readline(4106)
    if request == b'abort\n':
        payload._preserve = False
        return
    if request == b'preserve\n':
        return
    if request.startswith(b'publish ') and request.endswith(b'\n'):
        transport = Path(os.fsdecode(request[8:-1]))
        if transport.is_absolute():
            # The Rust generator has settled. Python retains the plan until
            # this synchronous publisher (including its tools) returns.
            try:
                payload.publish(destination, transport, archive)
            finally:
                payload._preserve = False
            return
    raise StageError(
        'release control channel closed or sent an invalid request; bootstrap backing retained'
    )


def _release_child(arguments: list[str]) -> None:
    (
        repository,
        destination,
        archive,
        compiler,
        compiler_digest,
        runtime,
        runtime_digest,
        foreign,
        foreign_digest,
        builtins,
        builtins_digest,
        llvm_root,
        clang_notice,
        llvm_notice,
        notices,
        aarch64,
        lld,
        ar,
        readelf,
    ) = arguments

    def artifact(path: str, sha256: str) -> BuildArtifact:
        return BuildArtifact(Path(path), bytes.fromhex(sha256))

    if any(
        not Path(value).is_absolute()
        for value in (
            repository,
            compiler,
            runtime,
            foreign,
            builtins,
            llvm_root,
            clang_notice,
            llvm_notice,
            notices,
            *((aarch64,) if aarch64 else ()),
            lld,
            ar,
            readelf,
        )
    ):
        raise StageError('release inputs must be explicit absolute paths')
    destination, archive = _publication_paths(
        Path(destination), Path(archive) if archive else None
    )
    source = ReleasePayloadSource(
        ReleaseBuild(
            artifact(compiler, compiler_digest),
            artifact(runtime, runtime_digest),
            artifact(foreign, foreign_digest),
            artifact(builtins, builtins_digest),
        ),
        BindingParserSource(Path(llvm_root), Path(clang_notice)),
        Path(llvm_notice),
        Path(notices),
        Path(aarch64) if aarch64 else None,
        DistributionTools(Path(lld), Path(ar)),
        Path(readelf),
    )
    # fd 0 is a duplex socket supplied by the sole supervising Rust parent.
    with socket.socket(fileno=os.dup(0)) as control:
        control.settimeout(RELEASE_CHILD_SECONDS)
        with admit_release_payload(Path(repository), source) as payload:
            # Launch normally so the kernel, not a manually invoked loader,
            # establishes the compiler's executable identity.
            subprocess.run(
                [payload.compiler, '--version'],
                check=True,
                timeout=30,
                env={'LC_ALL': 'C'},
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
            )
            _release_exchange(control, payload, destination, archive)


def main(arguments: list[str]) -> int:
    try:
        if arguments[:1] == ['--preflight-release'] and len(arguments) == 2:
            preflight_release(Path(arguments[1]))
            return 0
        if arguments[:1] == ['--release-child']:
            _release_child(arguments[1:])
            return 0
        if arguments == ['--resolve-lld']:
            print(resolve_lld_source())
            return 0
        if arguments == ['--resolve-llvm-ar']:
            print(resolve_archive_source())
            return 0
        if len(arguments) not in (8, 9):
            print(
                'usage: stage_dist.py <fresh-tree> <repository> <jai> <lld> <runtime> <runtime-output> <provider-plan> <aarch64-or-empty> [archive]',
                file=sys.stderr,
            )
            return 2
        (
            destination,
            repository,
            jai,
            lld,
            runtime,
            runtime_output,
            providers,
            aarch64,
        ) = arguments[:8]
        stage(
            Path(destination),
            Path(repository),
            Path(jai),
            DistributionTools(
                _check_lld(Path(lld)) if lld else resolve_lld_source(),
                resolve_archive_source(),
            ),
            Path(runtime),
            Path(runtime_output),
            Path(providers),
            Path(aarch64) if aarch64 else None,
            Path(arguments[8]) if len(arguments) == 9 else None,
        )
    except (
        StageError,
        OSError,
        ValueError,
        tarfile.TarError,
        subprocess.SubprocessError,
    ) as error:
        print(f'stage-dist: {error}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main(sys.argv[1:]))
