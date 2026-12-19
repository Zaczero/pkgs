"""Private Jammy input evidence, not linker membership or legal conclusions."""

import hashlib
import json
import platform
import shutil
import subprocess
import sys
from pathlib import Path

TRIPLE = 'aarch64-unknown-linux-gnu'
CROSS = Path('/usr/aarch64-linux-gnu/lib')
DOC = Path('/usr/share/doc')
GCC = 'aarch64-linux-gnu-gcc'


def query(*args):
    return subprocess.check_output(args, text=True).rstrip('\n')


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def owners(paths):
    result = {}
    for line in query('dpkg-query', '-S', *sorted(paths)).splitlines():
        package, path = line.split(': ', 1)
        if path in result or ',' in package:
            raise ValueError(f'ambiguous dpkg owner: {line}')
        result[path] = package
    if result.keys() != paths:
        raise ValueError(f'unmatched dpkg paths: {result.keys() ^ paths}')
    return result


def metadata(package, notices):
    fields = ['Package', 'Architecture', 'Version', 'source:Package', 'source:Version']
    # For cross packages the source may just be a packaging wrapper. The
    # optional Built-Using field identifies e.g. the actual glibc source.
    fmt = '\t'.join(
        '${' + field + '}' for field in ['db:Status-Status', *fields, 'Built-Using']
    )
    status, *values, built_using = query(
        'dpkg-query', '-W', '--showformat=' + fmt, package
    ).split('\t')
    record = dict(zip(fields, values, strict=True))
    if status != 'installed' or not all(values):
        raise ValueError(f'incomplete dpkg record for {package}')
    if built_using:
        record['Built-Using'] = built_using
    notice = (DOC / record['Package'] / 'copyright').resolve(strict=True)
    data = notice.read_bytes()
    if not data:
        raise ValueError(f'empty notice: {notice}')
    (notices / package).write_bytes(data)
    record.update(
        copyright=str(notice), copyright_sha256=hashlib.sha256(data).hexdigest()
    )
    return record


def prepare(work, machine):
    static = work / 'static-libs'
    static.mkdir()
    root = work / 'sdk-arm64/sysroot'
    files = {}

    def select(source, destination):
        destination = Path(destination)
        resolved = Path(source).resolve(strict=True)
        data = resolved.read_bytes()
        before = after = hashlib.sha256(data).hexdigest()
        if destination == root / 'lib/libc.so':
            # Ubuntu's linker script names the development prefix, not /lib.
            data = data.replace(bytes(CROSS) + b'/', b'/lib/')
            after = hashlib.sha256(data).hexdigest()
        destination.write_bytes(data)
        shutil.copymode(resolved, destination)
        base = work if destination.parent == static else root
        files[str(destination.relative_to(base))] = {
            'source': str(resolved),
            'source_sha256': before,
            'sha256': after,
        }

    for name in ('libz.a', 'libzstd.a', 'libstdc++.a'):
        select(Path(query('g++', '-print-file-name=' + name)), static / name)
    if machine == 'x86_64':
        prepare_cross_sysroot(root, select)
    elif machine != 'aarch64':
        raise ValueError(f'unsupported Jammy build machine: {machine}')

    mapping = owners({file['source'] for file in files.values()})
    for file in files.values():
        file['package'] = mapping[file['source']]
    notices = work / 'native-notices'
    notices.mkdir()
    packages = {key: metadata(key, notices) for key in sorted(set(mapping.values()))}
    report = {
        'packages': packages,
        'inputs': files,
        'scope': 'static-libs/ compiler inputs (not linker membership); other paths relative to private AArch64 build sysroot',
    }
    (work / 'native-inputs.pending').write_text(
        json.dumps(report, indent=2, sort_keys=True) + '\n'
    )


def prepare_cross_sysroot(root, select):
    gcc = root / 'usr/lib/gcc' / TRIPLE / query(GCC, '-dumpfullversion')
    gcc.mkdir(parents=True)
    for name in (
        'libgcc.a',
        'libgcc_eh.a',
        'libgcc_s.so',
        'crtbegin.o',
        'crtbeginS.o',
        'crtend.o',
        'crtendS.o',
    ):
        select(Path(query(GCC, '-print-file-name=' + name)), gcc / name)
    # The cross directory also contains instrumentation and C++ libraries
    # installed for other builds. Select glibc's private build interfaces
    # (including compatibility archives) plus the GCC unwinder, not the SDK.
    lib = root / 'lib'
    lib.mkdir()
    glibc = query('dpkg-query', '-L', 'libc6-arm64-cross', 'libc6-dev-arm64-cross')
    for path in map(Path, glibc.splitlines()):
        if path.parent == CROSS and not path.is_dir():
            select(path, lib / path.name)
    select(CROSS / 'libgcc_s.so.1', lib / 'libgcc_s.so.1')


def verify(work):
    pending = work / 'native-inputs.pending'
    report = json.loads(pending.read_text())
    for name, metadata in report['packages'].items():
        if digest(work / 'native-notices' / name) != metadata['copyright_sha256']:
            raise ValueError(f'native notice changed: {name}')
    files = report['inputs']
    root = work / 'sdk-arm64' / TRIPLE / 'sysroot'
    actual = {}
    for directory, base in ((root, root), (work / 'static-libs', work)):
        for path in directory.rglob('*'):
            if path.is_symlink():
                raise ValueError(f'unexpected symlink: {path}')
            if not path.is_dir():
                actual[str(path.relative_to(base))] = digest(path)
    if actual.keys() != files.keys():
        raise ValueError(f'native input set changed: {actual.keys() ^ files.keys()}')
    for name, file in files.items():
        if actual[name] != file['sha256']:
            raise ValueError(f'native input changed: {name}')
    pending.rename(work / 'native-inputs.json')


if __name__ == '__main__':
    _, action, directory = sys.argv
    if action == 'prepare':
        prepare(Path(directory), platform.machine())
    elif action == 'verify':
        verify(Path(directory))
    else:
        raise ValueError(f'unknown operation: {action}')
