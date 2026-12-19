"""Collect notices from the same Cargo build as the shipped artifacts.

Use Cargo's normal-unit closure (including dead-stripped units), the actual
rustc distribution and, on Jammy, the final link map, not cargo tree.
Nothing here grants redistribution rights or approves a publication.
"""

import json
import os
import re
import shutil
import subprocess
import tarfile
import tomllib
from pathlib import Path

from release_cargo import sha256

ROOT = Path(__file__).resolve().parents[1]
LICENSES = ROOT / 'licenses'
# libc6-dev 2.35-0ubuntu3.19. Recheck the file-specific exceptions in
# components/glibc-startup.txt if the actual compiler startup inputs change.
GLIBC_STARTUP = {
    'amd64': {
        'Scrt1.o': '9438d15c4bac893a0e3aad2c2c86ccbceb59d5872bd07101949f237ee1c92a8b',
        'crti.o': '077ccb6c68db1794da3ee262c4a16a3c6f8e902845dd0829110ad4b7065e5aa3',
        'crtn.o': 'a2266079f95b84ccc2162ebbf279bcd78858a748aa1882e0bdb912316c76a58f',
    },
    'arm64': {
        'Scrt1.o': 'd03fc7a1a0b7cdbc1fb0a5c25425d3e1d2971a193c52f0ccdc40049234b7daae',
        'crti.o': '93bb05d2d87f3464fd89a70d26d8ed29f0797e4b97a60786a2724a7e3ffbeba5',
        'crtn.o': '1c741c1f9499461b6f1e531e21fc5f86a216cc5d0c49d18bdcf97d7d922342d5',
    },
}
# Jammy libc6-dev 2.35-0ubuntu3.19 (arm64). The linker script may select
# members of this archive; each member has been reviewed individually.
# See components/glibc-startup.txt for the source files and permissions.
ARM64_GLIBC_NONSHARED = Path('/usr/lib/aarch64-linux-gnu/libc_nonshared.a')
ARM64_GLIBC_NONSHARED_SHA256 = (
    '95e4876cf6e9c5f96025694548ffd081cefe8415628fada365fd5ab0187a78f3'
)
ARM64_GLIBC_NONSHARED_MEMBERS = frozenset({
    'atexit.oS',
    'at_quick_exit.oS',
    'pthread_atfork.oS',
    'stack_chk_fail_local.oS',
})
# Ubuntu 22.04 amd64/arm64 package owners and upstream source packages. Do not
# silently change license families when upgrading the stock LLVM recipe.
STATIC = {
    'libz.a': ('zlib1g-dev', 'zlib', 'Zlib'),
    'libzstd.a': ('libzstd-dev', 'libzstd', 'BSD-3-Clause'),
    'libstdc++.a': (
        'libstdc++-11-dev',
        'gcc-11',
        'GPL-3.0-or-later WITH GCC-exception-3.1',
    ),
}
PRODUCTS = {
    'compiler': 'bin/jai',
    'host-runtime': 'lib/jai/libjai_runtime.a',
    'arm-runtime': 'lib/jai/aarch64-unknown-linux-gnu/libjai_runtime.a',
}
NOTICE = re.compile(
    r'^(?:unlicense|licen[cs]e|notice|copyright|copying)', re.IGNORECASE
)


def registry_checksums(products):
    crates = {}
    for product in products.values():
        for unit in product['normal_units']:
            if unit['id'].startswith('workspace:'):
                continue
            ident = unit['id'].removeprefix(
                'registry+https://github.com/rust-lang/crates.io-index#'
            )
            crates[ident] = unit['checksum']
    return crates


def jammy_policy(target):
    reviewed = json.loads((LICENSES / 'crates.json').read_text())
    products = PRODUCTS.copy()
    if target == 'x86_64-unknown-linux-gnu':
        return 'amd64', products, reviewed
    if target == 'aarch64-unknown-linux-gnu':
        del products['arm-runtime']  # ARM64 already is the host runtime.
        # Only blake3 uses this dependency, and only on x86.
        del reviewed['cpufeatures@0.3.1']
        return 'arm64', products, reviewed
    raise ValueError(f'unsupported Jammy compiler target: {target}')


def coverage(reviewed, cargo, native, expected):
    """Return exact crate checksums and private archives or reject policy drift."""
    products = cargo['products']
    if products.keys() != expected.keys():
        raise ValueError('unexpected release product set')
    crates = registry_checksums(products)
    if crates.keys() != reviewed.keys():
        raise ValueError(
            f'crate notice mismatch: {sorted(crates.keys() ^ reviewed.keys())}'
        )
    archives = {
        key.removeprefix('static-libs/'): value
        for key, value in native['inputs'].items()
        if key.startswith('static-libs/')
    }
    if archives.keys() != STATIC.keys():
        raise ValueError(
            f'native notice mismatch: {sorted(archives.keys() ^ STATIC.keys())}'
        )
    return crates, archives


def crate_notices(root, cache, reviewed, crates):
    directory = root / 'crates'
    directory.mkdir()
    for ident, checksum in sorted(crates.items()):
        name = ident.replace('@', '-')
        archive = next(
            (p for p in cache.glob(f'*/{name}.crate') if sha256(p) == checksum), None
        )
        if archive is None:
            raise ValueError(f'missing Cargo.lock-verified crate: {ident}')
        texts = []
        with tarfile.open(archive, mode='r:gz') as tar:
            package = tomllib.loads(
                tar.extractfile(name + '/Cargo.toml').read().decode()
            )['package']
            if package['license'] != reviewed[ident]:
                raise ValueError(f'license changed: {ident}')
            for member in tar:
                if member.isfile() and NOTICE.match(Path(member.name).name):
                    text = tar.extractfile(member).read().decode()
                    if not text.strip():
                        raise ValueError(f'empty notice: {member.name}')
                    texts.append(member.name + '\n\n' + text)
        if name == 'iced-x86-1.21.0':
            # Absent from the .crate; from icedland/iced at the package's
            # .cargo_vcs_info.json commit c50f29b7bc305696895c075f3fc7719751426b12.
            texts.append((LICENSES / 'components/iced-x86-1.21.0.txt').read_text())
        if name.startswith('libmimalloc-sys-') and not any(
            'c_src/mimalloc/v3/LICENSE' in text and 'Microsoft Corporation' in text
            for text in texts
        ):
            raise ValueError('missing bundled mimalloc notice')
        if not texts:
            raise ValueError(f'missing notice for {ident}')
        (directory / (name + '.txt')).write_text(
            '\n\n'.join(texts), encoding='utf-8', newline='\n'
        )
        if reviewed[ident].startswith('MPL-'):
            shutil.copyfile(archive, directory / archive.name)


def rust_notices(root, docs, library):
    """Supplement the rustc inventory with rust-src's exact library vendor tree."""
    rust = root / 'rust'
    rust.mkdir()
    shutil.copyfile(docs / 'COPYRIGHT-library.html', rust / 'COPYRIGHT-library.html')
    shutil.copytree(docs / 'licenses', rust / 'licenses')
    shutil.copyfile(library / 'Cargo.lock', rust / 'Cargo.lock')
    for path in library.rglob('*'):
        if NOTICE.match(path.name) and path.is_file():
            dest = rust / path.relative_to(library)
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(path, dest)
    for pkg in tomllib.loads((library / 'Cargo.lock').read_text(encoding='utf-8'))[
        'package'
    ]:
        if 'source' not in pkg:
            continue
        name = f'{pkg["name"]}-{pkg["version"]}'
        # These target-specific packages have no top-level license files
        # and are not linked on our GNU/Linux, Windows MSVC or macOS targets.
        if pkg['name'] in {
            'fortanix-sgx-abi',
            'r-efi',
            'r-efi-alloc',
            'vex-sdk',
            'wasip1',
        }:
            continue
        if not any((rust / 'vendor' / name).rglob('*')):
            raise ValueError(f'missing rust-src notice for {name}')


def verify_link_map(lines, work, architecture):
    """Check archive members and startup objects selected by the native link."""
    private = {str(work / 'static-libs' / name) for name in STATIC}
    seen = set()
    startup = set()
    checked_nonshared = False
    # LLD names inputs alongside sections; GNU ld lists them in LOAD records.
    # A bare object at the end of a line can also be a discarded section.
    crt = r'(\S*/[A-Za-z]*crt\w*\.o)'
    lld_crt = re.compile(rf'(?:^|\s){crt}:\(')
    gnu_crt = re.compile(rf'^LOAD\s+{crt}\s*$')
    member = re.compile(
        r'(?:^|\s)(?:(' + re.escape(str(work)) + r'/[^()]*?\.a)|([^\s()]+\.a))\('
    )
    for line in lines:
        if 'crt' in line and (match := gnu_crt.match(line) or lld_crt.search(line)):
            startup.add(Path(match[1]))
        if '.a(' not in line:
            continue
        for match in member.finditer(line):
            work_path, external = match.groups()
            path = work_path or external
            if path in private:
                seen.add(path)
                continue
            item = Path(path)
            if item.parent == work / 'llvm/lib' and item.name.startswith('libLLVM'):
                continue
            if architecture == 'arm64' and item == ARM64_GLIBC_NONSHARED:
                obj = re.match(r'([^()\s]+)\)', line[match.end() :])
                name = obj[1] if obj else '<malformed>'
                if name not in ARM64_GLIBC_NONSHARED_MEMBERS:
                    raise ValueError(f'unreviewed static link member: {item}({name})')
                if not checked_nonshared:
                    if sha256(item) != ARM64_GLIBC_NONSHARED_SHA256:
                        raise ValueError(f'unreviewed static link input digest: {item}')
                    checked_nonshared = True
                continue
            if item.name not in {'libgcc.a', 'libgcc_eh.a'}:
                raise ValueError(f'unreviewed static link input: {path}')
    if missing := private - seen:
        raise ValueError(f'compiler map lacks private inputs: {sorted(missing)}')
    expected = GLIBC_STARTUP[architecture]
    for path in startup:
        if path.name in {'crtbeginS.o', 'crtendS.o'}:  # GCC, not libc6-dev
            continue
        if path.name not in expected or sha256(path) != expected[path.name]:
            raise ValueError(f'unreviewed startup object: {path}')
    if missing := expected.keys() - {p.name for p in startup}:
        raise ValueError(f'compiler map lacks startup objects: {sorted(missing)}')


def native_notices(root, work, native, archives, architecture):
    directory = root / 'jammy'
    directory.mkdir()
    system = {}
    with (work / 'compiler.map').open(errors='replace') as stream:
        verify_link_map(stream, work, architecture)
    for name, item in archives.items():
        owner, source, license_id = STATIC[name]
        package = native['packages'][item['package']]
        if (package['Package'], package['Architecture'], package['source:Package']) != (
            owner,
            architecture,
            source,
        ):
            raise ValueError(f'unexpected Jammy package for {name}')
        path = work / 'static-libs' / name
        if sha256(path) != item['sha256']:
            raise ValueError(f'compiler digest does not match {path}')
        notice = work / 'native-notices' / item['package']
        if sha256(notice) != package['copyright_sha256']:
            raise ValueError(f'changed native notice: {owner}')
        if name == 'libstdc++.a':
            text = notice.read_text()
            if (
                'libstdc++-v3' not in text
                or 'GCC RUNTIME LIBRARY EXCEPTION' not in text
            ):
                raise ValueError('unrecognized GCC runtime exception notice')
        if name == 'libzstd.a' and not package['source:Version'].startswith('1.4.8+'):
            raise ValueError('Zstandard upstream notice needs updating')
        shutil.copyfile(notice, directory / (owner + '.txt'))
        system[name] = {
            'package': owner,
            'source': source,
            'version': package['source:Version'],
            'sha256': item['sha256'],
            'license': license_id,
        }
    for pkg in ('libc6-dev', 'libgcc-11-dev'):
        shutil.copyfile(
            Path('/usr/share/doc') / pkg / 'copyright', directory / (pkg + '.txt')
        )
    for license_id in ('GPL-3', 'LGPL-2.1'):
        shutil.copyfile(
            Path('/usr/share/common-licenses') / license_id,
            directory / (license_id + '.txt'),
        )
    return system


def cargo_notices(root, cargo, reviewed, crates):
    cache = (
        Path(os.environ.get('CARGO_HOME', Path.home() / '.cargo')) / 'registry/cache'
    )
    crate_notices(root, cache, reviewed, crates)
    rustc = cargo['products']['compiler']['rustc']
    version = subprocess.check_output(['rustc', '-vV'], text=True).splitlines()
    if 'commit-hash: ' + rustc['commit_hash'] not in version or any(
        p['rustc'] != rustc for p in cargo['products'].values()
    ):
        raise ValueError('Rust notice toolchain differs from the release build')
    sysroot = Path(
        subprocess.check_output(
            ['rustc', '--print', 'sysroot'], encoding='utf-8'
        ).strip()
    )
    rust_notices(
        root, sysroot / 'share/doc/rust', sysroot / 'lib/rustlib/src/rust/library'
    )
    return rustc


def prepare(work):
    root = work / 'notices'
    root.mkdir()
    cargo = json.loads((work / 'cargo-inputs.json').read_text())
    native = json.loads((work / 'native-inputs.pending').read_text())
    architecture, products, reviewed = jammy_policy(
        cargo['products']['compiler']['target']
    )
    crates, archives = coverage(reviewed, cargo, native, products)
    rustc = cargo_notices(root, cargo, reviewed, crates)
    system = native_notices(root, work, native, archives, architecture)
    shutil.copyfile(LICENSES / 'README.txt', root / 'README.txt')
    (root / 'crates.json').write_text(json.dumps(reviewed, indent=2) + '\n')
    shutil.copytree(LICENSES / 'components', root / 'components')
    return inventory(root, cargo, products, rustc, crates, system)


def inventory(root, cargo, products, rustc, crates, system):
    index = {
        'rustc': rustc,
        'crates': crates,
        'native': system,
        'products': {
            path: cargo['products'][k]['sha256'] for k, path in products.items()
        },
        'files': {
            p.relative_to(root).as_posix(): sha256(p)
            for p in root.rglob('*')
            if p.is_file()
        },
    }
    (root / 'inventory.json').write_text(
        json.dumps(index, sort_keys=True, indent=2) + '\n'
    )
    return root
