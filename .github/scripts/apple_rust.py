"""Move release-dist Rust code generation off the Mac, not the SDK or wheel build.

Each Linux producer builds one Mach-O object per planned interpreter. The
Mac runs the original Cargo graph and Maturin build. Bind the pairs to the
same revision, compiler, profile and actual PyO3 configuration before linking.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import tomllib
from dataclasses import dataclass
from functools import cache
from itertools import pairwise
from pathlib import Path
from typing import Any

ARCHES = {'aarch64-apple-darwin': 'arm64', 'x86_64-apple-darwin': 'x86_64'}
WRAPPER = Path(__file__).with_name('sccache.sh').resolve()


def digest(path: Path) -> str:
    with path.open('rb') as file:
        return hashlib.file_digest(file, 'sha256').hexdigest()


@dataclass(frozen=True)
class Cell:
    package: str
    target: str
    abis: tuple[str, ...]
    features: tuple[str, ...]
    directory: Path

    @classmethod
    def from_env(cls) -> Cell:
        target = os.environ['APPLE_TARGET']
        abis = tuple(json.loads(os.environ['APPLE_ABIS']))
        args = shlex.split(os.environ['MATURIN_PEP517_ARGS'])
        if (
            target not in ARCHES
            or not abis
            or len(set(abis)) != len(abis)
            or not all(re.fullmatch(r'cp3[1-9]\d+t?', abi) for abi in abis)
        ):
            raise ValueError(f'Unsupported Apple build: {target}, {abis}')
        if args[:3] != ['--profile', 'release-dist', '--locked']:
            raise ValueError(f'Expected the locked release-dist profile: {args}')
        if args[3:] and (
            len(abis) != 1
            or not abis[0].endswith('t')
            or args[3:] != ['--features', f'pyo3/abi3t-py{abis[0][2:-1]}']
        ):
            raise ValueError(f'Unexpected feature selection: {args}')
        return cls(
            os.environ['PACKAGE'],
            target,
            abis,
            tuple(args[3:]),
            Path(os.environ['APPLE_DIR']).resolve(),
        )

    def identifier(self, abi: str) -> str:
        return f'{abi}-macosx_{ARCHES[self.target]}'

    def identity(self) -> dict[str, Any]:
        compiler = subprocess.check_output(['rustc', '-vV'], text=True)
        commit = subprocess.check_output(
            ['git', 'rev-parse', 'HEAD'], cwd=os.environ['GITHUB_WORKSPACE'], text=True
        ).strip()
        if (
            commit != os.environ['GITHUB_SHA']
            or os.environ['MACOSX_DEPLOYMENT_TARGET'] != '11.0'
        ):
            raise ValueError('Apple build does not match the workflow revision')
        return {
            'commit': commit,
            'package': self.package,
            'target': self.target,
            'abis': list(self.abis),
            'features': list(self.features),
            'compiler': next(
                line
                for line in compiler.splitlines()
                if line.startswith('commit-hash: ')
            ),
            'deployment': os.environ['MACOSX_DEPLOYMENT_TARGET'],
            'epoch': os.environ['SOURCE_DATE_EPOCH'],
            'lock': digest(Path(os.environ['GITHUB_WORKSPACE']) / 'Cargo.lock'),
        }

    def manifest(self) -> dict[str, dict[str, Any]]:
        path = self.directory / 'manifest.json'
        if digest(path) != os.environ['APPLE_MANIFEST_SHA256']:
            raise ValueError('Apple manifest digest mismatch')
        data = json.loads(path.read_bytes())
        if data['cell'] != self.identity() or set(data['objects']) != set(self.abis):
            raise ValueError('Apple producer and consumer plans differ')
        return data['objects']


def native_overrides(command: list[str], target: str, stage: Path) -> Path:
    """Keep the Rust inputs of target native builds without running them on Linux.

    Use the units of the actual Cargo invocation. Workspace-wide metadata
    includes unrelated packages and can unify features across their graphs.
    """
    graph = json.loads(
        subprocess.check_output([*command, '-Zunstable-options', '--unit-graph'])
    )
    if graph['version'] != 1:
        raise ValueError('Unknown Cargo unit graph format')
    units = graph['units']

    @cache
    def uses_native_tools(index: int) -> bool:
        # Follow the script's compiled helpers, not DEP_* metadata edges to
        # other run-custom-build units (e.g. rustls consuming aws-lc-rs).
        dep = units[index]
        return dep['mode'] == 'build' and (
            dep['target']['name'] in {'cc', 'cmake', 'bindgen'}
            or any(uses_native_tools(d['index']) for d in dep['dependencies'])
        )

    sections: dict[str, str] = {}
    for unit in units:
        if unit['platform'] != target or unit['mode'] != 'run-custom-build':
            continue
        src = Path(unit['target']['src_path'])
        root = next(d for d in src.parents if (d / 'Cargo.toml').is_file())
        package = tomllib.loads((root / 'Cargo.toml').read_text())['package']
        link = package.get('links')
        features = set(unit['features'])
        name = package['name']
        if (name, link) in {('pyo3', 'pyo3-python'), ('pyo3-ffi', 'python')} or (
            name == 'aws-lc-rs' and link and link.startswith('aws_lc_rs_')
        ):
            continue  # Rust-side configuration, not the native library.
        if (name, link, features) in (
            ('gometry-spherical-sys', 'gometry_spherical', set()),
            ('gometry-libtiff-sys', 'tiff', set()),
            ('libz-sys', 'z', {'static', 'stock-zlib'}),
            ('link-cplusplus', 'cplusplus', {'default'}),
            ('mimalloc-sys', 'mimalloc', {'default', 'local_dynamic_tls'}),
        ):
            sections[link] = 'rustc-link-lib = []'
        elif (
            name == 'proj-sys'
            and link == 'proj'
            and features == {'bundled_proj', 'tiff'}
        ):
            sections[link] = 'rustc-cfg = ["bundled_build"]'
        elif (
            name == 'libsqlite3-sys'
            and link == 'sqlite3'
            and features
            == {
                'bundled',
                'bundled_bindings',
                'cc',
                'default',
                'min_sqlite_version_3_45_3',
                'pkg-config',
                'vcpkg',
            }
        ):
            shutil.copyfile(
                root / 'sqlite3/bindgen_bundled_version.rs', stage / 'bindgen.rs'
            )
            sections[link] = 'rustc-env = { OUT_DIR = ' + json.dumps(str(stage)) + ' }'
        elif (
            name == 'aws-lc-sys'
            and link == 'aws_lc_0_47_0'
            and features == {'prebuilt-nasm'}
        ):
            include = json.dumps(str(root / 'aws-lc/include'))
            sections[link] = f'rustc-cfg = ["universal"]\ninclude = {include}'
        elif link or any(uses_native_tools(d['index']) for d in unit['dependencies']):
            raise ValueError(
                f'Unreviewed Apple native build: {unit["pkg_id"]}, {sorted(features)}'
            )
    config = stage / 'native.toml'
    config.write_text(
        ''.join(
            f'[target.{target}.{key}]\n{value}\n' for key, value in sections.items()
        )
    )
    return config


def cargo_command(package: str, target: str, features: tuple[str, ...]) -> list[str]:
    return [
        'cargo',
        'rustc',
        '--manifest-path',
        f'{package}/Cargo.toml',
        '--locked',
        '--target',
        target,
        '--profile',
        'release-dist',
        '--lib',
        '--crate-type',
        'staticlib',
        *features,
    ]


def check(package: str) -> None:
    """Check both release feature selections without compiling or linking."""
    from plan import ABI3T_FLOOR

    stable = ('--features', f'pyo3/abi3t-py{ABI3T_FLOOR.major}{ABI3T_FLOOR.minor}')
    for target in ARCHES:
        for features in ((), stable):
            command = cargo_command(package, target, features)
            with tempfile.TemporaryDirectory() as temp:
                native_overrides(command, target, Path(temp))


def produce(cell: Cell) -> None:
    manifest: dict[str, Any] = {'cell': cell.identity(), 'objects': {}}
    out = cell.directory
    out.mkdir()
    with tempfile.TemporaryDirectory() as temp:
        command = cargo_command(cell.package, cell.target, cell.features)
        config = native_overrides(command, cell.target, Path(temp))
        env = {
            k: v
            for k, v in os.environ.items()
            if not k.startswith(('PYO3_', 'UNSAFE_PYO3_'))
        }
        env.update(
            PYO3_CROSS='1',
            PYO3_CROSS_PYTHON_IMPLEMENTATION='CPython',
            PYO3_BUILD_EXTENSION_MODULE='1',
            RUSTC_WRAPPER=str(WRAPPER),
            APPLE_PYTHON=sys.executable,
            CARGO_TARGET_DIR=f'{temp}/target',
        )
        for abi in cell.abis:
            obj = out / f'{abi}.o'
            env.update(
                PYO3_CROSS_PYTHON_VERSION='3.' + abi[3:],
                CIBUILDWHEEL_BUILD_IDENTIFIER=cell.identifier(abi),
            )
            subprocess.run(
                [*command, '--config', str(config), '--', f'--emit=obj={obj}'],
                env=env,
                check=True,
            )
            cfg = out / f'{abi}.cfg'
            manifest['objects'][abi] = {
                'sha256': digest(obj),
                'cfg': json.loads(cfg.read_bytes()),
            }
            cfg.unlink()
    (out / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
    print(manifest, flush=True)


def prepare(cell: Cell) -> None:
    cell.manifest()
    if os.uname().machine != ARCHES[cell.target]:
        raise ValueError(f'Not a native finishing host for {cell.target}')
    # Cargo does not fingerprint a wrapper-provided object. Never reuse a
    # previous wheel job's target or accept a stale successful link receipt.
    target = cell.directory / 'target'
    target.mkdir()
    with Path(os.environ['GITHUB_ENV']).open('a') as f:
        print(f'RUSTC_WRAPPER={WRAPPER}', file=f)
        print(f'APPLE_PYTHON={sys.executable}', file=f)
        print(f'CARGO_TARGET_DIR={target}', file=f)


def rustc(cell: Cell, args: list[str]) -> None:
    name = os.environ['CARGO_CRATE_NAME']
    identifier = os.environ['CIBUILDWHEEL_BUILD_IDENTIFIER']
    abi = identifier.split('-', 1)[0]
    if abi not in cell.abis or cell.identifier(abi) != identifier:
        raise ValueError(f'Unplanned wheel: {identifier}')
    out = cell.directory
    producer = os.environ['RUNNER_OS'] == 'Linux'
    if cell.target.startswith('x86_64-') and 'target-cpu=x86-64-v2' not in args:
        raise ValueError('Missing Intel deployment CPU selection')
    if name == 'pyo3_ffi':
        cfg = sorted(v for arg, v in pairwise(args) if arg == '--cfg')
        minor = max(
            (int(m[1]) for v in cfg if (m := re.fullmatch(r'Py_3_(\d+)', v))),
            default=None,
        )
        if (
            minor != int(abi[3:].rstrip('t'))
            or ('Py_GIL_DISABLED' in cfg) != abi.endswith('t')
            or ('Py_LIMITED_API' in cfg) != bool(cell.features)
        ):
            raise ValueError(f'{abi}: wrong PyO3 configuration: {cfg}')
        if producer:
            (out / f'{abi}.cfg').write_text(json.dumps(cfg))
        elif cell.manifest()[abi]['cfg'] != cfg:
            raise ValueError(f'{abi}: PyO3 flags differ between hosts: {cfg}')
        else:
            (out / 'target' / f'{abi}.cfg').touch()
        os.execvp(args[0], args)
    if not {'lto=fat', 'codegen-units=1', 'opt-level=3'} <= set(args):
        raise ValueError('Expected a single release-dist object')
    if producer:
        if 'staticlib' not in args or cell.target not in args:
            raise ValueError('Expected Darwin staticlib code generation')
        # Restrict the compiler allocator, not the shipped allocator. On Arm
        # also trade some instruction outlining for a lower LLVM memory peak.
        os.environ['MALLOC_CONF'] = 'narenas:1'
        if ARCHES[cell.target] == 'arm64':
            args.append('-Cllvm-args=-enable-machine-outliner=never')
        os.execvp(args[0], args)
    sys.path.insert(0, str(Path(__file__).parent))
    from apple_link import verify_link

    if 'cdylib' not in args:
        raise ValueError('Expected a native cdylib link')
    obj = out / f'{abi}.o'
    if (
        digest(obj) != cell.manifest()[abi]['sha256']
        or not (out / 'target' / f'{abi}.cfg').is_file()
    ):
        raise ValueError(f'{abi}: missing or mismatched Apple object')
    image = Path(args[args.index('--out-dir') + 1]) / f'lib{name}.dylib'
    link_map = out / 'target' / f'{abi}.map'
    if link_map.exists():
        raise ValueError(f'{abi}: duplicate Apple link')
    # The selected nightly still drives the real cdylib linker under
    # no-codegen. Require proof for each wheel instead of assuming it did.
    subprocess.run(
        [
            *args,
            '-Zno-codegen',
            f'-Zpre-link-arg={obj}',
            f'-Zpre-link-arg=-Wl,-map,{link_map}',
        ],
        check=True,
        close_fds=False,
    )
    uuid = verify_link(image, obj, link_map)
    (out / 'target' / f'{abi}.uuid').write_text(uuid)


def verify(cell: Cell) -> None:
    sys.path.insert(0, str(Path(__file__).parent))
    from apple_link import verify_wheels

    expected = {
        cell.identifier(abi): (cell.directory / 'target' / f'{abi}.uuid').read_text()
        for abi in cell.abis
    }
    verify_wheels(Path('dist'), expected)


if __name__ == '__main__':
    if sys.argv[1] == 'check':
        check(sys.argv[2])
        sys.exit()
    cell = Cell.from_env()
    if sys.argv[1] == 'rustc':
        rustc(cell, sys.argv[2:])
    else:
        {'produce': produce, 'prepare': prepare, 'verify': verify}[sys.argv[1]](cell)
