"""Assemble a private Windows or macOS binary candidate.

Use a clean native checkout after tools/setup_source.py, and a single release
Cargo JSON build of jai and stage-dist with SBOM precursors. This tool neither
builds Rust nor publishes. Keep the checkout and Cargo outputs stable throughout.
"""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import zipfile
from pathlib import Path, PurePosixPath

import release_notices as notices
import stage_dist as stage
from cargo_artifacts import binary, capture, provider_receipt
from install_cross_runtime import SDK
from release_cargo import record_inputs, require_release, sha256
from release_name import DESKTOP_ARCHIVES, RELEASE
from setup_source import ROOT, desktop_inputs

WINDOWS_CRATES = {
    'memoffset@0.9.1': 'MIT',
    'uds_windows@1.2.1': 'MIT',
    'windows-link@0.2.1': 'MIT OR Apache-2.0',
    'windows-sys@0.61.2': 'MIT OR Apache-2.0',
}


def desktop_notices(work, cargo, products, windows):
    root = work / 'notices'
    root.mkdir()
    reviewed = json.loads((notices.LICENSES / 'crates.json').read_bytes())
    if windows:
        reviewed.update(WINDOWS_CRATES)
    else:
        reviewed['errno@0.3.15'] = 'MIT OR Apache-2.0'
    crates = notices.registry_checksums(cargo['products'])
    if extra := crates.keys() - reviewed.keys():
        raise ValueError(f'unreviewed desktop crates: {sorted(extra)}')
    reviewed = {key: reviewed[key] for key in sorted(crates)}
    rustc = notices.cargo_notices(root, cargo, reviewed, crates)
    (root / 'crates.json').write_text(json.dumps(reviewed, indent=2) + '\n')
    shutil.copyfile(notices.LICENSES / 'desktop.txt', root / 'README.txt')
    for name in stage.BINDING_NOTICES:
        shutil.copyfile(notices.LICENSES / name, root / name)
    return notices.inventory(root, cargo, products, rustc, crates, {})


def zip_archive(output, root, plan, epoch):
    # ZIP starts in 1980. Explicit UTC dates avoid build-local timestamps.
    stamp = time.gmtime(max(epoch, 315532800))[:6]
    with zipfile.ZipFile(output, 'w') as archive:
        for path in sorted(plan.directories | {PurePosixPath()}):
            info = zipfile.ZipInfo(f'{PurePosixPath(root.name) / path}/', stamp)
            info.external_attr = (0o40755 << 16) | 0x10
            archive.writestr(info, b'')
        for file in plan.files:
            info = zipfile.ZipInfo(f'{root.name}/{file.destination}', stamp)
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = (0o100000 | file.mode) << 16
            with (
                (root / str(file.destination)).open('rb') as src,
                archive.open(info, 'w') as dst,
            ):
                shutil.copyfileobj(src, dst)


def verify_zip(path, name, plan):
    expected = {f'{name}/{file.destination}': file.sha256 for file in plan.files}
    expected.update({f'{name}/{directory}/': None for directory in plan.directories})
    expected[name + '/'] = None
    with zipfile.ZipFile(path) as archive:
        if sorted(archive.namelist()) != sorted(expected):
            raise stage.StageError('ZIP inventory mismatch')
        for item, digest in expected.items():
            if digest is not None:
                with archive.open(item) as src:
                    if hashlib.file_digest(src, 'sha256').digest() != digest:
                        raise stage.StageError(f'ZIP content mismatch: {item}')


def setup_script(target, home):
    if target.startswith('windows-'):
        script = home / 'setup.cmd'
        source = ROOT / 'tools/setup_windows.cmd'
        with script.open('x', encoding='ascii', newline='\r\n') as output:
            output.write(source.read_text(encoding='ascii'))
        return stage.capture(script, script.name)
    return stage.capture(ROOT / 'tools/setup_macos.sh', 'setup.sh')


def exclude_module(path, directory):
    return stage.exclude_release_module_input(path, directory) or str(path) in {
        'modules/ImGui/linux-x64',
        'modules/ImGui/linux-arm64',
    }


def check_build_paths(files, target, compiler):
    """Reject common home-directory paths in native products, not upstream sources."""
    windows = target.startswith('windows-')
    roots = {
        '/Users/' if not windows else ':/Users/',
        Path.home().as_posix().rstrip('/') + '/',
    }
    roots.discard('/')
    if windows:
        roots |= {root.replace('/', '\\') for root in roots}
    patterns = {
        root.encode(encoding).lower()
        for root in roots
        for encoding in ('utf-8', 'utf-16le')
    }
    libraries = {'.a', '.lib', '.dylib', '.dll', '.wasm'}
    for file in files:
        name = file.destination
        if str(name) != compiler and name.suffix.lower() not in libraries:
            continue
        data = file.source.read_bytes().lower()
        if any(pattern in data for pattern in patterns):
            raise stage.StageError(
                f'embedded home directory in {file.destination}; build under a neutral root and remap source paths'
            )


def desktop_plan(home, layout, target, licenses, products, hashes):
    # Select only distribution-owned inputs from the private stage, never
    # its tools, development notices, SDK or other lib/ and bin/ contents.
    files, directories = stage.tree_inputs(
        home / 'modules', 'modules', exclude=exclude_module
    )
    selected = (layout.required() - {layout.linker, layout.archiver}) | {
        stage.PROVIDER_INVENTORY
    }
    files.extend(
        stage.capture(home / name, name)
        for name in selected
        if not name.startswith('modules/')
    )
    check_build_paths(files, target, layout.compiler)
    # Unlike a staged development tree, this archive intentionally omits the
    # LLVM tools. Only this layout permits discovery outside the installation.
    marker = home / 'lib/jai/external-llvm'
    marker.write_bytes(b'LLD and llvm-ar are supplied by the host LLVM installation.\n')
    files.append(stage.capture(marker, 'lib/jai/external-llvm'))
    files.append(setup_script(target, home))
    notice_files, _ = stage.tree_inputs(licenses, 'lib/jai/licenses')
    files.extend(notice_files)
    api = target.replace('-', '_') + '.jai'
    adapter = 'ImGuiBridge.lib' if target.startswith('windows-') else 'libImGuiBridge.a'
    required = selected | {
        'lib/jai/external-llvm',
        f'modules/freetype/{api}',
        f'modules/ImGui/{api}',
        f'modules/ImGui/{target}/{adapter}',
    }
    plan = stage._payload_plan(files, directories, required=required)
    entries = {str(f.destination): f for f in plan.files}
    stage.verify_planned_module_notices(entries)
    for name, digest in hashes.items():
        if entries[name].sha256.hex() != digest:
            raise stage.StageError(f'staged artifact differs from Cargo build: {name}')
    stage.verify_notices(entries, desktop_products=set(products.values()))
    return plan


def provider_environment(triple):
    # stage-dist already owns its release-profile host receipt. Only forward
    # the explicit wasm companion from this checkout's setup_source selection.
    selection = json.loads((ROOT / 'target/source-providers.json').read_bytes())
    if not isinstance(selection, list) or len(selection) not in (1, 2):
        raise ValueError('expected native setup with optional --wasm64')
    desktop_inputs(Path(selection[0]), triple)
    env = os.environ.copy()
    name = 'JAI_NATIVE_PROVIDER_RECEIPTS'
    env.pop(name, None)
    if len(selection) == 2:
        guest = Path(selection[1])
        if (
            not guest.is_absolute()
            or json.loads(guest.read_bytes())['cargo_target']
            != 'wasm64-unknown-unknown'
        ):
            raise ValueError('expected a wasm64 companion receipt')
        env[name] = str(guest)
    else:
        print(
            'Native providers only: run setup_source.py --wasm64 for wasm64 providers.',
            file=sys.stderr,
        )
    return env


def assemble(log, output):
    if sys.platform not in ('darwin', 'win32'):
        raise ValueError('run on native Windows or macOS')
    layout = stage.development_layout()
    records = capture(log)
    inputs = desktop_inputs(provider_receipt(records))
    if inputs.target not in DESKTOP_ARCHIVES:
        raise ValueError(f'unsupported desktop download: {inputs.target}')
    require_release(
        records, inputs.triple, ('jai', 'stage-dist', 'jai_native_providers')
    )
    compiler = binary(records, 'jai')
    runtime, _, _ = SDK['runtime_artifacts'](records, inputs.triple)
    destination, archive = stage._publication_paths(
        output / RELEASE, output / DESKTOP_ARCHIVES[inputs.target]
    )
    products = {
        'compiler': layout.compiler,
        'host-runtime': 'lib/jai/' + layout.archives[0],
    }
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        evidence = work / 'cargo-inputs.json'
        record_inputs(
            evidence,
            ROOT / 'Cargo.lock',
            {
                'compiler': (records, compiler, inputs.triple, 'bin'),
                'host-runtime': (
                    records,
                    runtime['runtime'],
                    inputs.triple,
                    'staticlib',
                ),
            },
        )
        cargo = json.loads(evidence.read_bytes())
        if any(
            product['rustc']['host'] != inputs.triple
            for product in cargo['products'].values()
        ):
            raise ValueError('expected native rustc build')
        hashes = {
            f'lib/jai/{name}': sha256(runtime[key])
            for name, key in zip(
                layout.archives,
                ('runtime', 'foreign_support', 'i128_builtins'),
                strict=True,
            )
        }
        windows = inputs.target.startswith('windows-')
        licenses = desktop_notices(work, cargo, products, windows)
        home = work / 'stage'
        env = provider_environment(inputs.triple)
        subprocess.run(
            [binary(records, 'stage-dist'), home, compiler], env=env, check=True
        )
        plan = desktop_plan(home, layout, inputs.target, licenses, products, hashes)
        stage._publish(
            destination,
            archive,
            plan,
            [ROOT / 'modules'],
            archive_tools=(zip_archive, verify_zip) if windows else None,
        )
    print(f'{sha256(archive)}  {archive.name}')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('cargo_jsonl', type=Path)
    parser.add_argument(
        'output', type=Path, help='existing directory outside the checkout'
    )
    args = parser.parse_args()
    try:
        assemble(args.cargo_jsonl, args.output)
    except (
        OSError,
        ValueError,
        stage.StageError,
        SDK['SetupError'],
        subprocess.CalledProcessError,
    ) as error:
        parser.exit(1, f'{error}\n')
