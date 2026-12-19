#!/usr/bin/env python3
"""Feed one immutable CI build's Cargo artifact captures to stage-release."""

import os
import platform
import runpy
import shutil
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from cargo_artifacts import binary, capture, provider_receipt
from release_cargo import record_inputs, require_release, sha256
from release_name import ARCHIVES, RELEASE
from release_notices import prepare as prepare_notices

REPO = Path(__file__).resolve().parents[2]
SDK = runpy.run_path(str(REPO / 'tools/setup-aarch64.py'))


def release_runtime(records, triple):
    """Reject a development runtime even when its ABI and target match."""
    require_release(records, triple)
    return SDK['runtime_artifacts'](records, triple)


def release_inputs(work, compiler, host_triple):
    """Select products once for local Cargo evidence and archive staging."""
    host, _, source_identity = release_runtime(compiler, host_triple)
    inputs = {
        'compiler': binary(compiler, 'jai'),
        'runtime': host['runtime'],
        'foreign-support': host['foreign_support'],
        'i128-builtins': host['i128_builtins'],
    }
    products = {
        'compiler': (compiler, inputs['compiler'], host_triple, 'bin'),
        'host-runtime': (compiler, host['runtime'], host_triple, 'staticlib'),
    }
    arm_selection = None
    triple = SDK['TARGET_TRIPLE']
    if host_triple != triple:
        arm_runtime = capture(work / 'arm-runtime.jsonl')
        arm_selection = release_runtime(arm_runtime, triple)
        if arm_selection[2] != source_identity:
            raise ValueError(f'{triple}: runtime sources differ from the host build')
        products['arm-runtime'] = (
            arm_runtime,
            arm_selection[0]['runtime'],
            triple,
            'staticlib',
        )
    hashes = record_inputs(work / 'cargo-inputs.json', REPO / 'Cargo.lock', products)
    return inputs, arm_selection, hashes


def install_cross_runtime(work, arm_selection, hashes):
    sdk = work / 'sdk-arm64'
    triple = SDK['TARGET_TRIPLE']
    # Use the same receipt and source identity as the pinned SDK setup, but
    # with archives from the AArch64 cross-build against Jammy's C headers.
    SDK['install_deadline'](600)
    try:
        source_id = SDK['runtime_source_hash'](REPO, Path(shutil.which('xxhsum')), work)
        SDK['install_target_runtime'](sdk, source_id, *arm_selection)
        installed = sdk / triple / SDK['RUNTIME_ARCHIVE_NAMES']['runtime']
        if sha256(installed) != hashes[arm_selection[0]['runtime']]:
            raise ValueError(f'{triple}: installed runtime differs from Cargo product')
    finally:
        SDK['clear_deadline']()
    return sdk / triple


def main(work, wasm):
    machine = platform.machine()
    host = {'aarch64': 'arm64', 'x86_64': 'x64'}[machine]
    compiler, producer, guest = (
        capture(work / (name + '.jsonl')) for name in ('compiler', 'producer', 'wasm')
    )
    inputs, arm_selection, hashes = release_inputs(
        work, compiler, f'{machine}-unknown-linux-gnu'
    )
    llvm = work / 'llvm'
    args = [
        binary(producer, 'stage-release'),
        work / RELEASE,
        work / ARCHIVES[f'linux-{host}'],
    ]
    for key, path in inputs.items():
        digest = hashes.get(path) or sha256(path)
        print(f'{digest}  {path}', flush=True)
        args.extend(('--' + key, path, digest))
    providers = [(producer, f'linux-{machine}-gnu', work / host)]
    if arm_selection is not None:
        runtime = install_cross_runtime(work, arm_selection, hashes)
        args.extend(('--aarch64-runtime', runtime))
        providers.append((
            capture(work / 'arm.jsonl'),
            'linux-aarch64-gnu',
            work / 'sdk-arm64/sysroot',
        ))
    providers.append((guest, 'wasm64', wasm))
    for records, abi, root in providers:
        args.extend((
            '--receipt',
            provider_receipt(records),
            '--provider-sysroot',
            abi,
            root,
        ))
    subprocess.run(
        [
            *args,
            '--python',
            sys.executable,
            '--host-cc',
            Path(shutil.which('cc')).resolve(),
            '--llvm-root',
            llvm,
            '--clang-notice',
            work / 'clang-LICENSE.TXT',
            '--llvm-notice',
            work / 'llvm-LICENSE.TXT',
            '--notices',
            prepare_notices(work),
            '--lld',
            llvm / 'bin/lld',
            '--llvm-ar',
            llvm / 'bin/llvm-ar',
            '--readelf',
            Path(shutil.which('readelf')).resolve(),
            '--scratch',
            work,
            '--epoch',
            os.environ['SOURCE_DATE_EPOCH'],
        ],
        check=True,
    )


if __name__ == '__main__':
    main(*map(Path, sys.argv[1:]))
