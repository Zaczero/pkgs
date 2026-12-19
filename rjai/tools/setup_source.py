#!/usr/bin/env python3
"""Attach the bundled providers and optional cross targets to a source compiler."""

import argparse
import filecmp
import json
import os
import runpy
import shutil
import stat
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import NamedTuple

# A source install (even --help or failed preflight) must not cache imports
# beside the scripts in a checkout or unpacked release.
if __name__ == '__main__':
    sys.dont_write_bytecode = True

import stage_dist
from cargo_artifacts import binary, capture, provider_receipt

ROOT = Path(__file__).resolve().parents[1]
TARGET = ROOT / 'target'


def tool(name, hint):
    # Older shutil.which on Windows implicitly searches the working directory
    # before PATH and may select a batch file instead of the native executable.
    if sys.platform == 'win32':
        executable = name if name.lower().endswith('.exe') else name + '.exe'
        entries = ('',) if os.path.dirname(executable) else os.get_exec_path()
        for entry in entries:
            candidate = Path(entry) / executable
            if candidate.is_file():
                return str(candidate.absolute())
        raise ValueError(f'cannot find {executable}; install {hint}')
    found = shutil.which(name)
    if not found:
        raise ValueError(f'cannot find {name} on PATH; install {hint}')
    return str(Path(found).absolute())


def target_tool(triple, variable, default, hint):
    # Match the provider build's Cargo target-specific tool precedence.
    for suffix in (triple, triple.replace('-', '_')):
        key = f'{variable}_{suffix}'
        if key in os.environ:
            return tool(os.environ[key], hint)
    return tool(default, hint) if default is not None else None


def setup_directory(directory):
    directory.mkdir(exist_ok=True)
    metadata = directory.lstat()
    if stat.S_ISLNK(metadata.st_mode) or (
        getattr(metadata, 'st_file_attributes', 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
    ):
        raise ValueError(f'refusing to write through symlink or junction {directory}')


def copy_windows_tool(source, destination):
    # Windows symlinks may require elevation. Publish complete, independent
    # copies; Windows rename refuses an existing file, even on a racing setup.
    if destination.is_symlink():
        raise ValueError(f'refusing to replace symlink {destination}')
    if destination.exists():
        if destination.is_file() and filecmp.cmp(source, destination, shallow=False):
            return
        raise ValueError(f'{destination} differs; remove it before switching LLVM')
    with tempfile.TemporaryDirectory(dir=destination.parent) as tmp:
        staged = Path(tmp) / destination.name
        shutil.copyfile(source, staged)
        staged.rename(destination)


def link_tools(root):
    try:
        linker = stage_dist.resolve_lld_source()
    except stage_dist.StageError as error:
        raise ValueError(str(error)) from error
    directory = root / 'bin'
    setup_directory(directory)
    for name, source in (
        (
            'lld' if sys.platform in ('win32', 'darwin') else 'lld-linux',
            linker,
        ),
        (
            'llvm-ar',
            tool(
                os.environ.get('JAI_LLVM_AR', 'llvm-ar'), 'LLVM (put LLVM bin on PATH)'
            ),
        ),
    ):
        if sys.platform == 'win32':
            copy_windows_tool(source, directory / (name + '.exe'))
            continue
        destination = directory / name
        if destination.is_symlink() and destination.samefile(source):
            continue
        destination.symlink_to(source)


def build(work, *args, **tools):
    log = work / 'cargo.jsonl'
    with log.open('wb') as stream:
        subprocess.run(
            [
                'cargo',
                'build',
                '--locked',
                '--message-format=json-render-diagnostics',
                *args,
            ],
            env=os.environ | tools,
            cwd=ROOT,
            stdout=stream,
            check=True,
        )
    return capture(log)


def cross_input(cc, name):
    path = Path(
        subprocess.check_output([cc, '-print-file-name=' + name], text=True).strip()
    )
    if not path.is_absolute() or not path.is_file():
        raise ValueError(
            f'{cc} cannot locate {name}; install AArch64 GNU libc and libgcc development files'
        )
    return path.resolve(strict=True)


def link_sysroot(directory, cc, sdk):
    # Debian cross GCC reports '/' as its sysroot. Ask for the actual selected
    # files instead; never copy or pass the host root as a target SDK.
    libc = cross_input(cc, 'crt1.o').parent
    headers = libc.parent
    if not (headers / 'include/features.h').is_file() or headers == Path('/usr'):
        raise ValueError(
            f'expected cross glibc headers beside {libc}; install libc6-dev-arm64-cross or an equivalent GNU cross SDK'
        )
    lib = directory / 'lib'
    lib.mkdir(parents=True)
    for name in (
        'ld-linux-aarch64.so.1',
        'crt1.o',
        'Scrt1.o',
        'crti.o',
        'crtn.o',
        'libc.so.6',
        'libc_nonshared.a',
        'libm.so.6',
        'libpthread.a',
        'libdl.a',
        'libgcc_s.so.1',
    ):
        (lib / name).symlink_to(cross_input(cc, name))
    # Distro linker scripts can name an absolute cross prefix outside the new root.
    (lib / 'libc.so').write_text(sdk['LIBC_LINKER_SCRIPT'])
    (lib / 'libm.so').symlink_to('libm.so.6')
    gcc = (
        directory
        / 'usr/lib/gcc'
        / sdk['TARGET_TRIPLE']
        / cross_input(cc, 'libgcc.a').parent.name
    )
    gcc.mkdir(parents=True)
    for name in (
        'libgcc.a',
        'libgcc_eh.a',
        'crtbegin.o',
        'crtbeginS.o',
        'crtend.o',
        'crtendS.o',
    ):
        (gcc / name).symlink_to(cross_input(cc, name))
    return headers


def setup_arm(work, prefix, sdk):
    cc = tool(prefix + 'gcc', 'gcc-aarch64-linux-gnu and libc6-dev-arm64-cross')
    ar = tool(prefix + 'ar', 'binutils-aarch64-linux-gnu')
    xxhsum = Path(tool('xxhsum', 'xxhash'))
    machine = subprocess.check_output([cc, '-dumpmachine'], text=True).strip()
    if not machine.startswith('aarch64-') or not machine.endswith('-linux-gnu'):
        raise ValueError(f'{cc} targets {machine}; expected AArch64 GNU/Linux')
    dest = sdk['DEFAULT_DESTINATION']
    previous = dest.resolve() if dest.is_symlink() else None
    if previous and (
        previous.parent != TARGET or not previous.name.startswith('.source-arm-')
    ):
        raise ValueError(
            f'refusing to replace another SDK at {dest}; use a fresh checkout'
        )
    headers = link_sysroot(work / 'sysroot', cc, sdk)
    env = {'CC_aarch64_unknown_linux_gnu': cc, 'AR_aarch64_unknown_linux_gnu': ar}
    target = ['--target', sdk['TARGET_TRIPLE']]
    sdk['install_deadline'](60)
    try:
        source_id = sdk['runtime_source_hash'](ROOT, xxhsum, work)
    finally:
        sdk['clear_deadline']()
    runtime = build(
        work,
        *target,
        '-p',
        'jai_runtime_staticlib',
        '-p',
        'jai_native_providers',
        **env,
    )
    receipt = provider_receipt(runtime)
    sdk['install_target_runtime'](
        work, source_id, *sdk['runtime_artifacts'](runtime, sdk['TARGET_TRIPLE'])
    )
    (work / 'bin').mkdir()
    (work / 'bin/xxhsum').symlink_to(xxhsum)
    sdk['write_manifest'](work, {'components': {'headers': str(headers)}})
    # Only the regular-file copy under the target triple is consumed by Jai.
    shutil.rmtree(work / 'sysroot')
    (work / 'cargo.jsonl').unlink()
    sdk['publish'](dest, work, previous)
    return receipt


# The two recipes spell Apple Silicon differently. Select both from Cargo's
# exact native provider build, not the architecture running Python.
DESKTOP = {
    'x86_64-pc-windows-msvc': (
        'WindowsX86_64Msvc',
        'windows-x64',
        'windows-x86_64-msvc',
        'windows-x86_64-msvc',
    ),
    'aarch64-pc-windows-msvc': (
        'WindowsAarch64Msvc',
        'windows-arm64',
        'windows-aarch64-msvc',
        'windows-aarch64-msvc',
    ),
    'x86_64-apple-darwin': ('MacosX86_64', 'macos-x64', 'macos-x86_64', 'macos-x86_64'),
    'aarch64-apple-darwin': (
        'MacosAarch64',
        'macos-arm64',
        'macos-aarch64',
        'macos-arm64',
    ),
}


class DesktopInputs(NamedTuple):
    triple: str
    target: str
    ft_target: str
    imgui_target: str
    include: Path
    native: Path


def desktop_inputs(receipt, expected=None):
    doc = json.loads(receipt.read_bytes())
    triple = doc.get('cargo_target')
    if (
        doc.get('document_kind') != 'build_receipt'
        or doc.get('schema_version') != 1
        or triple not in DESKTOP
        or (expected is not None and triple != expected)
    ):
        raise ValueError(
            f'expected {expected or "Windows or macOS"} build receipt v1: {receipt}'
        )
    abi, target, ft_target, imgui_target = DESKTOP[triple]
    windows = sys.platform == 'win32'
    if windows != target.startswith('windows-'):
        raise ValueError(f'wrong native provider target {triple} for {sys.platform}')
    try:
        (ft,) = [
            p
            for p in doc['providers']
            if p['provider'] == 'FreeType' and p['abi'] == abi
        ]
        include = receipt.parent / ft['headers']['include_root']
        (archive,) = [
            receipt.parent / a['file']['relative_path']
            for a in ft['artifacts']
            if a['kind'] == 'StaticArchive'
        ]
    except (KeyError, ValueError, TypeError) as error:
        raise ValueError(
            f'expected one configured FreeType provider for {abi} in {receipt}'
        ) from error
    if archive.name != (
        'freetype.lib' if windows else 'libfreetype.a'
    ) or not stat.S_ISREG(archive.stat().st_mode):
        raise ValueError(f'expected native FreeType archive: {archive}')
    return DesktopInputs(
        triple, target, ft_target, imgui_target, include, archive.parent
    )


def publish_desktop(outputs):
    # Check the whole set before adding anything. Never overwrite local files,
    # including a concurrent setup's output. Publish the bridge before its API.
    pending = []
    for source, destination in outputs:
        if not source.stat().st_size:
            raise ValueError(f'empty generated file: {source}')
        if os.path.lexists(destination):
            if (
                destination.is_symlink()
                or not destination.is_file()
                or not filecmp.cmp(source, destination, shallow=False)
            ):
                raise ValueError(
                    f'{destination} differs; move aside generated files before rebuilding'
                )
        else:
            pending.append((source, destination))
    for _, destination in pending:
        setup_directory(destination.parent)
    for source, destination in pending:
        # Staged outputs are disposable. Windows rename alone refuses an
        # existing destination; POSIX rename would clobber a racing writer.
        if os.name == 'nt':
            source.rename(destination)
        else:
            os.link(source, destination)


def cross_provider(work, host, sdk):
    # Cargo's host can differ from Python's architecture under Rosetta.
    if sys.platform == 'win32':
        if host != 'x86_64-pc-windows-msvc':
            raise ValueError('--windows-arm64 requires a Windows x64 compiler host')
        triple = 'aarch64-pc-windows-msvc'
        # Keep LIB native for Cargo build scripts and the generators. Only
        # provider clang and CMake consume JAI_WINDOWS_ARM64_LIB.
        env = {}
    else:
        (triple,) = [t for t in DESKTOP if t.endswith('-apple-darwin') and t != host]
        env = {'SDKROOT': sdk}
    records = build(work, '-p', 'jai_native_providers', '--target', triple, **env)
    receipt = provider_receipt(records)
    return receipt, desktop_inputs(receipt, expected=triple)


def setup_desktop(work, receipts, cross):
    inputs = [desktop_inputs(receipts[0])]
    windows = sys.platform == 'win32'
    modules = ROOT / 'modules'
    ft = modules / 'freetype'
    imgui = modules / 'ImGui'
    clang = tool(os.environ.get('JAI_CLANG', 'clang'), 'Clang matching libclang')
    jai = binary(build(work, '-p', 'jai_driver', '--bin', 'jai'), 'jai')
    env = os.environ | {'JAI_MODULES_DIR': str(modules)}

    def run(*args, capture=False, cwd=work):
        result = subprocess.run(
            args,
            cwd=cwd,
            env=env,
            check=True,
            stdout=subprocess.PIPE if capture else None,
        )
        if capture:
            return result.stdout.decode('utf-8').removesuffix(
                '\r\n' if windows and result.stdout.endswith(b'\r\n') else '\n'
            )

    def generator(module):
        path = work / (module.name + '-generator' + ('.exe' if windows else ''))
        run(jai, 'build', module / 'generate.jai', '-release', '-o', path)
        return path

    resource = Path(run(clang, '-print-resource-dir', capture=True))
    if not resource.is_absolute() or not (resource / 'include/stdarg.h').is_file():
        raise ValueError(f'missing Clang resource headers: {resource}')
    sdk = ''
    if not windows:
        sdk = os.environ.get('SDKROOT') or run(
            'xcrun', '--sdk', 'macosx', '--show-sdk-path', capture=True
        )
        if not Path(sdk).is_absolute() or not Path(sdk).is_dir():
            raise ValueError(f'expected absolute macOS SDK directory: {sdk}')
        env['ZERO_AR_DATE'] = '1'
    if cross:
        receipt, companion = cross_provider(work, inputs[0].triple, sdk)
        receipts.append(receipt)
        inputs.append(companion)
    generators = generator(ft), generator(imgui)
    outputs = []
    for row in inputs:
        stage = work / row.target
        stage.mkdir()
        outputs.extend(desktop_outputs(stage, run, generators, sdk, resource, row))
    for directory in (modules, ft, imgui, *(imgui / row.target for row in inputs)):
        if os.path.lexists(directory):
            setup_directory(directory)
    publish_desktop(outputs)


def desktop_outputs(work, execute, generators, sdk, resource, inputs):
    triple, target, ft_target, imgui_target, include, native = inputs

    def run(*args):
        execute(*args, cwd=work)

    ft_generator, imgui_generator = generators
    ft = ROOT / 'modules/freetype'
    imgui = ROOT / 'modules/ImGui'
    bridge = imgui / 'bridge'
    vendor = ROOT / 'vendor/imgui'
    windows = sys.platform == 'win32'
    name = target.replace('-', '_') + '.jai'
    ft_api = work / ('ft-' + name)
    run(
        ft_generator,
        include,
        native,
        ft,
        ft_api,
        ft_target,
        *([sdk, resource] if sdk else []),
    )

    # Only the C adapter uses these sources. The external ImGui implementation
    # and SDL2 remain project link inputs (modules/ImGui/provider.md).
    run(sys.executable, '-I', imgui / 'prepare-bridge.py', 'dcimgui.cpp')
    sources = [
        Path('dcimgui.cpp'),
        *[
            bridge / 'backends' / f'dcimgui_impl_{backend}.cpp'
            for backend in ('sdl2', 'opengl3')
        ],
    ]
    dirs = [vendor, vendor / 'backends', bridge]
    if windows:
        adapter = work / 'ImGuiBridge.lib'
        run(
            tool('clang-cl', 'LLVM'),
            f'--target={triple}',
            '/nologo',
            '/utf-8',
            '/MD',
            '/EHsc',
            '/O2',
            '/Brepro',
            '/c',
            *('/I' + str(d) for d in dirs),
            *sources,
        )
        run(
            tool('llvm-lib', 'LLVM'),
            '/nologo',
            '/OUT:' + adapter.name,
            *(s.stem + '.obj' for s in sources),
        )
    else:
        adapter = work / 'libImGuiBridge.a'
        cpu = imgui_target.removeprefix('macos-')
        cxx = target_tool(triple, 'CXX', os.environ.get('CXX'), 'Clang++')
        run(
            *([cxx] if cxx else ['xcrun', '--sdk', 'macosx', 'clang++']),
            '-arch',
            cpu,
            '-isysroot',
            sdk,
            '-std=c++11',
            '-O2',
            '-c',
            *('-I' + str(d) for d in dirs),
            *sources,
        )
        run(
            'xcrun',
            'libtool',
            '-static',
            '-o',
            adapter,
            *(s.stem + '.o' for s in sources),
        )
    imgui_api = work / ('imgui-' + name)
    (work / 'parsed').mkdir()
    run(
        imgui_generator,
        bridge,
        'backends',
        'parsed',
        imgui_api,
        adapter,
        imgui_target,
        sdk,
        resource,
    )
    return [
        (ft_api, ft / name),
        (adapter, imgui / target / adapter.name),
        (imgui_api, imgui / name),
    ]


def setup(args):
    if args.macos_cross and sys.platform != 'darwin':
        raise ValueError('--macos-cross requires a macOS host')
    if args.windows_arm64 and sys.platform != 'win32':
        raise ValueError('--windows-arm64 requires a Windows host')
    if args.aarch64 and sys.platform != 'linux':
        raise ValueError('--aarch64 uses the Linux-hosted GNU cross SDK')
    tool(os.environ.get('CMAKE', 'cmake'), 'CMake')
    if sys.platform == 'win32':
        tool('ninja', 'Ninja for Windows providers')
        tool(os.environ.get('JAI_CLANG', 'clang'), 'Clang for Windows providers')
    else:
        tool('make', 'GNU Make for Unix Makefiles')
    setup_directory(TARGET)
    link_tools(ROOT)
    with tempfile.TemporaryDirectory(dir=TARGET) as tmp:
        work = Path(tmp)
        receipts = [provider_receipt(build(work, '-p', 'jai_native_providers'))]
        if (
            args.aarch64
            and json.loads(receipts[0].read_bytes())['cargo_target']
            == stage_dist.AARCH64_TARGET
        ):
            raise ValueError('Linux ARM64 providers are already native; omit --aarch64')
        if args.wasm64:
            guest = build(
                work,
                '-p',
                'jai_native_providers',
                '--target',
                'wasm64-unknown-unknown',
                '-Zbuild-std=core',
                CC_wasm64_unknown_unknown=target_tool(
                    'wasm64-unknown-unknown',
                    'CC',
                    os.environ.get('JAI_CLANG', 'clang'),
                    'Clang 23',
                ),
                AR_wasm64_unknown_unknown=target_tool(
                    'wasm64-unknown-unknown',
                    'AR',
                    os.environ.get('JAI_LLVM_AR', 'llvm-ar'),
                    'LLVM 23',
                ),
            )
            receipts.append(provider_receipt(guest))
        if args.aarch64:
            # Linux-only SDK imports fcntl and uses POSIX signals.
            sdk = runpy.run_path(str(ROOT / 'tools/setup-aarch64.py'))
            arm = Path(tempfile.mkdtemp(prefix='.source-arm-', dir=TARGET))
            try:
                receipts.append(setup_arm(arm, args.cross_prefix, sdk))
            except sdk['SetupError'] as error:
                raise ValueError(str(error)) from error
            finally:
                if sdk['DEFAULT_DESTINATION'].resolve() != arm:
                    shutil.rmtree(arm)
        if sys.platform in ('win32', 'darwin'):
            setup_desktop(work, receipts, args.macos_cross or args.windows_arm64)
        selection = work / 'source-providers.json'
        selection.write_text(
            json.dumps([str(path.resolve(strict=True)) for path in receipts]) + '\n'
        )
        selection.replace(TARGET / selection.name)
        print(f'Selected {len(receipts)} provider build(s) for {ROOT}')


def main():
    parser = argparse.ArgumentParser(
        description=__doc__,
        epilog=(
            'As in distribution staging, JAI_LLD selects the multicall LLD to install. '
            'JAI_LLD_LINK only overrides COFF linking at compile time. '
            'Windows x64 or ARM64 (native MSVC developer shell, LLVM including clang-cl and llvm-lib) '
            'and macOS (Xcode command line tools) also generate native FreeType and '
            'ImGui bindings and the ImGui adapter under modules/. Supply matching '
            'Clang and libclang (JAI_CLANG, LIBCLANG_PATH). Keep target and modules '
            'on one filesystem (macOS requires hard links). For ImGui and SDL2 link '
            'inputs see modules/ImGui/provider.md.'
        ),
    )
    parser.add_argument(
        '--aarch64',
        action='store_true',
        help='Linux x64 hosts: also include hosted Linux AArch64 (rustup target add aarch64-unknown-linux-gnu)',
    )
    parser.add_argument(
        '--windows-arm64',
        action='store_true',
        help='Windows x64 hosts: also build Windows ARM64 providers and bindings '
        '(install Rust std for aarch64-pc-windows-msvc; keep LIB for x64 and '
        'set JAI_WINDOWS_ARM64_LIB to the x64_arm64 developer shell LIB)',
    )
    parser.add_argument(
        '--macos-cross',
        action='store_true',
        help='macOS hosts: also build providers and bindings for the other Mac CPU '
        '(install Rust std for aarch64-apple-darwin or x86_64-apple-darwin)',
    )
    parser.add_argument(
        '--cross-prefix',
        default='aarch64-linux-gnu-',
        help='AArch64 GCC/binutils executable prefix',
    )
    parser.add_argument(
        '--wasm64',
        action='store_true',
        help='include wasm64 providers (rustup component add rust-src; Clang 23)',
    )
    args = parser.parse_args()
    try:
        setup(args)
    except (
        OSError,
        ValueError,
        subprocess.CalledProcessError,
    ) as error:
        parser.exit(
            1,
            f'error: {error}\nSee BUILD.md for target prerequisites.\n',
        )


if __name__ == '__main__':
    main()
