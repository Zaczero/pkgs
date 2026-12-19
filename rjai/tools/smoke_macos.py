"""Run the macOS tests against a relocated installation.

From the matching source tree: python3 tools/smoke_macos.py /absolute/prefix
Uses the selected macOS SDK and a fresh local temporary directory. Exit 77
means both controls found no Metal device and all other gates passed. Pass
--gui on a logged-in desktop with NSOpenGL 4.1 to run window programs
instead of only linking them. Repeat natively for each architecture.
"""

import argparse
import os
import platform
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

MODULES = Path(__file__).resolve().parents[1] / 'modules'
HEADLESS = (
    'Objective_C/tests/compile_time',
    'Objective_C/tests/dispatch',
    'Objective_C/tests/foundation',
    'Objective_C/tests/appkit',
    'Input/tests/darwin_text',
    'Darwin/tests/abi',
    'Darwin/tests/events',
    'Darwin/tests/fsevents',
    'File_Watcher/tests/darwin',
    'File_Watcher/tests/darwin_overflow',
    'macos/Toolchain/tests/sdk',
    'MacOS_Bundler/tests/bundle',
    'Metal/tests/properties',
)
GUI = (
    'Metal/tests/window',
    'Objective_C/tests/window',
    'Window_Creation/tests/darwin_events',
    'Window_Creation/tests/darwin_file_drop',
    'Window_Creation/tests/darwin_gl',
)
COMPUTE = 'Metal/tests/compute'


def run(cwd, *cmd, device=False):
    print('RUN', *cmd, flush=True)
    result = subprocess.run(cmd, cwd=cwd, timeout=90, check=False)
    if device and result.returncode == 77:
        return 77
    result.check_returncode()
    return 0


def smoke(prefix, work, *, gui=False):
    # Only the test inputs come from source; ordinary imports must resolve via
    # the installed driver, even when running from a developer checkout.
    for key in (
        'JAI_MODULES_DIR',
        'JAI_RUNTIME_STATICLIB',
        'JAI_LLD',
        'JAI_LLVM_AR',
        'JAI_LIBLLVM',
    ):
        os.environ.pop(key, None)
    os.environ['TMPDIR'] = str(work)
    os.environ.setdefault('MACOSX_DEPLOYMENT_TARGET', '11.0')
    if not os.environ.get('SDKROOT'):
        os.environ['SDKROOT'] = subprocess.check_output(
            ['/usr/bin/xcrun', '--sdk', 'macosx', '--show-sdk-path'],
            cwd=work,
            text=True,
            timeout=30,
        ).rstrip('\n')
    jai = prefix / 'bin/jai'
    print(platform.platform(), jai, os.environ['SDKROOT'], flush=True)
    run(work, '/usr/bin/file', jai)
    run(work, '/usr/bin/shasum', '-a', '256', jai)
    sdk = work / 'sdk'
    run(
        work,
        '/usr/bin/clang',
        '-fobjc-arc',
        '-Wall',
        '-Werror',
        MODULES / 'Metal/tests/sdk.m',
        '-framework',
        'Foundation',
        '-framework',
        'Metal',
        '-framework',
        'CoreGraphics',
        '-framework',
        'QuartzCore',
        '-o',
        sdk,
    )
    control = run(work, sdk, device=True)
    for name in (*HEADLESS, *GUI, COMPUTE):
        folder = work / name.replace('/', '_')
        folder.mkdir()
        cwd = folder / 'empty'
        cwd.mkdir()
        source = folder / 'probe.jai'
        if name in ('File_Watcher/tests/darwin_overflow', 'Input/tests/darwin_text'):
            # These white-box fixtures #load ../module.jai. Never stage a
            # checkout implementation or write tests into the installation.
            shutil.copytree(
                prefix / 'modules' / name.split('/')[0],
                folder / 'module',
                ignore=shutil.ignore_patterns('tests'),
            )
            source = folder / 'module/tests/probe.jai'
            source.parent.mkdir()
        shutil.copyfile(MODULES / (name + '.jai'), source)
        target = folder / 'app'
        run(folder, jai, 'build', source, '-j', '1', '-no_cwd', '-o', target, '-q')
        if not target.is_file() or not os.access(target, os.X_OK):
            raise SystemExit(f'No executable for {name}')
        if name in GUI and not gui:
            print('LINK ONLY', name, flush=True)
            continue
        if name == 'MacOS_Bundler/tests/bundle':
            run(cwd, '/bin/sh', MODULES / 'MacOS_Bundler/tests/check.sh', target)
            # A build script may consume the bundle immediately after a statement call.
            source.write_text(
                '#import "MacOS_Bundler";\n#import "File";\n'
                '#run { create_app_bundle("Repeat", "app");\n'
                '       write_entire_file("consumed", "yes"); }\nmain :: () {}\n',
                encoding='utf-8',
            )
            cmd = (
                jai,
                'build',
                source,
                '-j',
                '1',
                '-no_cwd',
                '-o',
                folder / 'driver',
                '-q',
            )
            run(folder, *cmd)
            marker = folder / 'consumed'
            if marker.read_bytes() != b'yes':
                raise SystemExit('Fresh bundle was not consumed')
            marker.write_bytes(b'no')
            saved = folder / 'Repeat.app/Contents/Resources/valuable'
            saved.write_bytes(b'keep')
            retry = subprocess.run(
                cmd, cwd=folder, timeout=90, capture_output=True, check=False
            )
            if (
                retry.returncode <= 0
                or b'MacOS_Bundler: could not publish Repeat.app'
                not in retry.stdout + retry.stderr
                or marker.read_bytes() != b'no'
                or saved.read_bytes() != b'keep'
            ):
                raise SystemExit(f'Failed bundle rebuild did not stop safely: {retry}')
        else:
            status = run(cwd, target, device=name == COMPUTE)
            if name == COMPUTE and status != control:
                raise SystemExit(f'Metal mismatch: SDK={control}, Jai={status}')
        if name == COMPUTE and control == 77:
            print('UNAVAILABLE: no default Metal device (SDK and Jai)', flush=True)
        else:
            print('PASS', name, flush=True)
    return control


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('prefix', type=Path)
    parser.add_argument(
        '--gui', action='store_true', help='run window tests on a logged-in desktop'
    )
    args = parser.parse_args()
    if sys.platform != 'darwin':
        parser.error('requires a macOS host')
    with tempfile.TemporaryDirectory(prefix='Apple 猫 ') as work:
        return smoke(
            args.prefix.resolve(strict=True), Path(work).resolve(), gui=args.gui
        )


if __name__ == '__main__':
    sys.exit(main())
