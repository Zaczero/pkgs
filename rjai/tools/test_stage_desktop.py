"""Binary desktop candidate policy and unpacked SDK attachment."""

import json
import os
import shutil
import subprocess
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest import mock

import desktop_metadata as metadata
import stage_desktop as desktop
import stage_dist as stage
from release_cargo import sha256
from release_name import DESKTOP_ARCHIVES, RELEASE


def write(path, data=b'fixture'):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    if path.parent.name == 'bin':
        path.chmod(0o755)
    return path


class DesktopTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.work = Path(tmp.name)

    def test_external_tools_do_not_remove_binding_notices(self):
        with mock.patch.object(desktop.notices, 'cargo_notices', return_value={}):
            root = desktop.desktop_notices(self.work, {'products': {}}, {}, False)
        files = json.loads((root / 'inventory.json').read_bytes())['files']
        for name, first_year in [('Clang.txt', '2007'), ('LLVM.txt', '2003')]:
            self.assertEqual(files[name], sha256(root / name))
            self.assertIn(f'Copyright (c) {first_year}-2019', (root / name).read_text())

    def test_rejects_producer_home_in_compiler_and_provider(self):
        for name, target, path, encoding in [
            ('bin/jai', 'macos-x64', '/Users/builder/src', 'utf-8'),
            ('bin/jai.exe', 'windows-x64', 'D:/Users/builder/src', 'utf-8'),
            (
                'modules/ImGui/bridge.lib',
                'windows-arm64',
                r'C:\USERS\builder\src',
                'utf-16le',
            ),
        ]:
            with self.subTest(name=name):
                file = stage.capture(
                    write(self.work / name, path.encode(encoding)), name
                )
                with self.assertRaisesRegex(
                    stage.StageError, 'embedded home directory'
                ):
                    desktop.check_build_paths(
                        [file],
                        target,
                        'bin/jai.exe' if target.startswith('windows-') else 'bin/jai',
                    )

    def test_native_archives_filter_private_tools_and_verify_notices(self):
        for platform, target in [
            ('darwin', 'macos-arm64'),
            ('darwin', 'macos-x64'),
            ('win32', 'windows-x64'),
            ('win32', 'windows-arm64'),
        ]:
            with self.subTest(target=target):
                with mock.patch.object(stage.sys, 'platform', platform):
                    layout = stage.development_layout()
                work = self.work / target
                home = work / 'private'
                triple, abi = next(
                    (triple, row[0])
                    for triple, row in metadata.DESKTOP.items()
                    if row[1] == target
                )
                for name in (
                    layout.required()
                    | stage.MODULE_NOTICES
                    | {stage.PROVIDER_INVENTORY}
                ):
                    write(home / name)
                credit = 'modules/freetype/notices/PROVENANCE.md'
                write(home / credit)
                providers = [
                    {
                        'build': {
                            'abi': name,
                            'provider': 'FreeType',
                            'notices': [{'relative_path': credit}],
                        }
                    }
                    for name in (abi, 'Wasm64')
                ]
                write(
                    home / stage.PROVIDER_INVENTORY,
                    json.dumps({'providers': providers}).encode(),
                )
                write(home / stage.AARCH64_PREFIX / 'sysroot/lib/libc.so')
                write(home / 'modules/ImGui/linux-x64/libImGuiBridge.a')
                write(home / 'modules/Vulkan/tests/sample.jai')
                api = target.replace('-', '_') + '.jai'
                write(home / 'modules/ImGui' / api)
                write(home / 'modules/freetype' / api)
                windows = platform == 'win32'
                adapter = 'ImGuiBridge.lib' if windows else 'libImGuiBridge.a'
                write(home / 'modules/ImGui' / target / adapter)
                licenses = work / 'notices'
                for name in stage.DESKTOP_NOTICES:
                    write(licenses / name)
                write(licenses / 'crates.json', b'{"demo@1":"MPL-2.0"}')
                write(licenses / 'crates/demo-1.txt')
                source = write(licenses / 'crates/demo-1.crate')
                products = {
                    'compiler': layout.compiler,
                    'host-runtime': 'lib/jai/' + layout.archives[0],
                }
                index = {
                    'rustc': {
                        'host': triple,
                        'version': '1.99.0-nightly',
                        'commit_hash': 'a' * 40,
                    },
                    'products': {
                        name: sha256(home / name) for name in products.values()
                    },
                    'native': {},
                    'files': {
                        path.relative_to(licenses).as_posix(): sha256(path)
                        for path in licenses.rglob('*')
                        if path.is_file()
                    },
                    'crates': {'demo@1': sha256(source)},
                }
                write(licenses / 'inventory.json', json.dumps(index).encode())
                args = home, layout, target, licenses, products, {}
                plan = desktop.desktop_plan(*args)
                archive = work / DESKTOP_ARCHIVES[target]
                stage._publish(
                    work / RELEASE,
                    archive,
                    plan,
                    [home],
                    archive_tools=(desktop.zip_archive, desktop.verify_zip)
                    if windows
                    else None,
                )
                extracted = work / 'unpacked 雪'
                shutil.unpack_archive(
                    archive, extracted, **({} if windows else {'filter': 'data'})
                )
                tree = extracted / RELEASE
                if not windows and os.name != 'nt':
                    self.assertTrue(os.access(tree / 'setup.sh', os.X_OK))
                    self.assertFalse(os.access(tree / 'lib/jai/external-llvm', os.X_OK))
                if windows and os.name != 'nt':
                    # zipfile extraction on Unix ignores the stored execute bits.
                    with zipfile.ZipFile(archive) as z:
                        mode = z.getinfo(f'{RELEASE}/{layout.compiler}').external_attr
                    (tree / layout.compiler).chmod((mode >> 16) & 0o777)
                handoff = work / 'candidate'
                handoff.mkdir()
                with (
                    mock.patch.object(stage, 'development_layout', return_value=layout),
                    mock.patch.dict(
                        os.environ,
                        SOURCE_SHA='1',
                        GITHUB_SHA='1',
                        GITHUB_RUN_ID='2',
                        GITHUB_RUN_ATTEMPT='1',
                    ),
                    mock.patch('builtins.print'),
                ):
                    metadata.export(
                        tree, archive, triple, handoff, None if windows else 77
                    )
                archive = handoff / archive.name
                report = json.loads((handoff / 'metadata.json').read_bytes())
                self.assertEqual(report['sha256'], sha256(archive))
                self.assertEqual(report['target'], triple)
                self.assertEqual(report['archive'], archive.name)
                self.assertEqual(
                    report.get('metal'), None if windows else 'unavailable'
                )
                self.assertNotIn(str(work), str(report))
                write(tree / credit, b'')
                with self.assertRaisesRegex(
                    stage.StageError, 'missing module notices.*PROVENANCE'
                ):
                    metadata.verify(tree, archive, triple)
                write(tree / credit)
                write(
                    tree / stage.PROVIDER_INVENTORY,
                    json.dumps({'providers': providers[:1]}).encode(),
                )
                with self.assertRaisesRegex(ValueError, 'matching native and wasm64'):
                    metadata.verify(tree, archive, triple)
                self.assertTrue((tree / layout.compiler).is_file())
                self.assertTrue((tree / 'lib/jai/external-llvm').is_file())
                self.assertTrue(
                    (tree / ('setup.cmd' if windows else 'setup.sh')).is_file()
                )
                for excluded in [
                    layout.linker,
                    layout.archiver,
                    stage.AARCH64_PREFIX,
                    'modules/ImGui/linux-x64',
                    'modules/Vulkan/tests',
                ]:
                    self.assertFalse((tree / excluded).exists())
                if windows:
                    script = (tree / 'setup.cmd').read_bytes()
                    self.assertEqual(
                        script, script.replace(b'\r\n', b'\n').replace(b'\n', b'\r\n')
                    )
                    with zipfile.ZipFile(archive, 'a') as z:
                        z.writestr('unexpected', b'x')
                    with self.assertRaisesRegex(stage.StageError, 'inventory'):
                        desktop.verify_zip(archive, RELEASE, plan)
                if windows:
                    (home / 'setup.cmd').unlink()
                (home / credit).unlink()
                with self.assertRaisesRegex(
                    stage.StageError, 'missing module notices.*PROVENANCE'
                ):
                    desktop.desktop_plan(*args)
                write(home / credit)
                if windows:
                    (home / 'setup.cmd').unlink()
                source.write_bytes(b'changed')
                with self.assertRaisesRegex(stage.StageError, 'demo-1.crate'):
                    desktop.desktop_plan(*args)

    @unittest.skipUnless(os.name == 'nt', 'Windows LLVM and cmd.exe')
    def test_windows_setup_uses_external_tools_and_preserves_conflicts(self):
        home = self.work / 'unpacked 雪!'
        (home / 'bin').mkdir(parents=True)
        desktop.setup_script('windows-x64', home)
        env = os.environ.copy()
        for key in ('JAI_LIBLLVM', 'JAI_LLD', 'JAI_LLVM_AR'):
            env.pop(key, None)

        def setup(**overrides):
            return subprocess.run(
                [env['COMSPEC'], '/d', '/c', home / 'setup.cmd'],
                env=env | overrides,
                cwd=self.work,
                capture_output=True,
                check=False,
            )

        for key in ('JAI_LIBLLVM', 'JAI_LLD', 'JAI_LLVM_AR'):
            self.assertNotEqual(setup(**{key: 'missing/tool'}).returncode, 0)
        self.assertNotEqual(setup(JAI_LLD=shutil.which('llvm-ar.exe')).returncode, 0)
        self.assertEqual(list((home / 'bin').iterdir()), [])
        collision = write(home / 'bin/lld.exe.99.99.tmp', b'keep')
        self.assertNotEqual(setup(RANDOM='99').returncode, 0)
        self.assertEqual(collision.read_bytes(), b'keep')
        collision.unlink()
        result = setup()
        self.assertEqual(result.returncode, 0, result.stderr)
        home = home.rename(self.work / 'moved 雪')
        env['PATH'] = f'{home / "bin"};{env["PATH"]}'
        self.assertEqual(setup().returncode, 0)
        ar = home / 'bin/llvm-ar.exe'
        ar.unlink()
        write(ar, b'keep')
        self.assertNotEqual(setup().returncode, 0)
        self.assertEqual(ar.read_bytes(), b'keep')
        self.assertEqual(
            sorted(p.name for p in ar.parent.iterdir()), ['lld.exe', 'llvm-ar.exe']
        )

    @unittest.skipIf(os.name == 'nt', 'POSIX shell')
    def test_macos_setup_can_move_without_the_build_checkout(self):
        home = self.work / 'unpacked 雪'
        (home / 'bin').mkdir(parents=True)
        script = desktop.setup_script('macos-x64', home)
        shutil.copyfile(script.source, home / 'setup.sh')
        (home / 'setup.sh').chmod(script.mode)
        tools = self.work / 'external LLVM/bin'
        for name in ('llvm-ar', 'ld64.lld'):
            write(tools / name, b'#!/bin/sh\n[ "$2" != invalid ]\n')
        write(tools / 'llvm-config', b'#!/bin/sh\ndirname "$0"\n')
        write(tools / 'libLLVM.23.dylib')
        env = {'PATH': f'{tools}:/usr/bin:/bin:{os.environ["PATH"]}'}

        def setup(**overrides):
            return subprocess.run(
                [home / 'setup.sh'],
                cwd=self.work,
                env=env | overrides,
                check=False,
                capture_output=True,
            )

        for key in ('JAI_LIBLLVM', 'JAI_LLD', 'JAI_LLVM_AR'):
            self.assertNotEqual(setup(**{key: '/missing/tool'}).returncode, 0)
        self.assertEqual(list((home / 'bin').iterdir()), [])
        result = setup()
        self.assertEqual(result.returncode, 0, result.stderr)
        home = home.rename(self.work / 'moved')
        self.assertEqual(setup(PATH=f'{home}/bin:{env["PATH"]}').returncode, 0)
        self.assertTrue((home / 'bin/lld').samefile(tools / 'ld64.lld'))
        self.assertTrue((home / 'bin/llvm-ar').samefile(tools / 'llvm-ar'))
        (home / 'bin/lld').unlink()
        old = write(home / 'bin/lld', b'keep')
        self.assertNotEqual(setup().returncode, 0)
        self.assertEqual(old.read_bytes(), b'keep')
