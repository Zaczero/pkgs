"""Source setup must work outside a POSIX developer shell."""

import json
import os
import runpy
import shutil
import subprocess
import sys
import tempfile
import unittest
from argparse import Namespace
from pathlib import Path
from unittest.mock import Mock, patch

import cross_runtime
import setup_source
from cargo_artifacts import capture, provider_receipt


def probe(command, **kwargs):
    return subprocess.CompletedProcess(command, int(command[2] == 'invalid'), b'', b'')


class SourceSetupTests(unittest.TestCase):
    def test_setup_cli_leaves_source_alone(self):
        with tempfile.TemporaryDirectory() as tmp:
            tools = Path(tmp) / 'tools'
            tools.mkdir()
            for name in (
                'setup_source.py',
                'cargo_artifacts.py',
                'stage_dist.py',
                'tool_lookup.py',
                'cross_runtime.py',
            ):
                shutil.copyfile(
                    Path(setup_source.__file__).with_name(name), tools / name
                )
            before = set(tools.iterdir())
            for script, flag, status in (
                ('setup_source.py', '--help', 0),
                ('setup_source.py', '--invalid', 2),
                ('stage_dist.py', '--invalid', 2),
            ):
                result = subprocess.run(
                    [sys.executable, '-E', '-S', str(Path('tools') / script), flag],
                    cwd=tmp,
                    check=False,
                    capture_output=True,
                )
                self.assertEqual(result.returncode, status, result.stderr)
                self.assertEqual(set(tools.iterdir()), before)

    def test_import_without_posix_sdk(self):
        with patch.dict(sys.modules, {'fcntl': None}):
            runpy.run_path(setup_source.__file__)

    @unittest.skipIf(sys.platform == 'win32', 'Unix compiler-home symlinks')
    def test_posix_linker_entries(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in ('ld.lld', 'ld64.lld', 'llvm-ar'):
                path = root / name
                path.touch(mode=0o700)
            for platform, name, expected in (
                ('linux', 'lld-linux', 'ld.lld'),
                ('darwin', 'lld', 'ld64.lld'),
            ):
                checkout = root / platform
                checkout.mkdir()
                with (
                    patch.dict(os.environ, {'PATH': tmp}, clear=True),
                    patch.object(sys, 'platform', platform),
                    patch.object(subprocess, 'run', side_effect=probe),
                ):
                    setup_source.link_tools(checkout)
                    self.assertTrue((checkout / 'bin' / name).samefile(root / expected))

    @unittest.skipUnless(sys.platform == 'linux', 'Linux ARM64 cross toolchain')
    def test_arm_sysroot_links_and_loads_the_same_unwinder(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'include').mkdir()
            (root / 'include/features.h').touch()
            lib = root / 'lib'
            lib.mkdir()

            def gcc_file(_cc, name):
                path = lib / name
                path.write_bytes(name.encode())
                return path

            with patch.object(setup_source, 'cross_input', gcc_file):
                setup_source.link_sysroot(root / 'build', 'gcc')
            cross_runtime.copy_link_sysroot(root / 'build', root / 'staged')
            shutil.rmtree(lib)
            for name in ('libgcc_s.so', 'libgcc_s.so.1'):
                path = root / 'staged/lib' / name
                self.assertEqual(path.read_bytes(), b'libgcc_s.so.1')

    def test_windows_tools_need_neither_make_nor_symlinks(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            tools = root / 'LLVM λ'
            tools.mkdir()
            for name in ('cmake', 'ninja', 'lld-link', 'ld.lld', 'llvm-ar'):
                (tools / (name + '.exe')).write_bytes(name.encode())
                (tools / (name + '.exe')).chmod(0o700)
            clang = root / 'selected clang.exe'
            clang.touch()
            env = {
                'PATH': str(tools),
                'JAI_LLD_LINK': str(tools / 'lld-link.exe'),
                'JAI_LLD': str(tools / 'ld.lld.exe'),
                'JAI_CLANG': str(clang),
                'CC_x86_64_pc_windows_msvc': 'clang-cl',
                'AR_x86_64_pc_windows_msvc': 'llvm-lib',
            }
            with (
                patch.dict(os.environ, env, clear=True),
                patch.object(sys, 'platform', 'win32'),
                patch.object(subprocess, 'run', side_effect=probe),
                patch.object(setup_source, 'ROOT', root),
                patch.object(setup_source, 'TARGET', root / 'target'),
                patch.object(setup_source, 'build', side_effect=InterruptedError),
            ):
                args = Namespace(
                    aarch64=False, wasm64=False, macos_cross=False, windows_arm64=False
                )
                with (
                    patch.dict(os.environ, {'JAI_CLANG': 'missing-clang'}),
                    self.assertRaisesRegex(ValueError, 'missing-clang'),
                ):
                    setup_source.setup(args)
                for wasm64 in (False, True):
                    args.wasm64 = wasm64
                    with self.assertRaises(InterruptedError):
                        setup_source.setup(args)
                linker = root / 'bin/lld.exe'
                self.assertFalse(linker.is_symlink())
                self.assertEqual(linker.read_bytes(), b'ld.lld')
                self.assertEqual((root / 'bin/llvm-ar.exe').read_bytes(), b'llvm-ar')
                linker.write_bytes(b'other')
                with self.assertRaisesRegex(ValueError, 'differs'):
                    setup_source.link_tools(root)
                self.assertEqual(linker.read_bytes(), b'other')
                self.assertEqual((tools / 'ld.lld.exe').read_bytes(), b'ld.lld')

    def test_windows_coff_override_is_not_the_multicall_linker(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            for name in ('lld-link', 'custom-coff', 'llvm-ar'):
                (root / f'{name}.exe').write_bytes(name.encode())
                (root / f'{name}.exe').chmod(0o700)
            with (
                patch.dict(
                    os.environ,
                    {'PATH': str(root), 'JAI_LLD_LINK': 'custom-coff'},
                    clear=True,
                ),
                patch.object(sys, 'platform', 'win32'),
                patch.object(subprocess, 'run', side_effect=probe),
            ):
                with (
                    patch.dict(os.environ, {'JAI_LLD': 'missing'}),
                    self.assertRaisesRegex(ValueError, 'does not fall back'),
                ):
                    setup_source.link_tools(root)
                setup_source.link_tools(root)
                self.assertEqual((root / 'bin/lld.exe').read_bytes(), b'lld-link')

    def test_windows_tool_search_skips_directories_and_batch_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            shadow = root / 'shadow'
            shadow.mkdir()
            tools = root / 'LLVM bin'
            tools.mkdir()
            for name in ('lld-link', 'llvm-ar'):
                (shadow / f'{name}.exe').mkdir()
                (shadow / f'{name}.cmd').write_bytes(b'not a native executable')
                (tools / f'{name}.exe').write_bytes(name.encode())
                (tools / f'{name}.exe').chmod(0o700)
            with (
                patch.dict(
                    os.environ,
                    {
                        'PATH': os.pathsep.join(map(str, (shadow, tools))),
                        'PATHEXT': '.CMD;.EXE',
                    },
                    clear=True,
                ),
                patch.object(sys, 'platform', 'win32'),
                patch.object(subprocess, 'run', side_effect=probe),
            ):
                setup_source.link_tools(root)
            self.assertEqual((root / 'bin/lld.exe').read_bytes(), b'lld-link')
            self.assertEqual((root / 'bin/llvm-ar.exe').read_bytes(), b'llvm-ar')

    def test_windows_tool_search_requires_explicit_current_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'clang.exe'
            path.touch()
            result = subprocess.run(
                [
                    sys.executable,
                    '-I',
                    '-B',
                    '-c',
                    'import sys; sys.path.insert(0, sys.argv[1]); '
                    'from tool_lookup import find_executable; '
                    "sys.platform = 'win32'; "
                    "assert find_executable('clang') is None; "
                    "assert find_executable('./clang') is not None",
                    str(Path(setup_source.__file__).resolve().parent),
                ],
                cwd=tmp,
                env=os.environ | {'PATH': ''},
                capture_output=True,
                check=False,
                timeout=30,
            )
            self.assertEqual(result.returncode, 0, result.stderr)

    def test_unicode_receipt_in_cargo_json_line(self):
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / 'messages'
            receipt = log.parent / 'build \u2028 λ' / 'native-providers.json'
            record = {
                'reason': 'build-script-executed',
                'env': [['JAI_NATIVE_PROVIDER_BUILD_RECEIPT_PATH', str(receipt)]],
            }
            log.write_text(
                json.dumps(record, ensure_ascii=False)
                + '\n{"reason":"build-finished","success":true}\n',
                encoding='utf-8',
            )
            self.assertEqual(provider_receipt(capture(log)), receipt)

    def test_native_freetype_receipt_selects_both_recipes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / 'SDK λ'
            module = 'payload/' + 'a' * 64 + '/freetype'
            (root / module / 'native').mkdir(parents=True)
            receipt = root / 'native-providers.json'
            for platform, triple, abi, target, ft_target, imgui_target, archive in (
                (
                    'darwin',
                    'x86_64-apple-darwin',
                    'MacosX86_64',
                    'macos-x64',
                    'macos-x86_64',
                    'macos-x86_64',
                    'libfreetype.a',
                ),
                (
                    'darwin',
                    'aarch64-apple-darwin',
                    'MacosAarch64',
                    'macos-arm64',
                    'macos-aarch64',
                    'macos-arm64',
                    'libfreetype.a',
                ),
                (
                    'win32',
                    'x86_64-pc-windows-msvc',
                    'WindowsX86_64Msvc',
                    'windows-x64',
                    'windows-x86_64-msvc',
                    'windows-x86_64-msvc',
                    'freetype.lib',
                ),
                (
                    'win32',
                    'aarch64-pc-windows-msvc',
                    'WindowsAarch64Msvc',
                    'windows-arm64',
                    'windows-aarch64-msvc',
                    'windows-aarch64-msvc',
                    'freetype.lib',
                ),
            ):
                with (
                    self.subTest(triple=triple),
                    patch.object(sys, 'platform', platform),
                ):
                    library = root / module / 'native' / archive
                    library.write_bytes(b'!<arch>\n')
                    ft = {
                        'provider': 'FreeType',
                        'abi': abi,
                        'headers': {'include_root': module + '/include'},
                        'artifacts': [
                            {
                                'kind': 'StaticArchive',
                                'file': {
                                    'relative_path': module + '/native/' + archive
                                },
                            }
                        ],
                    }
                    doc = {
                        'document_kind': 'build_receipt',
                        'schema_version': 1,
                        'cargo_target': triple,
                        'providers': [ft],
                    }
                    receipt.write_text(json.dumps(doc), encoding='utf-8')
                    self.assertEqual(
                        setup_source.desktop_inputs(receipt),
                        (
                            triple,
                            target,
                            ft_target,
                            imgui_target,
                            root / module / 'include',
                            root / module / 'native',
                        ),
                    )
                    if platform == 'darwin':
                        other = (
                            'x86_64-apple-darwin'
                            if triple.startswith('aarch64')
                            else 'aarch64-apple-darwin'
                        )
                        self.check_macos_cross(root, receipt, other, triple)
                    elif target == 'windows-arm64':
                        self.check_windows_cross(root, receipt, triple)
                    library.unlink()
                    with self.assertRaises(FileNotFoundError):
                        setup_source.desktop_inputs(receipt)
                    receipt.write_text(
                        json.dumps(doc | {'schema_version': 2}), encoding='utf-8'
                    )
                    with self.assertRaisesRegex(ValueError, 'receipt'):
                        setup_source.desktop_inputs(receipt)
                    ft['abi'] = 'LinuxX86_64Gnu'
                    receipt.write_text(json.dumps(doc), encoding='utf-8')
                    with self.assertRaisesRegex(ValueError, 'FreeType'):
                        setup_source.desktop_inputs(receipt)

    def check_windows_cross(self, work, receipt, triple):
        with (
            patch.dict(os.environ, {'LIB': 'host', 'JAI_WINDOWS_ARM64_LIB': 'arm'}),
            patch.object(subprocess, 'run') as build,
            patch.object(setup_source, 'capture'),
            patch.object(setup_source, 'provider_receipt', return_value=receipt),
            patch.object(setup_source, 'tool', side_effect=lambda name, _hint: name),
        ):
            path, inputs = setup_source.cross_provider(
                work, 'x86_64-pc-windows-msvc', ''
            )
            self.assertEqual(path, receipt)
            self.assertEqual(build.call_args.args[0][-2:], ['--target', triple])
            env = build.call_args.kwargs['env']
            self.assertEqual(env['LIB'], 'host')
            self.assertEqual(env['JAI_WINDOWS_ARM64_LIB'], 'arm')
            stage = work / inputs.target
            stage.mkdir()
            execute = Mock()
            outputs = setup_source.desktop_outputs(
                stage, execute, ('ft.exe', 'imgui.exe'), '', work, inputs
            )
            commands = [call.args for call in execute.call_args_list]
            self.assertEqual(commands[0][-1], 'windows-aarch64-msvc')
            self.assertIn(
                ('clang-cl', '--target=' + triple), [cmd[:2] for cmd in commands]
            )
            self.assertEqual(commands[-1][-3:], ('windows-aarch64-msvc', '', work))
            self.assertEqual(
                [dest.name for _, dest in outputs],
                ['windows_arm64.jai', 'ImGuiBridge.lib', 'windows_arm64.jai'],
            )
            self.assertEqual(outputs[1][1].parent.name, 'windows-arm64')

    def test_native_linux_arm_does_not_install_a_duplicate_cross_sdk(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            receipt = root / 'receipt.json'
            receipt.write_text('{"cargo_target": "aarch64-unknown-linux-gnu"}')
            with (
                patch.object(sys, 'platform', 'linux'),
                patch.object(setup_source, 'TARGET', root),
                patch.object(setup_source, 'tool'),
                patch.object(setup_source, 'link_tools'),
                patch.object(setup_source, 'build'),
                patch.object(setup_source, 'provider_receipt', return_value=receipt),
                self.assertRaisesRegex(ValueError, 'omit --aarch64'),
            ):
                setup_source.setup(
                    Namespace(
                        aarch64=True,
                        wasm64=False,
                        macos_cross=False,
                        windows_arm64=False,
                    )
                )

    def test_windows_cross_refuses_non_windows_host_before_setup(self):
        with (
            patch.object(sys, 'platform', 'linux'),
            self.assertRaisesRegex(ValueError, 'Windows host'),
        ):
            setup_source.setup(Namespace(macos_cross=False, windows_arm64=True))

    def check_macos_cross(self, work, receipt, host, triple):
        records = [
            {
                'reason': 'build-script-executed',
                'env': [['JAI_NATIVE_PROVIDER_BUILD_RECEIPT_PATH', str(receipt)]],
            }
        ]
        key = triple.replace('-', '_')
        env = {
            'CC_' + key: 'target-cc',
            'CC': 'host-cc',
            'JAI_CLANG': 'generator-clang',
            'JAI_LLVM_AR': 'llvm-ar',
        }
        with (
            patch.dict(os.environ, env, clear=True),
            patch.object(subprocess, 'run') as run,
            patch.object(setup_source, 'capture', return_value=records),
        ):
            path, inputs = setup_source.cross_provider(work, host, str(work))
            self.assertEqual(path, receipt)
            self.assertEqual(inputs.triple, triple)
            run.assert_called_once()
            self.assertEqual(
                run.call_args.args[0][-4:],
                ['-p', 'jai_native_providers', '--target', triple],
            )
            self.assertEqual(run.call_args.kwargs['env'], env | {'SDKROOT': str(work)})
            stage = work / inputs.target
            stage.mkdir()
            execute = Mock()
            os.environ['CXX_' + key] = sys.executable
            outputs = setup_source.desktop_outputs(
                stage, execute, ('ft', 'imgui'), str(work), work, inputs
            )
            commands = [call.args for call in execute.call_args_list]
            self.assertEqual(commands[0][:3], ('ft', inputs.include, inputs.native))
            self.assertEqual(commands[0][-3:], (inputs.ft_target, str(work), work))
            cpu = inputs.imgui_target.removeprefix('macos-')
            self.assertIn(
                (sys.executable, '-arch', cpu, '-isysroot', str(work)),
                [cmd[:5] for cmd in commands],
            )
            adapter, destination = outputs[1]
            self.assertEqual(destination.parent.name, inputs.target)
            self.assertEqual(
                commands[-1][-4:], (adapter, inputs.imgui_target, str(work), work)
            )
            with self.assertRaisesRegex(ValueError, host):
                setup_source.cross_provider(work, triple, str(work))

    def test_macos_cross_refuses_non_mac_host_before_setup(self):
        with (
            patch.object(sys, 'platform', 'linux'),
            self.assertRaisesRegex(ValueError, 'macOS host'),
        ):
            setup_source.setup(Namespace(macos_cross=True))

    def test_bridge_and_api_publication_preserves_conflicts(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            archive, api = root / 'archive', root / 'api'
            archive.write_bytes(b'bridge')
            api.write_bytes(b'bindings')
            installed = root / 'module.jai'
            adapter = root / 'native/adapter'
            outputs = [(archive, adapter), (api, installed)]
            installed.write_bytes(b'local edits')
            with self.assertRaisesRegex(ValueError, 'differs'):
                setup_source.publish_desktop(outputs)
            self.assertFalse(adapter.parent.exists())
            self.assertEqual(installed.read_bytes(), b'local edits')
            installed.unlink()
            setup_source.publish_desktop(outputs)
            if os.name == 'nt':
                for src, dst in outputs:
                    self.assertFalse(src.exists())
                    shutil.copyfile(dst, src)
            setup_source.publish_desktop(outputs)
            self.assertEqual(installed.read_bytes(), b'bindings')
            self.assertEqual(adapter.read_bytes(), b'bridge')
