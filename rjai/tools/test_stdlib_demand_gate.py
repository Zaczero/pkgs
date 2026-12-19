"""Keep the installed module gate aligned with the distribution's module roots."""

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from stdlib_demand_gate import (
    ALIASES,
    DEMAND_PROBES,
    MODULES,
    ROOT,
    TARGET,
    applicable,
    cases,
    catalog_names,
    compiler_host,
    run_case,
    runners,
)


class DemandGateTests(unittest.TestCase):
    def test_channel_cases_share_no_endpoints(self):
        endpoints = set()
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch('stdlib_demand_gate.command', return_value={'error': 'capture only'}),
        ):
            for case in cases(['x64'], ['checked', 'release'], 'x64'):
                if case[3] != 'Shared_Memory_Channel.host':
                    continue
                source = run_case(case, None, Path(tmp), 'x64', {})['source']
                for line in source.splitlines():
                    if line.strip().startswith(('name :=', 'next_name :=')):
                        endpoints.add(line.split('"')[1])
        self.assertEqual(len(endpoints), 4)

    def test_channel_requires_exact_compile_time_output(self):
        case = next(
            c
            for c in cases(['x64'], ['checked'], 'x64')
            if c[3] == 'Shared_Memory_Channel.host'
        )
        for suffix, expected in [('', 'pass'), ('\n', 'fail')]:

            def command(argv, wd, suffix=suffix):
                output = ''
                if 'build' in argv:
                    self.assertIn('-quiet', argv)
                    Path(argv[-1]).touch()
                    source = (wd / 'main.jai').read_text(encoding='utf-8')
                    output = source.split('next_name := "')[1].split('"')[0] + suffix
                return {'rc': 0, 'stdout': output, 'stderr': ''}

            with (
                tempfile.TemporaryDirectory() as tmp,
                patch('stdlib_demand_gate.command', command),
            ):
                row = run_case(case, None, Path(tmp), 'x64', {'x64': None})
                self.assertEqual(row['status'], expected)

    def test_checkout_matches_demand_probes(self):
        compiler = ROOT / 'crates/jai_compiler_schema/generated/compiler_module.jai'
        self.assertTrue(compiler.is_file())
        self.assertEqual(catalog_names(MODULES), DEMAND_PROBES.keys() - {'Compiler'})
        self.assertIn('Compiler', DEMAND_PROBES)
        self.assertTrue(DEMAND_PROBES.keys().isdisjoint(ALIASES))

    def test_nested_catalog_preserves_alias_spelling(self):
        with tempfile.TemporaryDirectory() as tmp:
            modules = Path(tmp)
            toolchain = modules / 'macOS/Toolchain/module.jai'
            toolchain.parent.mkdir(parents=True)
            toolchain.touch()
            names = catalog_names(modules)
            self.assertEqual(names, {'macOS/Toolchain'})
            self.assertFalse(names & DEMAND_PROBES.keys())

    def test_desktop_profiles(self):
        for host, (_, system, _) in TARGET.items():
            native = system != 'WASM'
            for alias, module in ALIASES.items():
                self.assertEqual(
                    applicable(alias, host, host), applicable(module, host, host)
                )
            self.assertEqual(applicable('macOS/Toolchain', host, host), native)
            self.assertTrue(applicable('Sound_Player', host, host))
            self.assertTrue(applicable('Protocol_For_Memory_Visualization', host, host))
            for module in ('Window_Creation/Native', 'Shared_Memory_Channel'):
                self.assertEqual(applicable(module, host, host), native)
            for module in (
                'Metal',
                'Metal/Window',
                'Objective_C/AppKit',
                'Objective_C/Foundation',
                'MacOS_Bundler',
                'macOS',
            ):
                self.assertEqual(applicable(module, host, host), system == 'MACOS')
            for module in (
                'd3d11',
                'd3d12',
                'dxgi',
                'd3d_compiler',
                'dxc_compiler',
                'Icon',
            ):
                self.assertEqual(applicable(module, host, host), system == 'WINDOWS')
            if not native:
                rows = list(cases([host], ['checked'], 'x64'))
                runs = {n for _, _, k, n, _ in rows if k == 'run'}
                self.assertIn('Sound_Player.silence', runs)
                self.assertNotIn('Shared_Memory_Channel.host', runs)
                continue
            for gui in (False, True):
                rows = list(cases([host], ['checked'], host, gui=gui))
                runs = {n for _, _, k, n, _ in rows if k == 'run'}
                self.assertIn('Sound_Player.mixer', runs)
                self.assertIn('Shared_Memory_Channel.host', runs)
                self.assertEqual('macos/Toolchain.sdk' in runs, system == 'MACOS')
                self.assertEqual('Metal.window' in runs, gui and system == 'MACOS')
                self.assertEqual('d3d11.warp' in runs, system == 'WINDOWS')
                self.assertEqual('d3d12.warp' in runs, system == 'WINDOWS')
                self.assertEqual('d3d11.compute' in runs, system == 'WINDOWS')
                self.assertEqual('d3d_compiler.file' in runs, system == 'WINDOWS')
                for os, name in [
                    ('MACOS', 'darwin_file_drop'),
                    ('WINDOWS', 'windows_drop'),
                    ('LINUX', 'x11'),
                ]:
                    self.assertEqual(
                        'Window_Creation.' + name in runs, gui and os == system
                    )

    @patch('stdlib_demand_gate.command')
    def test_compiler_host(self, command):
        with tempfile.TemporaryDirectory() as tmp:
            for host in TARGET.keys() - {'wasm64'}:
                command.return_value = {'rc': 0, 'stdout': f'compiler-host:{host}\r\n'}
                self.assertEqual(compiler_host('jai', Path(tmp))[0], host)
                self.assertNotIn('-target', command.call_args.args[0])
            for output in (
                '',
                'compiler-host:wasm64',
                'compiler-host:x64\ncompiler-host:arm64',
            ):
                command.return_value = {'rc': 0, 'stdout': output}
                with self.assertRaises(ValueError):
                    compiler_host('jai', Path(tmp))

    def test_cross_architecture(self):
        self.assertEqual(
            runners('macos-x64', 'darwin', 'arm64'),
            {'macos-x64': 'direct', 'wasm64': 'node'},
        )
        self.assertEqual(runners('arm64', 'linux', 'x86_64')['arm64'], 'qemu-aarch64')
        self.assertEqual(runners('arm64', 'linux', 'aarch64')['arm64'], 'direct')
        self.assertNotIn('arm64', runners('macos-arm64', 'darwin', 'arm64'))
        self.assertNotIn('windows-arm64', runners('windows-x64', 'win32', 'AMD64'))
        self.assertEqual(
            runners('windows-x64', 'win32', 'ARM64')['windows-arm64'], 'direct'
        )
        self.assertFalse(applicable('Autorun', 'arm64', 'x64'))
        rows = list(cases(['arm64'], ['checked'], 'x64'))
        self.assertFalse(
            any(k == 'host' or n == 'File.native_file' for _, _, k, n, _ in rows)
        )
        (source,) = [s for _, _, k, n, s in rows if (k, n) == ('demand', 'Platform')]
        self.assertIn('OS == .LINUX && CPU == .ARM64', source)
        self.assertIn('M.HOST_OS == .LINUX && M.HOST_CPU == .X64', source)
        self.assertIn('M.IS_CROSS == true', source)

    def test_hosted_callers(self):
        for target in TARGET:
            rows = list(cases([target], ['checked'], 'macos-x64'))
            runs = {name for _, _, kind, name, _ in rows if kind == 'run'}
            for name in ('Basic.hosted', 'File.whole_file', 'System.process'):
                self.assertEqual(name in runs, target != 'wasm64')
            native = target == 'macos-x64'
            self.assertEqual('Objective_C.compile_time' in runs, native)
            (source,) = [
                s for _, _, k, n, s in rows if (k, n) == ('demand', 'Platform')
            ]
            self.assertIn('M.HOST_OS == .MACOS && M.HOST_CPU == .X64', source)
            self.assertIn('M.IS_CROSS == ' + str(not native).lower(), source)

    def test_installed_module_callers(self):
        for host in ('x64', 'arm64', 'windows-x64', 'macos-x64', 'macos-arm64'):
            with self.subTest(host=host):
                rows = list(cases([host], ['checked', 'release'], host))
                system = TARGET[host][1]
                for mode in ('checked', 'release'):
                    runs = {n for _, m, k, n, _ in rows if k == 'run' and m == mode}
                    for module in (
                        'File',
                        'File_Utilities',
                        'Process',
                        'String',
                        'Darwin',
                    ):
                        for path in (MODULES / module / 'tests').glob('*.jai'):
                            windows = path.stem in ('windows', 'junction')
                            mac = module == 'Darwin' or path.stem == 'darwin'
                            if windows:
                                expected = system == 'WINDOWS'
                            elif mac:
                                expected = system == 'MACOS'
                            else:
                                expected = (
                                    path.stem not in ('posix_copy', 'visit_link_time')
                                    or system != 'WINDOWS'
                                )
                            name = f'{module}.{path.stem}'
                            self.assertEqual(name in runs, expected, name)
                    cross = {
                        (t, n) for t, m, k, n, _ in rows if k == 'host' and m == mode
                    }
                    target = 'windows-x64' if system == 'LINUX' else 'x64'
                    self.assertIn((target, 'Process.host_command'), cross)
                    self.assertIn((target, 'File_Utilities.host_walk'), cross)
                    self.assertIn((target, 'File_Utilities.visit_time'), cross)
                    self.assertIn((target, 'File.metadata'), cross)

    def test_platform_rows(self):
        for target, (_, system, cpu) in TARGET.items():
            with self.subTest(target=target):
                modes = ['checked', 'release']
                rows = list(cases([target], modes, 'x64'))
                # Record raw compiler outcomes even for non-applicable checks.
                for mode, probe in [
                    ('source', 'import'),
                    ('checked', 'demand'),
                    ('release', 'demand'),
                ]:
                    self.assertCountEqual(
                        [
                            name
                            for _, m, kind, name, _ in rows
                            if m == mode and kind == probe
                        ],
                        DEMAND_PROBES.keys() | ALIASES.keys(),
                    )
                self.assertEqual(
                    applicable('Windows_Registry', target, 'x64'), system == 'WINDOWS'
                )
                self.assertEqual(
                    applicable('Windows_Resources', target, 'x64'), system != 'WASM'
                )
                self.assertEqual(
                    applicable('POSIX', target, 'x64'), system in ('LINUX', 'MACOS')
                )
                self.assertEqual(applicable('macos', target, 'x64'), system == 'MACOS')
                self.assertEqual(applicable('Darwin', target, 'x64'), system == 'MACOS')
                self.assertEqual(
                    applicable('Objective_C', target, 'x64'), system == 'MACOS'
                )
                self.assertEqual(applicable('X11', target, 'x64'), system == 'LINUX')
                self.assertEqual(applicable('Machine_X64', target, 'x64'), cpu == 'X64')
                self.assertEqual(applicable('Vulkan', target, 'x64'), system != 'WASM')
                self.assertTrue(applicable('freetype', target, 'x64'))
