"""Exercise the local Cargo evidence against paired and mixed build outputs."""

import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from release_cargo import record_inputs, require_release


class ReleaseInputs(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        work = Path(temp.name)
        self.output = work / 'evidence.json'
        self.lock = work / 'Cargo.lock'
        registry = 'registry+https://github.com/rust-lang/crates.io-index'
        self.lock.write_text(f'''[[package]]
name = "jai_driver"
version = "0.0.0"
[[package]]
name = "example"
version = "1.0.0"
source = "{registry}"
checksum = "{'a' * 64}"
''')
        self.binary = work / 'jai'
        self.binary.write_bytes(b'compiler')
        self.sidecar = work / 'jai.cargo-sbom.json'
        driver = 'path+file:///private/jai_driver#0.0.0'
        crates = [
            {'id': driver, 'kind': ['lib'], 'features': [], 'dependencies': []},
            {
                'id': driver,
                'kind': ['bin'],
                'features': ['static-llvm'],
                'dependencies': [
                    {'kind': 'normal', 'index': 2},
                    {'kind': 'build', 'index': 3},
                ],
            },
            {
                'id': registry + '#example@1.0.0',
                'kind': ['lib'],
                'features': ['fast'],
                'dependencies': [],
            },
            {
                'id': driver,
                'kind': ['custom-build'],
                'features': [],
                'dependencies': [],
            },
        ]
        triple = 'x86_64-unknown-linux-gnu'
        self.sbom = {
            'version': 1,
            'target': triple,
            'root': 1,
            'crates': crates,
            'rustc': {
                'host': triple,
                'version': '1.102.0-nightly',
                'commit_hash': 'b' * 40,
                'wrapper': '/private/rustc',
            },
        }
        self.records = [
            {
                'reason': 'compiler-artifact',
                'target': {'kind': u['kind']},
                'features': u['features'],
                'package_id': u['id'],
                'filenames': [],
            }
            for u in crates
        ]
        self.records[1].update(
            executable=str(self.binary), filenames=[str(self.sidecar), str(self.binary)]
        )
        self.products = {'compiler': (self.records, self.binary, triple, 'bin')}

    def record(self):
        self.sidecar.write_text(json.dumps(self.sbom))
        return record_inputs(self.output, self.lock, self.products)

    def test_build_abi_does_not_replace_release_abi(self):
        def unit(name, opt='3', debug=False):
            return {
                'reason': 'compiler-artifact',
                'target': {'name': name},
                'profile': {
                    'opt_level': opt,
                    'debug_assertions': debug,
                    'test': False,
                    'debuginfo': 0,
                },
            }

        host_abi = unit('jai_runtime_abi', '0')
        runtime = [unit('jai_runtime_staticlib'), unit('jai_runtime'), host_abi]
        with self.assertRaisesRegex(ValueError, 'missing.*jai_runtime_abi'):
            require_release(runtime, 'linux')
        runtime.append(unit('jai_runtime_abi'))
        require_release(runtime, 'linux')
        require_release([*runtime, unit('jai')], 'windows', ('jai',))
        for extra in [unit('jai_runtime', '0'), unit('jai_runtime_abi', '0', True)]:
            with self.assertRaisesRegex(ValueError, 'release build'):
                require_release([*runtime, extra], 'linux')

    def test_cross_build_host_abi_classified_by_deps_directory(self):
        triple = 'aarch64-unknown-linux-gnu'
        for target_dir, host_dir in (
            (
                f'/work/target/{triple}/release/build/{{name}}/deadbeef/out',
                '/work/target/release/build/{name}/cafebabe/out',
            ),
            (f'/work/target/{triple}/release/deps', '/work/target/release/deps'),
        ):
            with self.subTest(target_dir=target_dir):

                def unit(
                    name,
                    opt='3',
                    debug=False,
                    debuginfo='line-tables-only',
                    root=target_dir,
                ):
                    path = root.format(name=name)
                    return {
                        'reason': 'compiler-artifact',
                        'target': {'name': name},
                        'filenames': [f'{path}/lib{name}-deadbeef.rlib'],
                        'profile': {
                            'opt_level': opt,
                            'debug_assertions': debug,
                            'test': False,
                            'debuginfo': debuginfo,
                        },
                    }

                host_abi = unit('jai_runtime_abi', opt='0', root=host_dir)
                target_abi = unit('jai_runtime_abi', opt='3', root=target_dir)
                base = [
                    unit('jai_runtime_staticlib', debuginfo=0),
                    unit('jai_runtime', debuginfo=0),
                ]
                with self.assertRaisesRegex(ValueError, 'missing.*jai_runtime_abi'):
                    require_release([*base, host_abi], triple)
                with self.assertRaisesRegex(ValueError, 'missing.*jai_runtime_abi'):
                    require_release(
                        [*base, unit('jai_runtime_abi', opt='3', root=host_dir)], triple
                    )
                require_release([*base, host_abi, target_abi], triple)
                with self.assertRaisesRegex(ValueError, 'optimized release build'):
                    require_release(
                        [
                            *base,
                            unit('jai_runtime_abi', opt='3', root=host_dir),
                            unit(
                                'jai_runtime_abi', opt='0', debuginfo=0, root=target_dir
                            ),
                        ],
                        triple,
                    )
                with self.assertRaisesRegex(ValueError, 'release build'):
                    require_release(
                        [
                            *base,
                            unit('jai_runtime_abi', opt='0', debug=True, root=host_dir),
                            target_abi,
                        ],
                        triple,
                    )

    def test_selects_normal_units_of_binary_not_same_package_library(self):
        hashes = self.record()
        self.assertNotIn('/private', self.output.read_text())
        product = json.loads(self.output.read_text())['products']['compiler']
        self.assertEqual(hashes[self.binary], hashlib.sha256(b'compiler').hexdigest())
        self.assertEqual(product['sha256'], hashes[self.binary])
        self.assertEqual(
            product['precursor_sha256'],
            hashlib.sha256(self.sidecar.read_bytes()).hexdigest(),
        )
        root, dep = product['normal_units']
        self.assertEqual(root['id'], 'workspace:jai_driver@0.0.0')
        self.assertEqual(dep['checksum'], 'a' * 64)
        self.assertEqual(dep['features'], ['fast'])

    def test_sidecar_must_be_reported_on_selected_artifact(self):
        self.records[0]['filenames'].append(self.records[1]['filenames'].pop(0))
        with self.assertRaisesRegex(ValueError, 'paired'):
            self.record()

    def test_wrong_root_or_target(self):
        for update in (
            {'root': 0},
            {'root': -1},
            {'version': 2},
            {'target': 'aarch64-unknown-linux-gnu'},
        ):
            with (
                self.subTest(update=update),
                self.assertRaisesRegex(ValueError, 'root'),
            ):
                self.sbom.update(update)
                self.record()
            self.sbom.update(root=1, version=1)

    def test_bad_edge_and_unmatched_dependency(self):
        edge = self.sbom['crates'][1]['dependencies'][0]
        for update in ({'index': -1}, {'index': 9}, {'kind': 'unknown'}):
            with (
                self.subTest(update=update),
                self.assertRaisesRegex(ValueError, 'dependency'),
            ):
                edge.update(index=2, kind='normal')
                edge.update(update)
                self.record()
        edge.update(index=2, kind='normal')
        self.sbom['crates'][2]['features'] = []
        with self.assertRaisesRegex(ValueError, 'capture'):
            self.record()
        self.assertFalse(self.output.exists())

    def test_desktop_debug_companions_are_not_products(self):
        for triple, companion in [
            ('x86_64-pc-windows-msvc', 'jai.pdb'),
            ('x86_64-apple-darwin', 'jai.dSYM'),
        ]:
            with self.subTest(triple=triple):
                self.products = {'compiler': (self.records, self.binary, triple, 'bin')}
                self.sbom.update(target=triple)
                files = self.records[1]['filenames']
                files.append(str(self.binary.with_name(companion)))
                self.assertEqual(list(self.record()), [self.binary])
                self.output.unlink()
                files[-1] += '.unknown'
                with self.assertRaisesRegex(ValueError, 'paired'):
                    self.record()
                files.pop()
