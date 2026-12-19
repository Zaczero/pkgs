"""Notice admission uses the actual lock/SBOM closure and Jammy static inputs."""

import json
import tomllib
import unittest
from pathlib import Path
from unittest.mock import patch

import release_notices as notices


class ReleaseNotices(unittest.TestCase):
    def test_dependency_changes_require_a_new_notice_review(self):
        reviewed = json.loads((notices.LICENSES / 'crates.json').read_text())
        packages = tomllib.loads((notices.ROOT / 'Cargo.lock').read_text())['package']
        registry = {f'{p["name"]}@{p["version"]}': p for p in packages if 'source' in p}
        units = [
            {
                'id': registry[key]['source'] + '#' + key,
                'checksum': registry[key]['checksum'],
            }
            for key in reviewed
        ]
        products = {role: {'normal_units': []} for role in notices.PRODUCTS}
        products['compiler']['normal_units'] = units
        cargo = {'products': products}
        native = {
            'inputs': {
                f'static-libs/{lib}': {}
                for lib in ('libstdc++.a', 'libzstd.a', 'libz.a')
            }
        }
        crates, archives = notices.coverage(reviewed, cargo, native, notices.PRODUCTS)
        self.assertEqual(crates.keys(), reviewed.keys())
        self.assertEqual(archives.keys(), notices.STATIC.keys())
        arch, expected, arm = notices.jammy_policy('aarch64-unknown-linux-gnu')
        self.assertEqual(arch, 'arm64')
        self.assertEqual(expected.keys(), {'compiler', 'host-runtime'})
        self.assertEqual(reviewed.keys() - arm.keys(), {'cpufeatures@0.3.1'})
        with self.assertRaisesRegex(ValueError, 'unexpected release product'):
            notices.coverage(arm, cargo, native, expected)
        products['arm-runtime']['normal_units'] = [
            {
                'id': 'registry+https://github.com/rust-lang/crates.io-index#extra@1.2.3',
                'checksum': '0' * 64,
            }
        ]
        with self.assertRaisesRegex(ValueError, 'crate notice mismatch.*extra'):
            notices.coverage(reviewed, cargo, native, notices.PRODUCTS)
        products['arm-runtime']['normal_units'] = []
        native['inputs']['static-libs/libextra.a'] = {}
        with self.assertRaisesRegex(ValueError, 'native notice mismatch.*libextra'):
            notices.coverage(reviewed, cargo, native, notices.PRODUCTS)

    def test_final_link_requires_private_inputs_and_rejects_unreviewed_members(self):
        work = Path('/release build')
        lines = [
            f' {work}/static-libs/{lib}(member.o):(.text)' for lib in notices.STATIC
        ]
        lines.append(f' {work}/llvm/lib/libLLVMCore.a(IR.o):(.text)')
        with self.assertRaisesRegex(ValueError, 'lacks startup'):
            notices.verify_link_map(lines, work, 'amd64')
        lines += [
            f' /usr/lib/{name}:(.text)'
            for name in ('Scrt1.o', 'crti.o', 'crtn.o', 'crtbeginS.o', 'crtendS.o')
        ]
        with patch.object(
            notices, 'sha256', lambda p: notices.GLIBC_STARTUP['arm64'][p.name]
        ):
            notices.verify_link_map(lines, work, 'arm64')
            with self.assertRaisesRegex(ValueError, 'unreviewed startup'):
                notices.verify_link_map(lines, work, 'amd64')
        with self.assertRaisesRegex(ValueError, 'unreviewed.*libc_nonshared'):
            notices.verify_link_map(
                [*lines, '/usr/lib/libc_nonshared.a(code.o)'], work, 'amd64'
            )
        with self.assertRaisesRegex(ValueError, 'unreviewed.*libextra'):
            notices.verify_link_map(
                [*lines, '/usr/lib/libextra.a(code.o)'], work, 'amd64'
            )
        with self.assertRaisesRegex(ValueError, 'libstdc'):
            notices.verify_link_map(
                [
                    line.replace(f'{work}/static-libs/libstdc', '/usr/lib/libstdc')
                    for line in lines
                ],
                work,
                'amd64',
            )

    def test_arm_link_admits_only_reviewed_nonshared_archive_and_members(self):
        work = Path('/release build')
        archive = notices.ARM64_GLIBC_NONSHARED
        lines = [
            f' {work}/static-libs/{lib}(member.o):(.text)' for lib in notices.STATIC
        ]
        lib = '/usr/lib/gcc/aarch64-linux-gnu/11/../../../aarch64-linux-gnu'
        lines += [f'LOAD {lib}/{name}\n' for name in ('Scrt1.o', 'crti.o', 'crtn.o')]
        selected = [
            f' {archive}(atexit.oS) main.o (atexit)',
            f' .text 0x00000000 0x04 {archive}(pthread_atfork.oS)',
        ]

        def exact_input_digest(path):
            if path == archive:
                return notices.ARM64_GLIBC_NONSHARED_SHA256
            return notices.GLIBC_STARTUP['arm64'][path.name]

        with patch.object(notices, 'sha256', side_effect=exact_input_digest) as digest:
            notices.verify_link_map([*lines, *selected], work, 'arm64')
            self.assertEqual(
                sum(call.args == (archive,) for call in digest.call_args_list), 1
            )
            with self.assertRaisesRegex(ValueError, 'lacks startup.*crtn'):
                notices.verify_link_map(
                    [*lines[:-1], f' .text 0x00000000 0x0 {lib}/crtn.o'], work, 'arm64'
                )
            with self.assertRaisesRegex(ValueError, 'unreviewed startup.*crt1'):
                notices.verify_link_map([*lines, f'LOAD {lib}/crt1.o'], work, 'arm64')
            with self.assertRaisesRegex(ValueError, 'unreviewed startup'):
                notices.verify_link_map(lines, work, 'amd64')
            for entry, error in (
                (f'{archive}(unreviewed.oS)', 'unreviewed static link member'),
                (f'{archive}(atexit.oS', 'unreviewed static link member'),
                (
                    f'/elsewhere/{archive.name}(atexit.oS)',
                    'unreviewed static link input',
                ),
            ):
                with (
                    self.subTest(entry=entry),
                    self.assertRaisesRegex(ValueError, error),
                ):
                    notices.verify_link_map([*lines, entry], work, 'arm64')
            with self.assertRaisesRegex(ValueError, 'unreviewed static link input'):
                notices.verify_link_map([*lines, *selected], work, 'amd64')
            digest.side_effect = lambda path: (
                '0' * 64 if path == archive else exact_input_digest(path)
            )
            with self.assertRaisesRegex(
                ValueError, 'unreviewed static link input digest'
            ):
                notices.verify_link_map([*lines, *selected], work, 'arm64')
