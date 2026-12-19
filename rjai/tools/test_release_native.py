"""Jammy input evidence without depending on an installed cross toolchain."""

import json
import os
import runpy
import shlex
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import release_native as native


class NativeInputs(unittest.TestCase):
    def test_ambiguous_owner(self):
        with (
            patch.object(native, 'query', return_value='one, two: /lib/foo'),
            self.assertRaisesRegex(ValueError, 'ambiguous'),
        ):
            native.owners({'/lib/foo'})

    def test_arm_host_has_no_cross_toolchain_or_second_sysroot(self):
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            archive = work / 'system.a'
            archive.write_bytes(b'archive')

            def query(tool, *args):
                if tool == 'g++':
                    return str(archive)
                self.assertEqual((tool, *args), ('dpkg-query', '-S', str(archive)))
                return f'pkg:arm64: {archive}'

            with (
                patch.object(native, 'query', query),
                patch.object(native, 'metadata', return_value={}),
            ):
                native.prepare(work, 'aarch64')
            self.assertFalse((work / 'sdk-arm64').exists())
            self.assertEqual(
                {p.name for p in (work / 'static-libs').iterdir()},
                {'libz.a', 'libzstd.a', 'libstdc++.a'},
            )

    def test_export_keeps_private_input_reports_off_the_runner_artifact(self):
        helper = runpy.run_path(str(Path(__file__).parent / 'linux-ci/export.py'))
        env = {
            'ARCH': 'arm64',
            'GITHUB_WORKSPACE': '/checkout',
            'SOURCE_SHA': 'f' * 40,
            'GITHUB_SHA': 'f' * 40,
            'GITHUB_RUN_ID': '1',
            'GITHUB_RUN_ATTEMPT': '1',
        }
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.dict(os.environ, env),
            patch('platform.machine', return_value='aarch64'),
        ):
            work = Path(tmp)
            destination = work / 'candidate'
            archive = work / helper['ARCHIVES']['linux-arm64']
            archive.write_bytes(b'archive')
            compiler = work / 'qualification/unpack' / helper['RELEASE'] / 'bin/jai'
            compiler.parent.mkdir(parents=True)
            compiler.write_bytes(b'/checkout/src')
            triple = 'aarch64-unknown-linux-gnu'
            rustc = {
                'host': triple,
                'commit_hash': 'e' * 40,
                'version': 'test',
                'path': 'private',
            }
            products = {'compiler': {'target': triple, 'rustc': rustc}}
            (work / 'cargo-inputs.json').write_text(json.dumps({'products': products}))
            for name in ('compiler.map', 'native-inputs.json'):
                (work / name).write_bytes(b'private')
            (work / 'llvm-inputs.sha256').write_text('b' * 64 + '  LLVM.tar.zst\n')
            (work / 'SHA256SUMS').write_text(
                f'{native.digest(archive)}  {archive.name}\n'
            )
            with self.assertRaisesRegex(ValueError, 'embedded local path'):
                helper['export'](work, destination)
            compiler.write_bytes(b'compiler')
            helper['export'](work, destination)
            self.assertEqual(
                {p.name for p in destination.iterdir()},
                {archive.name, 'SHA256SUMS', 'metadata.json'},
            )
            metadata = (destination / 'metadata.json').read_text()
            self.assertNotIn('private', metadata)
            self.assertEqual(
                json.loads(metadata)['sha256'],
                native.digest(destination / archive.name),
            )

    def test_export_attributes_shared_runner_home_only_to_verified_stock_llvm(self):
        helper = runpy.run_path(str(Path(__file__).parent / 'linux-ci/export.py'))
        check = helper['check_local_paths']
        official_bytes = b'/home/runner/work/llvm-project/llvm-project/lld/Driver.cpp\0'
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            llvm = work / 'llvm'
            source = llvm / 'bin/lld'
            source.parent.mkdir(parents=True)
            source.write_bytes(official_bytes)
            pinned = native.digest(source)
            strip = llvm / 'bin/llvm-objcopy'
            cat = shlex.quote(shutil.which('cat'))
            strip.write_text(f'#!/bin/sh\nexec {cat} "$2" > "$3"\n')
            strip.chmod(0o755)
            prefix = work / 'unpacked'
            lld = prefix / 'bin/lld-linux'
            lld.parent.mkdir(parents=True)
            lld.write_bytes(official_bytes)

            with patch.dict(
                check.__globals__,
                llvm_digests=lambda _: ({'lld-linux': pinned}, ''),
            ):
                home = '/home/runner'
                workspace = '/home/runner/work/rjai/rjai'
                check(prefix, llvm, home, workspace)
                with self.assertRaisesRegex(
                    ValueError, 'embedded local path.*lld-linux'
                ):
                    check(
                        prefix,
                        llvm,
                        home,
                        '/home/runner/work/llvm-project/llvm-project',
                    )
                lld.write_bytes(official_bytes + b'tampered')
                with self.assertRaisesRegex(
                    ValueError, 'embedded local path.*lld-linux'
                ):
                    check(prefix, llvm, home, workspace)
                source.write_bytes(lld.read_bytes())
                with self.assertRaisesRegex(
                    ValueError, 'embedded local path.*lld-linux'
                ):
                    check(prefix, llvm, home, workspace)
                source.write_bytes(official_bytes)
                lld.write_bytes(official_bytes)
                (prefix / 'bin/jai').write_bytes(b'/home/runner/private/source\0')
                with self.assertRaisesRegex(ValueError, 'embedded local path.*bin/jai'):
                    check(prefix, llvm, home, workspace)

    def test_record_selected_and_relocated_bytes(self):
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            cross = work / 'cross'
            cross.mkdir()
            script = cross / 'libc.so'
            script.write_text(f'GROUP ( {cross}/libc.so.6 )')
            library = cross / 'libc.so.6'
            library.write_bytes(b'libc')
            (cross / 'alias').symlink_to(library)
            (cross / 'libasan.so.6.0.0').write_bytes(b'not a link input')
            (cross / 'libasan.so.6').symlink_to('libasan.so.6.0.0')
            (cross / 'libgcc_s.so.1').write_bytes(b'unwinder')
            (cross / 'libother.so').write_bytes(b'unrelated package')
            notice = work / 'pkg/copyright'
            notice.parent.mkdir()
            notice.write_text('notice')

            def query(tool, arg, *args):
                if tool == 'dpkg-query':
                    if arg == '-L':
                        self.assertEqual(
                            args, ('libc6-arm64-cross', 'libc6-dev-arm64-cross')
                        )
                        return (
                            f'{cross}\n{script}\n{library}\n{cross}/alias\n/doc/README'
                        )
                    if arg == '-S':
                        return '\n'.join('pkg:amd64: ' + path for path in args)
                    return 'installed\tpkg\tamd64\t2\tsrc\t1\tglibc (= 2.35)'
                if arg == '-dumpfullversion':
                    return '11'
                return str(library)

            with patch.multiple(native, CROSS=cross, DOC=work, query=query):
                native.prepare(work, 'x86_64')
            root = work / 'sdk-arm64' / native.TRIPLE / 'sysroot'
            shutil.copytree(work / 'sdk-arm64/sysroot', root)
            self.assertEqual(
                {p.name for p in (root / 'lib').iterdir()},
                {'libc.so', 'libc.so.6', 'alias', 'libgcc_s.so.1'},
            )
            installed = root / 'lib/libc.so'
            self.assertEqual(installed.read_text(), 'GROUP ( /lib/libc.so.6 )')
            alias = root / 'lib/alias'
            alias.write_bytes(b'drift')
            with self.assertRaisesRegex(ValueError, 'changed: lib/alias'):
                native.verify(work)
            alias.write_bytes(library.read_bytes())
            retained = work / 'native-notices/pkg:amd64'
            retained.write_text('drift')
            with self.assertRaisesRegex(ValueError, 'notice changed'):
                native.verify(work)
            retained.write_text('notice')
            native.verify(work)
            report = json.loads((work / 'native-inputs.json').read_text())
            inputs = report['inputs']
            self.assertEqual(inputs['lib/alias']['source'], str(library.resolve()))
            self.assertEqual(
                inputs['lib/libc.so']['source_sha256'], native.digest(script)
            )
            self.assertEqual(inputs['lib/libc.so']['sha256'], native.digest(installed))
            package = inputs['static-libs/libz.a']['package']
            self.assertEqual(report['packages'][package]['source:Version'], '1')
            self.assertEqual(
                report['packages'][package]['Built-Using'], 'glibc (= 2.35)'
            )
            self.assertEqual((work / 'native-notices' / package).read_text(), 'notice')
