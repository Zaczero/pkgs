"""Exercise the complete installer with native paths and simulated tool output."""

import io
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import cross_runtime
import install_cross_runtime as tool


class InstallRuntime(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name) / 'source é'
        (self.root / 'tools').mkdir(parents=True)
        (self.root / 'tools/aarch64-runtime-inputs.txt').write_text(
            'crates/jai_runtime/src\n'
        )
        self.source = self.root / 'crates/jai_runtime/src/windows_argv.c'
        self.source.parent.mkdir(parents=True)
        self.source.write_bytes(b'argv source')
        self.patch(tool, 'ROOT', self.root)
        self.patch(tool.shutil, 'which', lambda _name: None)
        self.patch(subprocess, 'run', self.command)
        self.changed = False
        self.legacy_record = False

    def patch(self, obj, key, value):
        change = patch.object(obj, key, value)
        change.start()
        self.addCleanup(change.stop)

    def command(self, args, *, cwd, stdout, check, **kwargs):
        self.assertTrue(check)
        self.assertEqual(args[0], 'cargo')
        self.assertEqual(cwd, self.root)
        self.assertEqual(args[1:5], ['build', '--locked', '--release', '--target'])
        triple = args[5]
        self.assertEqual(
            args[6:],
            ['-p', 'jai_runtime_staticlib', '--message-format=json-render-diagnostics'],
        )
        out = self.root / 'custom target' / triple
        out.mkdir(parents=True)
        win = triple.endswith('-msvc')
        archive = out / (
            'jai_runtime_staticlib.lib' if win else 'libjai_runtime_staticlib.a'
        )
        filenames = [str(archive)]
        if win:
            filenames.append(str(archive.with_suffix('.pdb')))
        archive.write_bytes(b'rust')
        env = [
            ['JAI_RUNTIME_TARGET_TRIPLE', triple],
            ['JAI_RUNTIME_ARCHIVE_IDENTITY', 'a' * 64],
            ['JAI_RUNTIME_SOURCE_IDENTITY', 'b' * 64],
        ]
        if self.legacy_record:
            env.remove(['JAI_RUNTIME_SOURCE_IDENTITY', 'b' * 64])
        for name in ('foreign_support', 'i128_builtins'):
            path = out / name
            path.write_bytes(name.encode())
            env.append([f'JAI_RUNTIME_{name.upper()}_ARCHIVE', str(path)])
        records = [
            {
                'reason': 'compiler-artifact',
                'target': {
                    'name': 'jai_runtime_staticlib',
                    'crate_types': ['staticlib'],
                },
                'manifest_path': str(
                    self.root / 'crates/jai_runtime_staticlib/Cargo.toml'
                ),
                'filenames': filenames,
            },
            {
                'reason': 'build-script-executed',
                'package_id': 'path+file:///crates/jai_runtime#0.0.0',
                'env': env,
                'out_dir': str(out),
            },
            {'reason': 'build-finished', 'success': True},
        ]
        for record in records:
            stdout.write((json.dumps(record, ensure_ascii=False) + '\n').encode())
        if self.changed:
            self.source.write_bytes(b'argv edit!!')
        return subprocess.CompletedProcess(args, 0)

    def test_receipt_and_cargo_coexist(self):
        for triple in tool.TARGETS:
            win = triple.endswith('-msvc')
            prefix = self.root / 'install é' if win else None
            dest = (prefix / 'lib/jai' if prefix else self.root / 'target') / triple
            (dest / 'release').mkdir(parents=True)
            other = dest / 'release/other'
            other.write_bytes(b'keep')
            self.assertEqual(tool.install(triple, prefix), dest)
            expected = [
                f'target={triple}',
                'runtime_archive_identity=' + 'a' * 64,
                'runtime_source_identity=' + 'b' * 64,
            ]
            for key in ('runtime', 'foreign_support', 'i128_builtins'):
                name = f'jai_{key}.lib' if win else f'libjai_{key}.a'
                expected.append(f'{key}={name}')
                self.assertEqual(
                    (dest / name).read_bytes(),
                    b'rust' if key == 'runtime' else key.encode(),
                )
            self.assertEqual(
                (dest / 'runtime.receipt').read_text().splitlines(), expected
            )
            with self.assertRaises(FileExistsError):
                tool.install(triple, prefix)
            self.assertEqual(other.read_bytes(), b'keep')

    def test_linux_arm64_still_requires_source_hash(self):
        names = cross_runtime.RUNTIME_ARCHIVE_NAMES
        triple = cross_runtime.AARCH64_TARGET
        write = cross_runtime.write_runtime_receipt
        with self.assertRaises(cross_runtime.SetupError):
            write(self.root, triple, None, 'a' * 64, 'b' * 64, names)
        write(self.root, triple, '1' * 16, 'a' * 64, 'b' * 64, names)
        receipt = (self.root / 'runtime.receipt').read_text().splitlines()
        self.assertEqual(
            receipt,
            [
                f'target={triple}',
                'source_hash_xxh3=' + '1' * 16,
                'runtime_archive_identity=' + 'a' * 64,
                'runtime_source_identity=' + 'b' * 64,
                *(f'{key}={name}' for key, name in names.items()),
            ],
        )

        path = self.root / 'runtime.receipt'
        valid = cross_runtime.valid_runtime_receipt
        self.assertTrue(valid(path, '1' * 16))
        self.assertFalse(valid(path, '2' * 16))
        receipt.pop(3)
        path.write_text('\n'.join(receipt))
        self.assertFalse(valid(path, '1' * 16))
        self.assertTrue(valid(path, '1' * 16, for_replacement=True))
        receipt.append('runtime_source_identity=' + 'F' * 64)
        path.write_text('\n'.join(receipt))
        self.assertFalse(valid(path, '1' * 16, for_replacement=True))

    def test_redirected_success_path_is_utf8(self):
        prefix = self.root / '安装'
        triple = tool.TARGETS[0]
        pipe = io.BytesIO()
        with io.TextIOWrapper(pipe, encoding='cp1252') as stream:
            self.patch(sys, 'argv', ['install', triple, '--prefix', str(prefix)])
            with patch.object(sys, 'stdout', stream):
                tool.main()
                stream.flush()
            self.assertEqual(
                pipe.getvalue().decode('utf-8').rstrip(),
                str(prefix / 'lib/jai' / triple),
            )

    def test_legacy_build_record_does_not_publish(self):
        self.legacy_record = True
        triple = 'x86_64-unknown-linux-gnu'
        with self.assertRaisesRegex(
            cross_runtime.SetupError,
            'JAI_RUNTIME_SOURCE_IDENTITY.*custom target.*fresh Cargo target',
        ):
            tool.install(triple)
        self.assertFalse(list((self.root / 'target' / triple).iterdir()))

    def test_changed_sources_do_not_publish(self):
        self.changed = True
        with self.assertRaisesRegex(ValueError, 'sources changed'):
            tool.install(tool.TARGETS[0])
        self.assertFalse(list((self.root / 'target' / tool.TARGETS[0]).iterdir()))

    def test_publication_conflict_rolls_back_only_owned_files(self):
        stage = self.root / 'stage'
        stage.mkdir()
        for name in ('first', 'second', 'runtime.receipt'):
            (stage / name).write_bytes(b'new')
        (self.root / 'second').write_bytes(b'keep')
        with self.assertRaises(FileExistsError):
            tool.publish(stage, self.root, ['first', 'second'])
        self.assertFalse((self.root / 'first').exists())
        self.assertFalse((self.root / 'runtime.receipt').exists())
        self.assertEqual((self.root / 'second').read_bytes(), b'keep')
