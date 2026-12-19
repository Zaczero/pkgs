"""Exercise the Linux qualification tools through the development compiler."""

import json
import os
import runpy
import subprocess
import tempfile
import unittest
from contextlib import chdir
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from cargo_artifacts import binary, capture
from corpus_manifest import (
    Operation,
    QualificationError,
    corpus_root,
    development_inputs,
    operation_environment,
)
from qualify_diagnostics import qualify

ROOT = Path(__file__).resolve().parents[1]
JAI = Path(os.environ.get('JAI_BIN', ROOT / 'target/debug/jai')).absolute()


class CargoArtifactSelection(unittest.TestCase):
    def test_runtime_accepts_only_its_own_optional_sbom(self):
        sdk = runpy.run_path(str(ROOT / 'tools/setup-aarch64.py'))
        triple = 'aarch64-unknown-linux-gnu'
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            archive = str(out / 'libjai_runtime_staticlib.a')
            sidecar = archive + '.cargo-sbom.json'
            for path in (archive, sidecar, out / 'foreign.a', out / 'i128.a'):
                Path(path).write_bytes(b'data')
            build = {
                'reason': 'build-script-executed',
                'package_id': 'path+file:///crates/jai_runtime#0.0.0',
                'out_dir': tmp,
                'env': [
                    ['JAI_RUNTIME_TARGET_TRIPLE', triple],
                    ['JAI_RUNTIME_ARCHIVE_IDENTITY', 'a' * 64],
                    ['JAI_RUNTIME_SOURCE_IDENTITY', 'b' * 64],
                    ['JAI_RUNTIME_FOREIGN_SUPPORT_ARCHIVE', str(out / 'foreign.a')],
                    ['JAI_RUNTIME_I128_BUILTINS_ARCHIVE', str(out / 'i128.a')],
                ],
            }

            def select(*records):
                other = {
                    **build,
                    'env': [
                        ['JAI_RUNTIME_TARGET_TRIPLE', 'host'],
                        ['JAI_RUNTIME_SOURCE_IDENTITY', 'c' * 64],
                    ],
                }
                messages = [other, build]
                messages.extend(
                    {
                        'reason': 'compiler-artifact',
                        'manifest_path': '/crates/jai_runtime_staticlib/Cargo.toml',
                        'target': {
                            'name': 'jai_runtime_staticlib',
                            'crate_types': ['staticlib'],
                        },
                        'filenames': paths,
                    }
                    for paths in records
                )
                return sdk['runtime_artifacts'](messages, triple)

            plain = select([archive])
            self.assertEqual(plain[1:], ('a' * 64, 'b' * 64))
            self.assertEqual(plain[0]['runtime'], Path(archive))
            self.assertEqual(select([archive, sidecar]), plain)
            self.assertEqual(select([sidecar, archive]), plain)
            for records in (
                ([sidecar],),
                ([archive, '/other/' + Path(sidecar).name],),
                ([archive, archive],),
                ([archive, sidecar, sidecar],),
                ([archive, sidecar, 'extra'],),
                ([archive], [sidecar]),
                ([archive], []),
                ([archive], [archive]),
            ):
                with (
                    self.subTest(records=records),
                    self.assertRaises(sdk['SetupError']),
                ):
                    select(*records)

            unit = '6b82297b82db627f'
            folder = out / unit / 'artifact/staticlib'
            folder.mkdir(parents=True)
            artifact = folder / f'libjai_runtime_staticlib-{unit}.a'
            artifact.write_bytes(b'data')
            paired = [str(artifact), str(artifact) + '.cargo-sbom.json']
            self.assertEqual(select(paired)[0]['runtime'], artifact)
            other = artifact.with_name('libjai_runtime_staticlib-0123456789abcdef.a')
            other.write_bytes(b'data')
            with self.assertRaisesRegex(sdk['SetupError'], 'Expected one'):
                select([str(other)])

            # A different build-script record cannot supply the missing identity.
            build['env'].remove(['JAI_RUNTIME_SOURCE_IDENTITY', 'b' * 64])
            with self.assertRaisesRegex(
                sdk['SetupError'], 'JAI_RUNTIME_SOURCE_IDENTITY'
            ):
                select([archive])
            build['env'].append(['JAI_RUNTIME_SOURCE_IDENTITY', 'B' * 64])
            with self.assertRaisesRegex(
                sdk['SetupError'], 'JAI_RUNTIME_SOURCE_IDENTITY'
            ):
                select([archive])

    def test_selects_reported_binary_instead_of_default_target_path(self):
        path = '/elsewhere/cargo outputs/custom-profile/jai'
        record = {
            'reason': 'compiler-artifact',
            'target': {'name': 'jai', 'kind': ['bin']},
            'executable': path,
        }
        done = {'reason': 'build-finished', 'success': True}
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / 'build.jsonl'
            log.write_text(
                'Cargo progress\n' + '\n'.join(map(json.dumps, (record, done)))
            )
            self.assertEqual(binary(capture(log), 'jai'), Path(path))
            with self.assertRaisesRegex(ValueError, '0 stage-dist executable paths'):
                binary(capture(log), 'stage-dist')
            log.write_text(
                '\n'.join(
                    map(json.dumps, (record, dict(record, executable='/old/jai'), done))
                )
            )
            with self.assertRaisesRegex(ValueError, '2 jai executable paths'):
                binary(capture(log), 'jai')
            log.write_text(json.dumps(record))
            with self.assertRaisesRegex(
                ValueError, 'not one completed successful build'
            ):
                capture(log)


class CorpusEnvironment(unittest.TestCase):
    def test_explicit_paths_use_launcher_directory(self):
        launch = Path(__file__).resolve().parent
        with (
            chdir(launch),
            patch.dict(
                os.environ,
                {
                    'JAI_LLD': './tools/ld.lld',
                    'JAI_MODULES_DIR': 'modules',
                    'JAI_LIBLLVM': '../libLLVM.so',
                    'HOST_ONLY': 'hidden',
                },
                clear=True,
            ),
        ):
            self.assertEqual(
                operation_environment(),
                {
                    'JAI_LLD': str(launch / 'tools/ld.lld'),
                    'JAI_MODULES_DIR': str(launch / 'modules'),
                    'JAI_LIBLLVM': str(launch.parent / 'libLLVM.so'),
                },
            )

    def test_only_the_row_and_its_directories_can_be_working_directories(self):
        options = SimpleNamespace(jai=JAI, read_only=[], timeout=5, x11_lib_dir=None)
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp).resolve() / 'row'
            nested = work / 'nested'
            nested.mkdir(parents=True)
            (work / 'outside').symlink_to(work.parent, target_is_directory=True)
            op = Operation(options, work)
            self.assertEqual(op.run('pwd', cwd=nested).strip(), bytes(nested))
            with op.popen('pwd', stdout=subprocess.PIPE) as child:
                try:
                    output, _ = child.communicate(timeout=5)
                finally:
                    # Popen.__exit__ waits; enforce the pipe deadline before it does.
                    if child.poll() is None:
                        child.kill()
                self.assertEqual(child.returncode, 0)
                self.assertEqual(output.strip(), bytes(work))
            for run in (op.run, op.popen):
                with self.assertRaisesRegex(QualificationError, 'inside the row'):
                    run('pwd', cwd=work / 'outside')

    def test_lookup_names_and_empty_overrides_are_not_paths(self):
        values = {
            'JAI_LLD': 'ld.lld',
            'JAI_LIBLLVM': 'libLLVM.so',
            'JAI_MODULES_DIR': '',
        }
        with patch.dict(os.environ, values, clear=True):
            self.assertEqual(operation_environment(), values)


class LinuxQualification(unittest.TestCase):
    def test_diagnostics_error_and_repair(self):
        qualify(JAI)

    def test_corpus_builds_and_executes_from_uninstalled_checkout(self):
        with tempfile.TemporaryDirectory() as tmp:
            project = Path(tmp) / 'source'
            project.mkdir()
            source = project / 'main.jai'
            source.write_text(
                '#import "Basic";\nmain :: () { print("product %\\n", 7 * 9); }\n'
            )
            work = Path(tmp) / 'work'
            work.mkdir()
            options = SimpleNamespace(
                jai=JAI, read_only=development_inputs(JAI), timeout=60, x11_lib_dir=None
            )
            with patch.dict(os.environ, JAI_CORPUS_ROOT=str(project)):
                op = Operation(options, work, corpus_root())
                product = op.build(source)
                self.assertGreater(op.artifacts['product'], 0)
                self.assertEqual(op.execute(product), b'product 63\n')

    def test_external_projects_require_an_explicit_root(self):
        with (
            patch.dict(os.environ, clear=True),
            self.assertRaisesRegex(SystemExit, 'JAI_CORPUS_ROOT'),
        ):
            corpus_root()

    def test_installed_compiler_does_not_get_checkout_access(self):
        self.assertEqual(development_inputs(ROOT / 'bin/jai'), [])


if __name__ == '__main__':
    unittest.main()
