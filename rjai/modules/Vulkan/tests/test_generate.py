"""Generation publication controls at the compiler executable boundary."""

import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class GenerationPublicationTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix='vulkan-publication-')
        self.addCleanup(self.temporary.cleanup)
        root = Path(self.temporary.name)
        self.module = root / 'Vulkan'
        shutil.copytree(Path(__file__).resolve().parents[1], self.module)
        self.bindings = self.module / 'generated.jai'
        self.mapping = self.module / 'source/s_type_defaults.jai'
        self.bindings.write_bytes(b'previous bindings\n')
        self.mapping.write_bytes(b'previous defaults\n')
        self.compiler = root / 'jai'

    def run_generator(self, compiler_body, *arguments):
        self.compiler.write_text(f'#!{sys.executable}\n{compiler_body}\n')
        self.compiler.chmod(0o700)
        return subprocess.run(
            [
                sys.executable,
                str(self.module / 'generate.py'),
                '--jai',
                str(self.compiler),
                *arguments,
            ],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )

    def assert_previous_outputs(self):
        self.assertEqual(self.bindings.read_bytes(), b'previous bindings\n')
        self.assertEqual(self.mapping.read_bytes(), b'previous defaults\n')

    def test_success_publishes_fresh_bindings_and_registry_defaults(self):
        output = self.run_generator(
            'from pathlib import Path\n'
            "Path('generated.jai').write_bytes(b'fresh bindings\\n')"
        )
        self.assertEqual(output.returncode, 0, output.stderr)
        self.assertEqual(self.bindings.read_bytes(), b'fresh bindings\n')
        defaults = self.mapping.read_text()
        self.assertIn(
            '{"VkApplicationInfo", "VK_STRUCTURE_TYPE_APPLICATION_INFO"}', defaults
        )
        self.assertEqual(defaults.count('    .{"'), 249)

    def test_success_without_output_cannot_republish_previous_bindings(self):
        output = self.run_generator('pass')
        self.assertNotEqual(output.returncode, 0, output.stderr)
        self.assertIn('generated.jai', output.stderr)
        self.assert_previous_outputs()

    def test_check_without_output_cannot_accept_previous_bindings(self):
        prepared = self.run_generator(
            'from pathlib import Path\n'
            "Path('generated.jai').write_bytes(b'previous bindings\\n')"
        )
        self.assertEqual(prepared.returncode, 0, prepared.stderr)
        previous_mapping = self.mapping.read_bytes()
        output = self.run_generator('pass', '--check')
        self.assertNotEqual(output.returncode, 0, output.stderr)
        self.assertIn('generated.jai', output.stderr)
        self.assertEqual(self.bindings.read_bytes(), b'previous bindings\n')
        self.assertEqual(self.mapping.read_bytes(), previous_mapping)

    def test_empty_output_is_rejected_without_replacing_previous_outputs(self):
        output = self.run_generator(
            "from pathlib import Path\nPath('generated.jai').write_bytes(b'')"
        )
        self.assertNotEqual(output.returncode, 0, output.stderr)
        self.assertIn('empty', output.stderr)
        self.assert_previous_outputs()

    def test_compiler_failure_preserves_previous_outputs(self):
        output = self.run_generator('raise SystemExit(23)')
        self.assertNotEqual(output.returncode, 0, output.stderr)
        self.assertIn('exit code 23', output.stderr)
        self.assert_previous_outputs()

    def test_changed_header_is_rejected_before_compiler_execution(self):
        header = self.module / 'source/vulkan_core.h'
        header.write_bytes(header.read_bytes() + b'\n/* changed */\n')
        output = self.run_generator("raise SystemExit('compiler must not execute')")
        self.assertNotEqual(output.returncode, 0, output.stderr)
        self.assertIn('source/vulkan_core.h: expected sha256', output.stderr)
        self.assertNotIn('compiler must not execute', output.stderr)
        self.assert_previous_outputs()


if __name__ == '__main__':
    unittest.main()
