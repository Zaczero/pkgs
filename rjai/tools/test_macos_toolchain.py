"""Exercise the explicit install handoff without Conda or the network."""

import hashlib
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

INSTALL = Path(__file__).with_name('macos-toolchain') / 'install.sh'


class MacosToolchain(unittest.TestCase):
    @unittest.skipUnless(shutil.which('shasum'), 'requires shasum')
    def test_explicit_install_uses_local_archives(self):
        package = 'cmake-1.0-fixture_0.conda'
        sha = hashlib.sha256(b'archive').hexdigest()
        url = f'https://conda.anaconda.org/conda-forge/osx-arm64/{package}'
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            shutil.copyfile(INSTALL, work / INSTALL.name)
            (work / 'osx-arm64.lock').write_text(
                f'# platform: osx-arm64\n@EXPLICIT\n{url}#sha256:{sha}\n'
            )
            tools = {
                'curl': f'printf archive > packages/{package}\n',
                'micromamba': 'printf "%s\\n" "$@" > invocation\n',
            }
            for name, body in tools.items():
                path = work / name
                path.write_text(f'#!/usr/bin/env bash\nset -eu\n{body}')
                path.chmod(0o755)
            subprocess.run(
                ['bash', './install.sh', 'osx-arm64'],
                cwd=work,
                env=os.environ | {'PATH': f'{work}:{os.environ["PATH"]}'},
                check=True,
                capture_output=True,
            )
            self.assertEqual(
                (work / 'download.conf').read_text(),
                f'url = "{url}"\noutput = "packages/{package}"\n',
            )
            self.assertEqual(
                (work / 'local.lock').read_text(),
                f'@EXPLICIT\n./packages/{package}#sha256:{sha}\n',
            )
            args = (work / 'invocation').read_text().splitlines()
            self.assertIn('--offline', args)
            self.assertEqual(args[args.index('--file') + 1], 'local.lock')
