#!/usr/bin/env python3
"""Run pinned Linux project operations, not individual-source check counts.

Point JAI_CORPUS_ROOT at an external examples directory. JAI_CORPUS_SUITE
must name trusted local Python code with main(root: Path) returning an exit
status. It runs outside the sandbox and may import Operation from this module.

Each row uses a fresh writable directory. Source and tools are read-only; a
failed row does not suppress later rows. stdout is JSONL, exit 1 means at least
one failed operation. Use trusted local corpus checkouts and toolchains only.
"""

import json
import os
import runpy
import shutil
import subprocess
from pathlib import Path

_COMPILER_OVERRIDES = ('JAI_LIBLLVM', 'JAI_LLD', 'JAI_MODULES_DIR')


class QualificationError(Exception):
    pass


def operation_environment():
    """Capture allowed launcher settings before entering any row directory.

    Explicit compiler paths are relative to the launcher, not to the row.
    Keep bare linker commands and LLVM library names as lookup names.
    """
    keys = (
        'PATH',
        'NIX_LD',
        'NIX_LD_LIBRARY_PATH',
        'JAI_NATIVE_PROVIDER_RECEIPTS',
        *_COMPILER_OVERRIDES,
    )
    env = {k: os.environ[k] for k in keys if k in os.environ}
    for name in _COMPILER_OVERRIDES:
        value = env.get(name)
        if value and (name == 'JAI_MODULES_DIR' or os.sep in value):
            # Resolve traversals through symlinked parents before mount
            # deduplication. Keep the executable's selected name (e.g. ld.lld).
            path = Path(value).absolute()
            if path.name == '..':
                path = path.resolve()
            else:
                path = path.parent.resolve() / path.name
            env[name] = str(path)
    return env


def development_inputs(jai):
    """Only a checkout's conventional Cargo binary gets checkout access."""
    profile = jai.parent
    checkout = profile.parent.parent
    if not (
        jai.name == 'jai'
        and profile.name in ('debug', 'release')
        and profile.parent.name == 'target'
        and (checkout / 'crates/jai_driver/Cargo.toml').is_file()
        and (checkout / 'modules/Preload/module.jai').is_file()
    ):
        return []
    mounts = [checkout]
    # Cargo can put intermediates outside target/. Ask its configuration, not
    # the example project. Only grant the development runtime archives there.
    if shutil.which('cargo'):
        result = subprocess.run(
            [
                'cargo',
                'metadata',
                '--format-version=1',
                '--no-deps',
                '--locked',
                '--offline',
            ],
            cwd=checkout,
            capture_output=True,
            check=True,
            timeout=60,
        )
        metadata = json.loads(result.stdout)
        build = Path(metadata.get('build_directory', metadata['target_directory']))
        if not build.is_relative_to(checkout):
            for name in (
                'libjai_runtime_staticlib*.a',
                'libjai_foreign_support.a',
                'libjai_i128_builtins.a',
            ):
                mounts.extend((build / profile.name).glob(f'**/{name}'))
    return mounts


class Operation:
    def __init__(self, options, work, project=None):
        self.options = options
        self.work = work.resolve()
        # Installed compilers carry their own libraries and modules. An uninstalled
        # compiler also needs its checkout and its Cargo runtime archives.
        paths = [
            '/bin',
            '/usr',
            '/lib',
            '/lib64',
            '/etc/ld.so.cache',
            '/etc/fonts',
            '/nix/store',
            '/run/current-system/sw',
            '/run/opengl-driver',
        ]
        self.mounts = [Path(p) for p in paths if Path(p).exists()]
        self.mounts.extend([options.jai.parent, *options.read_only])
        if project is not None:
            self.mounts.append(project)
        if options.jai.parent.name == 'bin':
            home = options.jai.parent.parent
            self.mounts.extend(
                p for p in (home / 'lib/jai', home / 'modules') if p.is_dir()
            )
        self.env = operation_environment()
        for name in _COMPILER_OVERRIDES:
            if (value := self.env.get(name)) and Path(value).is_absolute():
                self.mounts.append(Path(value))
        if options.x11_lib_dir:
            self.mounts.append(options.x11_lib_dir)
        self.env.update({
            'LC_ALL': 'C',
            'HOME': str(self.work),
            'TMPDIR': str(self.work),
        })
        self.artifacts = {}
        self.phase = 'prepare'

    def _command(self, *args, cwd):
        cwd = self.work if cwd is None else cwd.resolve(strict=True)
        if not cwd.is_relative_to(self.work) or not cwd.is_dir():
            raise QualificationError('working directory must be inside the row')
        cmd = [
            'bwrap',
            '--unshare-all',
            '--die-with-parent',
            '--new-session',
            '--cap-drop',
            'ALL',
            '--dev',
            '/dev',
            '--proc',
            '/proc',
            '--tmpfs',
            '/tmp',  # ruff: ignore[hardcoded-temp-file] - private tmpfs inside the sandbox
        ]
        for path in sorted(set(self.mounts)):
            if any(parent in self.mounts for parent in path.parents):
                continue
            cmd += ['--ro-bind', path, path]
        return [*cmd, '--bind', self.work, self.work, '--chdir', cwd, '--', *args]

    def popen(self, *args, cwd=None, stdin=None, stdout=None, stderr=None):
        """Start a sandboxed command with pipes; the caller must reap it."""
        return subprocess.Popen(
            self._command(*args, cwd=cwd),
            env=self.env,
            stdin=stdin,
            stdout=stdout,
            stderr=stderr,
        )

    def run(self, *args, data=b'', merge_stderr=False, timeout=None, cwd=None):
        """Run inside the sandbox, optionally from a subdirectory of this row."""
        result = subprocess.run(
            self._command(*args, cwd=cwd),
            check=False,
            input=data,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT if merge_stderr else subprocess.PIPE,
            env=self.env,
            timeout=self.options.timeout
            if timeout is None
            else min(timeout, self.options.timeout),
        )
        if result.returncode:
            raise QualificationError(
                f'exit {result.returncode}: {(result.stderr or result.stdout)[-2000:].decode(errors="replace")}'
            )
        return result.stdout

    def elf(self, path, executable=True):
        if (
            not path.is_relative_to(self.work)
            or path.resolve() != path
            or not path.is_file()
            or (executable and not os.access(path, os.X_OK))
        ):
            raise QualificationError(f'missing executable: {path.name}')
        with path.open('rb') as f:
            if f.read(4) != b'\x7fELF':
                raise QualificationError(f'not an ELF: {path.name}')
        self.artifacts[str(path.relative_to(self.work))] = path.stat().st_size
        return path

    def build(self, source, *, imports=(), output='product', configured=False):
        product = self.work / output
        if product.exists() or product.is_symlink():
            raise QualificationError(f'expected fresh product: {output}')
        self.phase = 'build ' + source.name
        self.run(
            self.options.jai,
            'build',
            source,
            '--quiet',
            '--no-color',
            '-j',
            '2',
            *(arg for d in imports for arg in ('-import_dir', d)),
            *([] if configured else ['-o', product]),
        )
        self.phase = 'inspect ' + output
        return self.elf(product)

    def execute(self, product, **kw):
        self.phase = 'run ' + product.name
        return self.run(product, **kw)


def exact(actual, expected):
    if actual != expected:
        offset = next(
            (
                i
                for i, (a, b) in enumerate(zip(actual, expected, strict=False))
                if a != b
            ),
            min(len(actual), len(expected)),
        )
        raise QualificationError(
            f'byte {offset}: expected {expected[offset : offset + 80]!r} ({len(expected)} bytes total), '
            f'got {actual[offset : offset + 80]!r} ({len(actual)} bytes total)'
        )


def corpus_root():
    value = os.environ.get('JAI_CORPUS_ROOT')
    if not value:
        raise SystemExit('Set JAI_CORPUS_ROOT to the external corpus directory')
    root = Path(value)
    if not root.is_absolute() or not root.is_dir():
        raise SystemExit(f'JAI_CORPUS_ROOT is not an absolute directory: {root}')
    return root.resolve()


if __name__ == '__main__':
    root = corpus_root()
    # The suite is trusted test code, never discovered in a checkout under test.
    suite = os.environ.get('JAI_CORPUS_SUITE')
    if not suite or not Path(suite).is_file():
        raise SystemExit('Set JAI_CORPUS_SUITE to the trusted local Python case runner')
    raise SystemExit(runpy.run_path(suite)['main'](root))
