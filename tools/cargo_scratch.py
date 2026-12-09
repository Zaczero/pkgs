"""Run a qualification command with checkout- and toolchain-private Cargo outputs.

Usage: python tools/cargo_scratch.py CHECKOUT MODE COMMAND [ARG ...]

This selects output directories, not an execution host or a compiler cache.
Keep the managed compiler path; a transport failure does not authorize a
local-build override. The managed Miri transaction owns its own execution.
Keep the same checkout, compiler, mode and flags through an edit loop. Native
tests, extension and sanitizer builds do not share intermediate state. A fresh
output directory is not evidence of a cold compiler cache. Retain the failed
input, command, digests and logs separately before reclaiming disposable output;
do not clean a lane while another consumer still needs it.
"""

import argparse
import hashlib
import os
import re
import subprocess
from pathlib import Path


def cargo_dirs(checkout: Path, mode: str) -> tuple[Path, Path]:
    """Select disposable final and intermediate paths without changing the compiler."""
    checkout = checkout.resolve(strict=True)
    if not checkout.is_dir() or not re.fullmatch(r'[a-zA-Z0-9][a-zA-Z0-9._-]*', mode):
        raise ValueError(f'invalid checkout or build mode: {checkout}, {mode!r}')
    rustc = os.environ.get('RUSTC') or 'rustc'
    version, sysroot = (
        subprocess.check_output([rustc, *args], cwd=checkout)
        for args in (['-vV'], ['--print', 'sysroot'])
    )
    # The same compiler commit can be packaged with different sysroots. Edits to
    # the source revision, on the other hand, should keep incremental builds warm.
    compiler = hashlib.sha256(version + b'\0' + sysroot.rstrip(b'\n')).hexdigest()[:24]
    workspace = hashlib.sha256(os.fsencode(checkout)).hexdigest()[:24]
    cache = Path.home() / '.cache' / 'cargo' / 'pkgs-qualification'
    cache.mkdir(mode=0o700, parents=True, exist_ok=True)
    lane = cache / f'{checkout.name[:48]}-{workspace}' / compiler / mode
    target, build = lane / 'target', lane / 'build'
    for path in (target, build):
        path.mkdir(mode=0o700, parents=True, exist_ok=True)
    return target, build


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('checkout', type=Path)
    parser.add_argument('mode')
    parser.add_argument('command', nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if not args.command:
        parser.error('expected a command to run')
    target, build = cargo_dirs(args.checkout, args.mode)
    env = os.environ | {
        'CARGO_TARGET_DIR': str(target),
        'CARGO_BUILD_BUILD_DIR': str(build),
    }
    os.execvpe(args.command[0], args.command, env)


if __name__ == '__main__':
    main()
