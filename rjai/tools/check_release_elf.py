#!/usr/bin/env python3
"""Check a release jai ELF without executing it, using the staging policy."""

import argparse
import re
import shutil
import sys
from pathlib import Path

from stage_dist import RELEASE_GLIBC, StageError, validate_release_elf


def version(text):
    match = re.fullmatch(r'(\d+)\.(\d+)(?:\.(\d+))?', text)
    if not match:
        raise argparse.ArgumentTypeError('expected a glibc version, e.g. 2.35')
    return tuple(int(part or 0) for part in match.groups())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('compiler', type=Path)
    parser.add_argument(
        '--glibc-floor',
        type=version,
        default=RELEASE_GLIBC,
        help='oldest supported glibc (default: 2.35)',
    )
    parser.add_argument('--readelf', default='readelf', type=Path)
    args = parser.parse_args()
    tool = shutil.which(str(args.readelf))
    if tool is None:
        parser.error(f'cannot find {args.readelf}')
    try:
        validate_release_elf(args.compiler, Path(tool), glibc_floor=args.glibc_floor)
    except StageError as error:
        print(error, file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
