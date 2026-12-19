#!/usr/bin/env python3
"""Generate and consume the two required Linux x86-64 C binding products."""

import argparse
import os
import shutil
import subprocess
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

EXPECTED_STDOUT = b"""\
add 5
record size 72 72
record 7 77 hello WARNING 0.5
position 1 2 3
check ERROR READY WARNING
sum 7
vector 2 4 6
sort_first 1
callback data -2
key 3 21
format 11 12 and text
opaque true
global 41
macros 2 7 fixture 65280 16 2 1.5
aliases 0 13 0 23
status alias READY
literal status READY
bits true 5 9 155
sizes 16 8 24 4 7
enum -1 WRITE WARNING
"""

# Derive the short oracle from the reviewed full snapshot, never the generator's
# output. No other declaration, whitespace or ABI check may change.
ALIASES = (
    b"""
    FIX_STATUS_OK      :: READY;
    FIX_STATUS_WARNING :: WARNING;

    FIX_STATUS_ERROR   :: ERROR;
""",
    b"""
    FIX_FLAGS_NONE  :: NONE;
    FIX_FLAGS_READ  :: READ;
    FIX_FLAGS_WRITE :: WRITE;
""",
    b"""
    JAI_KIND_NONE :: NONE;
    JAI_KIND_PAIR :: PAIR;
""",
)


def short_form(full):
    for block in ALIASES:
        if full.count(block) != 1:
            raise ValueError(
                f'missing or repeated enum aliases in full oracle: {block!r}'
            )
        full = full.replace(block, b'')
    return full


def run(jai, work):
    deadline = time.monotonic() + 300

    def invoke(*args):
        return subprocess.run(
            args,
            cwd=work,
            check=True,
            stdout=subprocess.PIPE,
            timeout=deadline - time.monotonic(),
        ).stdout

    generator = ROOT / 'modules/Bindings_Generator/tests/generate_fixture.jai'
    tests = generator.parent
    fixtures = tests / 'fixtures'
    (work / 'include').mkdir()
    (work / 'lib').mkdir()
    for header in ('bindings_fixture.h', 'c_slice.h'):
        shutil.copyfile(fixtures / header, work / 'include' / header)
    invoke(
        os.getenv('CC', 'cc'),
        '-c',
        '-O1',
        '-fPIC',
        '-Iinclude',
        fixtures / 'bindings_fixture.c',
        '-o',
        'fixture.o',
    )
    invoke(os.getenv('AR', 'ar'), 'rcs', 'lib/libbindings_fixture.a', 'fixture.o')
    shutil.copyfile(generator, work / generator.name)
    invoke(jai, 'run', generator.name, '-quiet', '-j', '1')

    full = (fixtures / 'bindings_fixture_expected.jai').read_bytes()
    for name, expected in zip(
        ('generated.jai', 'generated_short.jai'), (full, short_form(full)), strict=True
    ):
        product = work / name
        if (
            product.is_symlink()
            or not product.is_file()
            or product.read_bytes() != expected
        ):
            raise ValueError(f'{name} does not match the reviewed binding bytes')
        # Separate source and output roots keep an earlier consumer from satisfying this one.
        case = work / product.stem
        case.mkdir()
        shutil.copyfile(product, case / 'generated.jai')
        shutil.copyfile(tests / 'use_fixture.jai', case / 'use_fixture.jai')
        (case / 'lib').symlink_to(work / 'lib', target_is_directory=True)
        actual = invoke(
            jai,
            'run',
            case / 'use_fixture.jai',
            '-quiet',
            '-j',
            '1',
            '-o',
            case / 'consumer',
        )
        if actual != EXPECTED_STDOUT:
            raise ValueError(f'{name} consumer stdout differs: {actual!r}')
        print(f'{name}: exact bindings and C consumer passed', flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('jai', type=Path, help='path to bin/jai')
    with tempfile.TemporaryDirectory(prefix='jai-bindings-') as temp:
        run(parser.parse_args().jai.resolve(strict=True), Path(temp))
