"""Select artifacts from one completed Cargo JSON build, never from target/."""

import argparse
import json
from pathlib import Path


def capture(path: Path) -> list[dict]:
    # Cargo wrappers may interleave human progress lines with JSON messages.
    records = [
        json.loads(line)
        for line in path.read_text(encoding='utf-8').split('\n')
        if line.startswith('{')
    ]
    finished = [r['success'] for r in records if r['reason'] == 'build-finished']
    if len(finished) != 1 or finished[0] is not True:
        raise ValueError(f'not one completed successful build: {path}')
    return records


def binary(records: list[dict], name: str) -> Path:
    paths = {
        r['executable']
        for r in records
        if r['reason'] == 'compiler-artifact'
        and r['target']['name'] == name
        and 'bin' in r['target']['kind']
        and r.get('executable')
    }
    if len(paths) != 1:
        raise ValueError(
            f'Cargo reported {len(paths)} {name} executable paths, '
            f'expected exactly one: {sorted(paths)}'
        )
    return Path(paths.pop())


def provider_receipt(records: list[dict]) -> Path:
    (path,) = (
        v
        for r in records
        if r['reason'] == 'build-script-executed'
        for key, v in r['env']
        if key == 'JAI_NATIVE_PROVIDER_BUILD_RECEIPT_PATH'
    )
    return Path(path)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('messages', type=Path)
    parser.add_argument('executable', nargs='+')
    args = parser.parse_args()
    try:
        records = capture(args.messages)
        print(*(binary(records, name) for name in args.executable), sep='\n')
    except (OSError, ValueError) as error:
        parser.exit(1, f'error: {error}\n')
