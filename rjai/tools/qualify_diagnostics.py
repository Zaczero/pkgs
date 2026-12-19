#!/usr/bin/env python3
"""Qualify saved-file JSONL diagnostics for a publishDiagnostics client.

Uses only its own trusted project: `jai check` executes compile-time code. This
checks the wire adapter without launching an editor.
"""

import argparse
import json
import subprocess
import tempfile
from pathlib import Path


def require(condition, message):
    if not condition:
        raise ValueError(message)


def publications(stream, previous):
    """Project one complete check; clear every former primary URI not republished."""
    sources, groups = {}, {}
    for line in stream.decode('utf-8').splitlines():
        record = json.loads(line)
        require(
            record['format'] == 'jai-diagnostics-jsonl' and record['version'] == 1,
            'unexpected diagnostic format/version',
        )
        if record['record_type'] == 'source':
            sources[record['reference']] = record
        else:
            require(record['record_type'] == 'diagnostic', 'unknown record type')
            groups.setdefault(record['group'], []).append(record)

    def location(record):
        source = sources[record['source_ref']]
        data = bytes(source['bytes'])
        span = record['range']
        require(0 <= span['start'] <= span['end'] <= len(data), 'invalid byte range')
        positions = {}
        for key in ('start', 'end'):
            prefix = data[: span[key]]
            col = prefix.rsplit(b'\n', 1)[-1].decode('utf-8')
            positions[key] = {
                'line': prefix.count(b'\n'),
                'character': len(col.encode('utf-16-le')) // 2,
            }
        return {'uri': Path(source['path']).as_uri(), 'range': positions}

    by_uri = {uri: [] for uri in previous}
    for group in groups.values():
        (primary,) = (r for r in group if r['role'] == 'primary')
        where = location(primary)
        diag = {
            'message': primary['message'],
            'range': where['range'],
            'relatedInformation': [],
        }
        for note in group:
            if note['role'] != 'related':
                continue
            if note['source_ref'] is None:
                diag['message'] += '\n' + note['message']
            else:
                diag['relatedInformation'].append({
                    'message': note['message'],
                    'location': location(note),
                })
        by_uri.setdefault(where['uri'], []).append(diag)
    return [
        {'uri': uri, 'diagnostics': diagnostics} for uri, diagnostics in by_uri.items()
    ]


def qualify(jai):
    with tempfile.TemporaryDirectory(prefix='jai-saved-files-') as tmp:
        root = Path(tmp).resolve()
        entry, callee = root / 'main.jai', root / 'callee.jai'
        declaration = 'send :: (port: u16, text: string) {}\n'
        callee.write_text(declaration, encoding='utf-8')
        source = (
            '#load "callee.jai";\n#import "Basic";\n'
            'lib :: #system_library "c";\n'
            'puts :: (s: *u8) -> s32 #c_call #foreign lib;\n'
            '#run { print("check-hook\\n"); puts("native-hook"); }\n'
            'main :: () {\n\t/* 😀 */ send(8080);\n}\n'
        )
        entry.write_text(source, encoding='utf-8')

        def check(exit_code, previous):
            result = subprocess.run(
                [jai, 'check', entry, '--diagnostics-jsonl-v1'],
                check=False,
                cwd=root,
                capture_output=True,
                timeout=60,
            )
            require(
                result.returncode == exit_code
                and b'check-hook\n' in result.stderr
                and b'native-hook\n' in result.stderr,
                f'expected exit {exit_code} and CTFE output on stderr: {result!r}',
            )
            return publications(result.stdout, previous)

        (publication,) = check(1, [])
        require(publication['uri'] == entry.as_uri(), f'wrong URI: {publication}')
        (diag,) = publication['diagnostics']
        require(
            diag['range']
            == {
                'start': {'line': 6, 'character': 10},
                'end': {'line': 6, 'character': 20},
            },
            f'wrong call range: {diag}',
        )
        (note,) = diag['relatedInformation']
        parameter = 'text: string'
        start = declaration.index(parameter)
        require(
            note['location']
            == {
                'uri': callee.as_uri(),
                'range': {
                    'start': {'line': 0, 'character': start},
                    'end': {'line': 0, 'character': start + len(parameter)},
                },
            },
            f'wrong callee location: {note}',
        )
        entry.write_text(
            source.replace('send(8080)', 'send(8080, "ok")'), encoding='utf-8'
        )
        # A new save fixes the call but breaks the loaded body. The client
        # must clear the old URI even though this check still exits 1.
        callee.write_text(
            declaration.replace('{}', '{ missing_value(); }'), encoding='utf-8'
        )
        moved = {p['uri']: p['diagnostics'] for p in check(1, [publication['uri']])}
        require(
            set(moved) == {entry.as_uri(), callee.as_uri()}
            and not moved[entry.as_uri()]
            and moved[callee.as_uri()],
            f'did not replace diagnostics on save: {moved}',
        )
        callee.write_text(declaration, encoding='utf-8')
        cleared = check(0, [uri for uri, ds in moved.items() if ds])
        require(
            cleared == [{'uri': callee.as_uri(), 'diagnostics': []}],
            f'stale diagnostics: {cleared}',
        )
        require(
            set(root.iterdir()) == {entry, callee}, 'check created an unexpected output'
        )


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--jai', type=Path, required=True)
    qualify(parser.parse_args().jai.resolve(strict=True))
    print('Saved-file JSONL diagnostics: error, related location and repair passed')
