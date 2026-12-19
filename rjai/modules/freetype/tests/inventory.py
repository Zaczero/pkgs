"""Source-only oracle inventory, not a preprocessor, C parser or generator.

Reads the frozen public headers and their literal/local configuration includes.
Emits original C declaration text so generation acceptance can compare more than
symbol names. Conditional branches are retained, never evaluated here.
"""

import hashlib
import json
import re
from pathlib import Path


def uncomment(source):
    return re.sub(r'/\*.*?\*/', '', source, flags=re.DOTALL)


def declarations(source):
    """Capture typedefs through their balanced braces and final semicolon."""
    result = []
    for match in re.finditer(r'\btypedef\b', source):
        depth = 0
        for index in range(match.end(), len(source)):
            char = source[index]
            if char == '{':
                depth += 1
            elif char == '}':
                depth -= 1
            elif char == ';' and depth == 0:
                result.append(' '.join(source[match.start() : index + 1].split()))
                break
        else:
            raise ValueError('unterminated public typedef')
    return result


def aggregate_bodies(source):
    result = []
    for match in re.finditer(r'\b(?:struct|union|enum)\s*(?:\w+\s*)?\{', source):
        depth = 1
        for index in range(match.end(), len(source)):
            if source[index] == '{':
                depth += 1
            elif source[index] == '}':
                depth -= 1
                if depth == 0:
                    result.append(' '.join(source[match.start() : index + 1].split()))
                    break
        else:
            raise ValueError('unterminated aggregate')
    return result


def inventory(recipe=None, include=None):
    recipe = Path(recipe) if recipe else Path(__file__).resolve().parents[1]
    include = (
        Path(include) if include else recipe.parents[1] / 'vendor/freetype/include'
    )
    adopted = re.findall(r'#include <([^>]+)>', (recipe / 'headers.h').read_text())
    mappings = {
        'FT_CONFIG_CONFIG_H': 'freetype/config/ftconfig.h',
        'FT_CONFIG_OPTIONS_H': 'freetype/config/ftoption.h',
        'FT_CONFIG_STANDARD_LIBRARY_H': 'freetype/config/ftstdlib.h',
    }
    pending = list(adopted)
    seen = {}
    external = set()
    while pending:
        relative = pending.pop(0)
        if relative in seen:
            continue
        file = include / relative
        source = uncomment(file.read_text())
        local_includes = []
        for row in re.findall(r'^\s*#\s*include\s+(.+)$', source, re.MULTILINE):
            literal = re.fullmatch(r'[<"]([^>"]+)[>"]', row.strip())
            child = literal[1] if literal else mappings.get(row.strip())
            if child:
                candidate = child
                if literal and row.strip().startswith('"'):
                    sibling = str(Path(relative).parent / child)
                    if (include / sibling).is_file():
                        candidate = sibling
                if (include / candidate).is_file():
                    local_includes.append(candidate)
                    pending.append(candidate)
                elif candidate.startswith('freetype/') or not literal:
                    raise ValueError(f'{relative}: missing provider header {candidate}')
                else:
                    external.add(row.strip())
            elif not literal:
                raise ValueError(
                    f'{relative}: unresolved include expression {row.strip()}'
                )
            else:
                external.add(row.strip())
        prototypes = [
            ' '.join(match[0].split())
            for match in re.finditer(
                r'FT_EXPORT\([^)]*\)\s+FT_\w+\s*\([^;]*\)\s*;', source, re.DOTALL
            )
        ]
        spliced = source.replace('\\\n', ' ')
        macros = [
            {'name': match[1], 'body': ' '.join(match[2].split())}
            for match in re.finditer(
                r'^\s*#\s*define\s+(\w+)([^\n]*)', spliced, re.MULTILINE
            )
        ]
        # Preserve source enum/record bodies as well as typedef names: this
        # includes nested COLR unions, fixed arrays and callback prototypes.
        seen[relative] = {
            'sha256': hashlib.sha256(file.read_bytes()).hexdigest(),
            'includes': local_includes,
            'typedefs': declarations(source),
            'aggregate_bodies': aggregate_bodies(source),
            'exports': prototypes,
            'macros': macros,
        }
    return {
        'adopted_headers': adopted,
        'source_headers': seen,
        'external_or_conditional_includes': sorted(external),
        'carriers': re.findall(
            r'^JAI_FT_CONSTANT\((\w+)\)$',
            (recipe / 'constants.def').read_text(),
            re.MULTILINE,
        ),
        'carrier_witnesses': [
            'one enum value per requested macro expression',
            '__typeof__(macro expression) preserves C width and signedness',
        ],
        'compiler': {
            'language': 'c',
            'standard': 'gnu17',
            'configured_provider_headers': True,
            'target': 'x86_64-unknown-linux-gnu',
        },
    }


if __name__ == '__main__':
    print(json.dumps(inventory(), indent=2, sort_keys=True))
