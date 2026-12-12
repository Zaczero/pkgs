"""Keep implicit CRS recognition aligned with the bundled PROJ sources."""

import ast
import re
import tarfile
from pathlib import Path


def test_implicit_crs_methods_match_bundled_proj() -> None:
    root = Path(__file__).resolve().parents[2]
    (archive,) = (root.parent / 'vendor/proj').glob('proj-*.tar.gz')
    # ISO 19111 parser special cases outside src/projections.
    methods = {'cart', 'geocent', 'topocentric'}
    with tarfile.open(archive) as proj:
        for member in proj:
            if not Path(member.name).match('src/projections/*.cpp'):
                continue
            source = proj.extractfile(member)
            assert source is not None
            with source:
                methods.update(
                    re.findall(
                        r'(?m)^\s*PROJ_HEAD\s*\(\s*(\w+)\s*,', source.read().decode()
                    )
                )

    runtime = (root / 'src/crs/runtime.rs').read_text(encoding='utf-8')
    table = (
        runtime
        .split('const PROJ_CRS_METHODS:', 1)[1]
        .split('= &', 1)[1]
        .split(';', 1)[0]
    )
    assert ast.literal_eval(table) == sorted(methods)
