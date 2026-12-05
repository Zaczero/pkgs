"""Render HTTP and gRPC benchmark charts from the committed comparison."""

from __future__ import annotations

import json
import sys
from html import escape
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import mkdocs_gen_files

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from bench.publication import README_PLOT  # ruff: ignore[module-import-not-at-top-of-file]
from bench.report import (  # ruff: ignore[module-import-not-at-top-of-file]
    alt_text,
    plot_results,
    plot_variants,
    render_accessible_results,
)


def _render_family(family: dict[str, Any], directory: Path, title: str) -> str:
    environment = family['environment']
    sections: list[str] = [
        f'## {title}Environment\n\n',
        environment['system_summary'].replace('\n', ' · ') + '\n\n',
        ', '.join(
            f'{name} {version}'
            for name, version in environment['package_versions'].items()
            if version is not None
        )
        + '.\n\n',
    ]
    sections.append(f'## {title}Results\n\n')
    for name, record in family['scenarios'].items():
        scenario = record['scenario']
        sections.append(f'<a id="result-{name}"></a>\n\n')
        # GitHub and PyPI render the prebuilt README chart. Use the same
        # bytes on the site rather than depending on a particular Matplotlib build.
        plots = (
            plot_variants(ROOT / 'bench/results/plots' / f'{name}.svg')
            if name == README_PLOT
            else plot_results(record, directory / f'{name}.svg')
        )
        plot_path, dark_plot, narrow_plot, narrow_dark_plot = plots
        for plot in (plot_path, dark_plot, narrow_plot, narrow_dark_plot):
            with mkdocs_gen_files.open(
                f'assets/benchmarks/{plot.name}', 'wb'
            ) as handle:
                handle.write(plot.read_bytes())
        relative_plot = f'../assets/benchmarks/{plot_path.name}'
        results = record['aggregate']
        unit = record.get(
            'rate_unit', 'sessions/s' if record['type'] == 'ws' else 'requests/s'
        )
        description = escape(
            alt_text(
                scenario,
                results,
                unit,
                record.get('failures'),
                record.get('stack_labels'),
            ),
            quote=True,
        )
        sections.extend((
            f'### {scenario}\n\n',
            '<picture>\n'
            f'  <source media="(max-width: 600px)" srcset="../assets/benchmarks/{narrow_plot.name}">\n'
            f'  <img src="{relative_plot}#only-light" alt="{description}">\n'
            '</picture>\n'
            '<picture>\n'
            f'  <source media="(max-width: 600px)" srcset="../assets/benchmarks/{narrow_dark_plot.name}">\n'
            f'  <img src="../assets/benchmarks/{dark_plot.name}#only-dark" alt="{description}">\n'
            '</picture>\n\n',
            '<details markdown="1">\n<summary>Detailed results</summary>\n\n',
            render_accessible_results(record),
            '\n</details>\n\n',
        ))
    return ''.join(sections)


publication = json.loads(
    (ROOT / 'bench' / 'published.json').read_text(encoding='utf-8')
)
with TemporaryDirectory(prefix='h2corn-benchmark-plots-') as plots:
    rendered = _render_family(publication['http'], Path(plots), '')
    rendered += _render_family(publication['grpc'], Path(plots), 'gRPC ')

# The Markdown snippets extension includes content from the filesystem.
fragment = ROOT / 'bench' / 'results' / '_generated' / 'benchmark-results.md'
fragment.parent.mkdir(parents=True, exist_ok=True)
fragment.write_text(rendered, encoding='utf-8')
