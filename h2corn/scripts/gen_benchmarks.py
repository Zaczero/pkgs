"""Render HTTP and gRPC benchmark charts from the committed comparison."""

from __future__ import annotations

import json
import sys
from html import escape
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from bench.publication import README_PLOT  # ruff: ignore[module-import-not-at-top-of-file]


def _pictures(plots: tuple[Path, ...], description: str, *, prefix: str) -> str:
    # Use integer dimensions at the plots' exact 5.2:8.4 and 10.5:5.6 ratios.
    # Lazy loading keeps the CSS-hidden theme off the network.
    light, dark, narrow_light, narrow_dark = plots
    return '\n'.join(
        '<picture>\n'
        f'  <source width="494" height="798" media="(max-width: 600px)" srcset="{prefix}{narrow.name}">\n'
        f'  <img loading="lazy" width="1005" height="536" src="{prefix}{wide.name}#only-{theme}" alt="{escape(description)}">\n'
        '</picture>'
        for theme, wide, narrow in (
            ('light', light, narrow_light),
            ('dark', dark, narrow_dark),
        )
    )


def _render_family(family: dict[str, Any], directory: Path, title: str) -> str:
    import mkdocs_gen_files

    from bench.report import (
        alt_text,
        plot_results,
        plot_variants,
        render_accessible_results,
    )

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
        for plot in plots:
            with mkdocs_gen_files.open(
                f'assets/benchmarks/{plot.name}', 'wb'
            ) as handle:
                handle.write(plot.read_bytes())
        results = record['aggregate']
        unit = record.get(
            'rate_unit', 'sessions/s' if record['type'] == 'ws' else 'requests/s'
        )
        description = alt_text(
            scenario,
            results,
            unit,
            record.get('failures'),
            record.get('stack_labels'),
        )
        sections.extend((
            f'### {scenario}\n\n',
            _pictures(plots, description, prefix='../assets/benchmarks/'),
            '\n\n',
            '<details markdown="1">\n<summary>Detailed results</summary>\n\n',
            render_accessible_results(record),
            '\n</details>\n\n',
        ))
    return ''.join(sections)


publication = json.loads(
    (ROOT / 'bench' / 'published.json').read_text(encoding='utf-8')
)


def _charts() -> None:
    with TemporaryDirectory(prefix='h2corn-benchmark-plots-') as plots:
        rendered = _render_family(publication['http'], Path(plots), '')
        rendered += _render_family(publication['grpc'], Path(plots), 'gRPC ')

    # The Markdown snippets extension includes content from the filesystem.
    fragment = ROOT / 'bench' / 'results' / '_generated' / 'benchmark-results.md'
    fragment.parent.mkdir(parents=True, exist_ok=True)
    fragment.write_text(rendered, encoding='utf-8')


def _ratio(record: dict[str, Any], peer: str) -> float:
    """Use block-paired rates, not a ratio of independent summary medians."""
    results = record['aggregate']
    return median(
        h2corn / competitor
        for h2corn, competitor in zip(
            results['h2corn']['rps_samples'], results[peer]['rps_samples'], strict=True
        )
    )


def _headlines() -> dict[str, str]:
    from bench.report import plot_variants

    http = publication['http']['scenarios']
    one = http[README_PLOT]
    four = http['benchmark_http_1_get_4_workers-loopback']
    uds = http['benchmark_http_1_get_over_uds_1_worker-loopback']
    uds_four = http['benchmark_http_1_get_over_uds_4_workers-loopback']
    h2 = http['benchmark_http_2_get_1_worker-loopback']
    h2_four = http['benchmark_http_2_get_4_workers-loopback']

    def rate(record, stack='h2corn') -> str:
        return f'{record["aggregate"][stack]["rps"]:,.0f}'

    def http_range(record) -> str:
        ratios = [_ratio(record, peer) for peer in ('gunicorn', 'uvicorn', 'hypercorn')]
        return f'{min(ratios):.2g}\u2013{max(ratios):.2g}\u00d7'

    grpc = publication['grpc']['scenarios']
    upload = grpc['benchmark_grpc_upload-grpc']
    resolved = [
        r
        for r in grpc.values()
        if r['paired_contrasts']['grpcio']['decision'] == 'slower'
    ]
    focus = [
        grpc[f'benchmark_grpc_{name}-grpc']
        for name in ('u32', 'duplex', 'tls_u32', 'tls_duplex')
    ]
    if (
        len(resolved) != len(grpc) - 1
        or upload['paired_contrasts']['grpcio']['decision'] != 'inconclusive'
        or any(
            r['paired_contrasts']['hypercorn']['decision'] != 'slower'
            for r in grpc.values()
        )
    ):
        raise ValueError(
            'gRPC comparison changed direction; revise the headline interpretation'
        )

    def grpc_range(records, peer: str) -> str:
        ratios = [_ratio(record, peer) for record in records]
        return f'{min(ratios):.1f}\u2013{max(ratios):.1f}\u00d7'

    def memory(stack: str) -> float:
        return upload['aggregate'][stack]['peak_memory_bytes'] / 1e6

    if memory('h2corn') >= memory('grpcio') / 2:
        raise ValueError('Upload memory no longer supports the published comparison')
    comparison = (
        'Serving the same [Starlette](https://www.starlette.io/) application on one worker, '
        f'h2corn delivered **{rate(one)} req/s**: **{_ratio(one, "gunicorn"):.0f}\u00d7** '
        f'[Gunicorn](https://gunicorn.org/), **{_ratio(one, "uvicorn"):.0f}\u00d7** '
        f'[Uvicorn](https://www.uvicorn.org/), and **{_ratio(one, "hypercorn"):.0f}\u00d7** '
        '[Hypercorn](https://hypercorn.readthedocs.io/).'
    )
    fastest = max(_ratio(one, peer) for peer in ('gunicorn', 'uvicorn', 'hypercorn'))
    return {
        'hero': f'  Up to <strong>{fastest:.0f}\u00d7 the throughput</strong> of Uvicorn, Hypercorn, and Gunicorn.',
        'comparison': comparison,
        'figure': _pictures(
            plot_variants(Path(f'{README_PLOT}.svg')),
            'One-worker HTTP/1.1 text-response comparison: request rate, latency percentiles, '
            'and sampled deployment memory for four servers. Exact data and paired comparisons '
            'are on the benchmark page.',
            prefix='assets/benchmarks/',
        ),
        'results': f"""**h2corn delivered {http_range(one)} the throughput of Gunicorn, Uvicorn, and Hypercorn**
on one worker over loopback TCP (**{rate(one)} req/s** median; **{http_range(four)}** at 4
workers, **{rate(four)} req/s**), and **{http_range(uds)}** over Unix sockets
(**{rate(uds)} req/s**; **{http_range(uds_four)}** at 4 workers, **{rate(uds_four)} req/s**). Over HTTP/2,
h2corn reached **{rate(h2)} req/s** (**{_ratio(h2, 'hypercorn'):.0f}\u00d7** Hypercorn on one worker; **{_ratio(h2_four, 'hypercorn'):.0f}\u00d7** at
4 workers). All stacks serve the same [Starlette](https://www.starlette.io/)
application on standard asyncio.

**Connect on h2corn delivered {grpc_range(resolved, 'grpcio')} the throughput of
[grpc.aio](https://grpc.io/docs/languages/python/)** across {len(resolved)}
direction-resolved gRPC workloads (**{grpc_range(focus, 'grpcio')}** on U32, Duplex, and TLS) and
**{grpc_range(grpc.values(), 'hypercorn')}** Connect on Hypercorn across all {len(grpc)}. On Upload, Connect on
h2corn used less than half the memory of `grpc.aio` ({memory('h2corn'):.1f} MB vs {memory('grpcio'):.1f} MB PSS),
with similar measured throughput ({rate(upload)} vs {rate(upload, 'grpcio')} RPC/s). The throughput
comparison was inconclusive. These compare complete stacks using common
Python handlers and protobuf codecs, not the host server in isolation.""",
    }


def _sync_headlines(*, write: bool) -> None:
    headlines = _headlines()
    for filename, sections in {
        'README.md': ('hero', 'comparison'),
        'docs/index.md': ('comparison', 'figure'),
        'docs/benchmarks.md': ('results',),
    }.items():
        path = ROOT / filename
        original = text = path.read_text(encoding='utf-8')
        for section in sections:
            begin, end = (
                f'<!-- benchmark:{section} -->\n',
                f'\n<!-- /benchmark:{section} -->',
            )
            if text.count(begin) != 1 or text.count(end) != 1:
                raise ValueError(f'{filename}: missing or duplicate {section} markers')
            before, _, remaining = text.partition(begin)
            _, marker, after = remaining.partition(end)
            if not marker:
                raise ValueError(f'{filename}: reversed {section} markers')
            text = before + begin + headlines[section] + end + after
        if text != original:
            if not write:
                raise ValueError(
                    f'{filename}: stale benchmark prose; run scripts/gen_benchmarks.py --write'
                )
            path.write_text(text, encoding='utf-8')


# The docs hook checks committed prose before generating charts. The two
# standalone modes only need the standard library and the publication.
if __name__ == '__main__' and sys.argv[1:] in (['--check'], ['--write']):
    _sync_headlines(write=sys.argv[1] == '--write')
else:
    _sync_headlines(write=False)
    _charts()
