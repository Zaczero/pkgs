"""Present matched driver measurements as readable timings with drill-down statistics."""

from __future__ import annotations

import csv
import json
import math
import shutil
import statistics
from dataclasses import dataclass
from typing import TYPE_CHECKING

from benchroom.stats import median_order_interval

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from pathlib import Path

NAMES = {'gres': 'Gres', 'asyncpg': 'asyncpg', 'psycopg': 'Psycopg'}
LABELS = {
    'reservation-direct': 'Direct PostgreSQL',
    'reservation-pgbouncer': 'PgBouncer transaction pooling',
    'lookup': 'Primary-key lookup',
    'lookup-latency': 'Primary-key lookup',
    'uuid-lookup': 'UUID-key lookup',
    'prepared-lookup': 'Prepared lookup',
    'uncached-lookup': 'Lookup, statement cache off',
    'pool': 'Pooled queries',
    'large-fetch': '524,288-row fetch',
    'repeated-insert': '2,048 batched inserts',
    'row-copy': 'COPY of 8,192 rows',
    'spatial-export': '8,192 points as EWKB',
    'geoarrow': '8,192 points as GeoArrow',
}
DETAILS = {
    'reservation-direct': '128 committed writes · 16 pooled tasks',
    'reservation-pgbouncer': '128 committed writes · transaction mode',
    'lookup': '128 typed dataclass rows · parsed JSONB',
    'uuid-lookup': '128 typed rows · UUID key & JSONB',
    'prepared-lookup': '128 typed rows · explicitly prepared',
    'uncached-lookup': '128 typed rows · automatic reuse disabled',
    'repeated-insert': '2,048 parameterized inserts · 1 transaction',
    'row-copy': '8,192 Python rows · binary COPY & commit',
    'spatial-export': '8,192 nullable points · ST_AsEWKB tuples',
    'geoarrow': '8,192 nullable points · Arrow batches',
}


@dataclass(frozen=True, slots=True)
class ReadLatency:
    """Per-process individual-call p50 and p95, in microseconds."""

    p50: Mapping[str, Sequence[float]]
    p95: Mapping[str, Sequence[float]]
    reads: int
    blocks: int
    directory: Path


@dataclass(frozen=True, slots=True)
class Contrast:
    """Gres speed relative to one driver: paired peer time divided by Gres time."""

    peer: str
    speedup: float
    interval: tuple[float, float]

    @property
    def faster(self) -> bool:
        return self.interval[0] > 1

    @property
    def slower(self) -> bool:
        return self.interval[1] < 1


@dataclass(frozen=True, slots=True)
class Case:
    """One workload: per-block elapsed milliseconds for each driver, Gres first."""

    key: str
    times: Mapping[str, tuple[float, ...]]
    contrasts: tuple[Contrast, ...]

    @property
    def label(self) -> str:
        return LABELS[self.key]


@dataclass(frozen=True, slots=True)
class Saturated:
    """A second comparison on the same CPUs with overlapping client processes.

    Each block ran `processes` concurrent copies of a driver's workload on `cpus`.
    """

    cases: Sequence[Case]
    processes: int
    cpus: str
    directory: Path


def _value(value: float) -> str:
    return f'{value:,.0f}' if value >= 100 else f'{value:#.3g}'.rstrip('.')


def _places(values: Sequence[float]) -> int:
    low = min(values)
    return 2 if low < 10 else 1 if low < 100 else 0


def _fixed(value: float, places: int) -> str:
    return f'{value:,.{places}f}'


def _typical(case: Case) -> dict[str, float]:
    return {d: statistics.median(v) for d, v in case.times.items()}


def _table(headers: Sequence[str], rows: Sequence[Sequence[str]]) -> list[str]:
    return [
        '| ' + ' | '.join(headers) + ' |',
        '| --- |' + ' ---: |' * (len(headers) - 1),
        *('| ' + ' | '.join(row) + ' |' for row in rows),
        '',
    ]


def _format_num(value: float) -> str:
    return f'{value:.1f}' if value >= 1.95 else f'{value:.2f}'


def _row_badge(contrasts: Sequence[Contrast]) -> tuple[str, str]:
    faster = [c for c in contrasts if c.faster]
    slower = [c for c in contrasts if c.slower]
    if len(faster) == len(contrasts) and faster:
        lo = min(c.speedup for c in faster)
        hi = max(c.speedup for c in faster)
        lo_s, hi_s = _format_num(lo), _format_num(hi)
        if lo_s == hi_s:
            return 'faster', f'{hi_s}\u00d7 faster'
        return 'faster', f'up to {hi_s}\u00d7 faster'
    if faster and not slower:
        best = max(faster, key=lambda c: c.speedup)
        return 'faster', f'{_format_num(best.speedup)}\u00d7 vs {NAMES[best.peer]}'
    if faster and slower:
        best = max(faster, key=lambda c: c.speedup)
        return 'mixed', f'{_format_num(best.speedup)}\u00d7 vs {NAMES[best.peer]}'
    if len(slower) == len(contrasts) and slower:
        return 'slower', 'slower'
    return 'neutral', 'similar'


def _matrix(label_header: str, cases: Sequence[Case]) -> list[str]:
    """Render a scannable comparison table-chart with inline relative bars and speedup badges."""
    places = _places([v for c in cases for v in _typical(c).values()])
    rows = []
    for case in cases:
        typical = _typical(case)
        ceiling = max(typical.values())
        uncertain = {r.peer for r in case.contrasts if not (r.faster or r.slower)}
        tone, badge = _row_badge(case.contrasts)
        detail = DETAILS.get(case.key, '')
        detail_html = (
            f'<small class="bench-matrix-detail">{detail}</small>' if detail else ''
        )
        cells = []
        for driver, value in typical.items():
            width = 100.0 * value / ceiling if ceiling else 0.0
            dagger = ' †' if driver in uncertain else ''
            value_html = f'<span class="bench-matrix-val">{_fixed(value, places)} ms{dagger}</span>'
            badge_html = (
                f'<span class="bench-badge {tone}">{badge}</span>'
                if driver == 'gres'
                else ''
            )
            bar_cls = 'gres' if driver == 'gres' else 'peer'
            bar_html = (
                '<span class="bench-matrix-track" aria-hidden="true">'
                f'<i class="{bar_cls}" style="width:{width:.2f}%"></i>'
                '</span>'
            )
            cells.append(
                f'<td class="bench-cell-{bar_cls}">'
                f'<span class="bench-matrix-head">{value_html}</span>'
                f'{bar_html}{badge_html}</td>'
            )
        rows.append(
            f'<tr class="bench-row-{tone}">'
            f'<th scope="row"><span class="bench-matrix-label">{case.label}</span>{detail_html}</th>'
            + ''.join(cells)
            + '</tr>'
        )
    return [
        '<table class="bench-matrix">',
        f'<thead><tr><th scope="col">{label_header}</th><th scope="col">Gres</th><th scope="col">asyncpg</th><th scope="col">Psycopg</th></tr></thead>',
        '<tbody>',
        *rows,
        '</tbody>',
        '</table>',
        '',
    ]


def _interval(values: Sequence[float]) -> tuple[float, float]:
    ci = median_order_interval(values, error_probability=0.05).interval
    if ci is None:
        raise ValueError('too few process blocks for a median interval')
    return ci


def _comparison(
    contrasts: Sequence[Contrast],
    *,
    better: str = 'is faster than',
    worse: str = 'is slower than',
) -> str:
    def names(peers: list[str]) -> str:
        return ' and '.join(peers)

    faster = [NAMES[c.peer] for c in contrasts if c.faster]
    slower = [NAMES[c.peer] for c in contrasts if c.slower]
    uncertain = [NAMES[c.peer] for c in contrasts if not (c.faster or c.slower)]
    parts = []
    if faster:
        parts.append(f'Gres {better} {names(faster)}')
    if slower:
        parts.append(f'Gres {worse} {names(slower)}')
    if len(uncertain) > 1:
        parts.append('No clear difference between Gres and either peer')
    elif uncertain:
        parts.append(f'No clear difference between Gres and {names(uncertain)}')
    return '; '.join(parts) + '.'


def _paired(values: Mapping[str, Sequence[float]]) -> tuple[Contrast, ...]:
    contrasts = []
    for d, times in values.items():
        if d != 'gres':
            ratios = [
                other / ours for other, ours in zip(times, values['gres'], strict=True)
            ]
            contrasts.append(Contrast(d, statistics.median(ratios), _interval(ratios)))
    return tuple(contrasts)


def _throughput(case: Case) -> str:
    rates = {
        d: statistics.median(256_000 / t for t in runs)
        for d, runs in case.times.items()
    }
    intervals = {
        d: _interval([256_000 / t for t in runs]) for d, runs in case.times.items()
    }
    ceiling = max(hi for _, hi in intervals.values())
    rows = ''.join(
        f'<li><span>{NAMES[d]}</span><span class="bench-track" aria-hidden="true">'
        f'<i style="width:{100 * rate / ceiling:.3f}%"></i><em class="bench-whisker" style="left:{100 * intervals[d][0] / ceiling:.3f}%;width:{100 * (intervals[d][1] - intervals[d][0]) / ceiling:.3f}%"></em></span><b>{rate:,.0f}</b></li>'
        for d, rate in rates.items()
    )
    return (
        '<figure class="bench-rate"><figcaption>Queries per second</figcaption>'
        f'<ul>{rows}</ul></figure>'
    )


def _latency(latency: ReadLatency) -> str:
    # Two observed quantiles, not an uncertainty interval. Use one zero-based scale.
    median = {d: statistics.median(v) for d, v in latency.p50.items()}
    tails = {d: statistics.median(v) for d, v in latency.p95.items()}
    p50_places = _places(tuple(median.values()))
    p95_places = _places(tuple(tails.values()))
    maximum = max(tails.values())
    rows = ''.join(
        f'<div><span>{NAMES[d]}</span><b>{_fixed(v, p50_places)}</b><span class="bench-lat-track" '
        f'aria-hidden="true"><i style="width:{100 * v / maximum:.3f}%"></i><em '
        f'style="width:{100 * (tails[d] - v) / maximum:.3f}%"></em></span>'
        f'<b>{_fixed(tails[d], p95_places)}</b></div>'
        for d, v in median.items()
    )
    return (
        '<figure class="bench-lat"><figcaption>Time per lookup (µs)</figcaption>'
        '<div class="bench-lat-head"><span>Driver</span><span>Median</span>'
        '<span></span><span>p95</span></div>' + rows + '</figure>'
    )


def _ticks(values: Sequence[float]) -> tuple[float, float, float]:
    """A labelled point axis with a little space beyond the outer markers."""
    low, high = min(values), max(values)
    span = high - low or max(high, 1) / 4
    power = 10 ** math.floor(math.log10(span / 3))
    step = next(v * power for v in (1, 2, 5, 10) if v * power >= span / 3)
    return (
        max(0, math.floor((low - 0.08 * span) / step) * step),
        math.ceil((high + 0.08 * span) / step) * step,
        step,
    )


def _cost(case: Case, memory: Mapping[str, Sequence[float]]) -> str:
    times = _typical(case)
    sizes = {d: statistics.median(memory[d]) for d in times}
    elapsed = {d: _interval(t) for d, t in case.times.items()}
    rss = {d: _interval(t) for d, t in memory.items()}
    x0, x1, dx = _ticks([v for bounds in elapsed.values() for v in bounds])
    y0, y1, dy = _ticks([v for bounds in rss.values() for v in bounds])

    def x(t: float) -> float:
        return 40 + 242 * (t - x0) / (x1 - x0)

    def y(m: float) -> float:
        return 162 - 133 * (m - y0) / (y1 - y0)

    marks = []
    for i in range(round((y1 - y0) / dy) + 1):
        v = y0 + i * dy
        pos = y(v)
        marks.append(
            f'<path class="bench-grid" d="M40 {pos:g}h242"/><text x="32" y="{pos + 4:g}" text-anchor="end">{v:g}</text>'
        )
    for i in range(round((x1 - x0) / dx) + 1):
        v = x0 + i * dx
        pos = x(v)
        marks.append(
            f'<path class="bench-grid" d="M{pos:g} 29v133"/><text x="{pos:g}" y="180" text-anchor="middle">{v:g}</text>'
        )
    # Direct labels identify markers; the adjacent table preserves exact readings.
    for d, t in times.items():
        px, py = x(t), y(sizes[d])
        lx, hx = map(x, elapsed[d])
        ly, hy = map(y, rss[d])
        label_y = min(py - 8, hy - 5) if hy > 42 else max(py + 14, ly + 13)
        marks.append(
            f'<g class="bench-point {d}"><path d="M{lx:.2f} {py:.2f}H{hx:.2f} M{lx:.2f} {py - 3:.2f}v6 M{hx:.2f} {py - 3:.2f}v6 M{px:.2f} {ly:.2f}V{hy:.2f} M{px - 3:.2f} {ly:.2f}h6 M{px - 3:.2f} {hy:.2f}h6"/><circle cx="{px:.2f}" cy="{py:.2f}" r="2.7"/><text x="{px:.2f}" y="{label_y:.2f}" text-anchor="middle">{NAMES[d]}</text></g>'
        )
    time_places = _places(tuple(times.values()))
    size_places = _places(tuple(sizes.values()))
    rows = ''.join(
        f'<tr><th scope="row">{NAMES[d]}</th><td>{_fixed(t, time_places)}</td><td>{_fixed(sizes[d], size_places)}</td></tr>'
        for d, t in times.items()
    )
    return (
        '<figure class="bench-cost"><figcaption>524,288 rows returned as Python tuples</figcaption>'
        '<div class="bench-cost-layout"><svg viewBox="0 0 308 208" aria-hidden="true" focusable="false">'
        '<text x="40" y="14">Peak memory growth (MiB)</text>'
        + ''.join(marks)
        + '<text x="282" y="201" text-anchor="end">Fetch time (ms)</text></svg>'
        '<table aria-label="Fetch time and peak client memory growth"><thead><tr><th scope="col">Driver</th><th scope="col">Fetch (ms)</th><th scope="col">Growth (MiB)</th></tr></thead>'
        f'<tbody>{rows}</tbody></table></div></figure>'
    )


def _scaling(one: Case, busy: Case, processes: int) -> str:
    a, b = _typical(one), _typical(busy)
    ci = {
        kind: {d: _interval(t) for d, t in c.times.items()}
        for kind, c in (('single', one), ('many', busy))
    }
    ceiling = max(hi for series in ci.values() for _, hi in series.values())
    groups = []
    for d in a:
        bars = ''.join(
            f'<span class="bench-lane"><span class="bench-col {kind}" style="height:{100 * v / ceiling:.3f}%"></span><i aria-hidden="true" style="bottom:{100 * ci[kind][d][0] / ceiling:.3f}%;height:{100 * (ci[kind][d][1] - ci[kind][d][0]) / ceiling:.3f}%"></i><b style="bottom:{100 * ci[kind][d][1] / ceiling:.3f}%"><span class="bench-sr">{NAMES[d]}, {"1 process" if kind == "single" else f"{processes} processes"}: </span>{_value(v)}</b></span>'
            for kind, v in (('single', a[d]), ('many', b[d]))
        )
        groups.append(
            f'<div class="bench-col-group"><span class="bench-col-area">{bars}</span><span>{NAMES[d]}</span></div>'
        )
    return (
        f'<figure class="bench-scale"><figcaption>{one.label} <small>· ms per batch</small></figcaption>'
        f'<p class="bench-col-key"><span>1 process</span><span>{processes} processes</span></p>'
        '<div class="bench-columns">' + ''.join(groups) + '</div></figure>'
    )


def _fragment(
    cases: Sequence[Case],
    memory: Mapping[str, Sequence[float]],
    environment: Mapping[str, str],
    saturated: Saturated | None,
    latency: ReadLatency | None,
) -> str:
    by_key = {c.key: c for c in cases}
    lines = []
    if 'pool' in by_key:
        lines += [
            '## Pooled query throughput {#results}',
            '',
            '<span id="result-pooling"></span>',
            '',
            'Sixteen tasks share four connections using [default pool settings](#workloads). Each query checks out a connection, reads one value, and returns the connection to the pool.',
            '',
            _throughput(by_key['pool']),
            '',
        ]
    if latency:
        typical = _comparison(_paired(latency.p50))
        tail = _comparison(_paired(latency.p95))
        read_result = (
            f'**Median and p95:** {typical}'
            if typical == tail
            else f'**Median:** {typical} **p95:** {tail}'
        )
        lines += [
            '## Single-read latency {#result-latency}',
            '',
            'One connection reads one primary key at a time and returns a typed Python row with decoded JSONB. The solid bar ends at the median. The line ends at p95: 95% of reads in a process finished within that time.',
            '',
            _latency(latency),
            '',
            read_result,
            '',
            f'{latency.reads} reads per process, {latency.blocks} fresh processes per driver.',
            '',
        ]
    if 'large-fetch' in by_key and memory:
        lines += [
            '## Time and memory for a large result {#result-memory}',
            '',
            'Lower left means a faster fetch **and** less client memory. Time measures a warmed fetch; memory is the increase in peak resident set size during the first fetch, excluding PostgreSQL.',
            '',
            _cost(by_key['large-fetch'], memory),
            '',
            '**Fetch time:** '
            + _comparison(by_key['large-fetch'].contrasts)
            + ' **Memory growth:** '
            + _comparison(
                _paired(memory),
                better='uses less memory than',
                worse='uses more memory than',
            ),
            '',
        ]
    if saturated:
        count = saturated.processes
        busy = {c.key: c for c in saturated.cases}
        panels = [
            _scaling(by_key[k], busy[k], count)
            for k in ('pool', 'lookup')
            if k in by_key and k in busy
        ]
        lines += [
            f'## One client process versus {count} {{#result-saturated}}',
            '',
            'The client CPU set stays fixed. Each process runs its own batch: 256 queries through a pool, or 128 lookups on a dedicated connection. Values are **milliseconds per batch**, not aggregate throughput. Each pair compares the two measured process counts.',
            '',
            '<div class="bench-scales">',
            *panels,
            '</div>',
            '',
        ]
    families = (
        (
            'deployments',
            'Inventory reservations',
            ('reservation-direct', 'reservation-pgbouncer'),
        ),
        (
            'result-lookups',
            'Application lookups',
            ('lookup', 'uuid-lookup'),
        ),
        ('result-bulk', 'Bulk writes', ('repeated-insert', 'row-copy')),
        ('result-spatial', 'PostGIS exports', ('spatial-export', 'geoarrow')),
        (
            'lookup-controls',
            'Preparation controls',
            ('prepared-lookup', 'uncached-lookup'),
        ),
    )
    lines += [
        '## Workload timings',
        '',
        'One client process, median milliseconds per batch. Lookups return 128 typed rows. Writes include commit; spatial exports preserve point order and nulls. A dagger (†) marks a comparison with no clear difference from Gres.',
        '',
    ]
    for anchor, title, keys in families:
        present = [by_key[key] for key in keys if key in by_key]
        if not present:
            continue
        lines += [
            f'### {title} {{#{anchor}}}',
            '',
            *_matrix('Workload', present),
        ]
    if 'large-fetch' in by_key and not memory:
        c = by_key['large-fetch']
        lines += _table(
            ('Workload', 'Gres (ms)', 'asyncpg (ms)', 'Psycopg (ms)'),
            [[c.label, *[_value(v) for v in _typical(c).values()]]],
        )
    lines += [
        '## Test environment {#environment}',
        '',
        f'{environment["drivers"]}. {environment["server"]} over a Unix socket. {environment["python"]} on {environment["machine"]}.',
        '',
        f'{environment["cpu"]}. {environment["placement"]}',
        '',
    ]
    return '\n'.join(lines)


def _statistics(
    path: Path,
    groups: Sequence[tuple[int, Sequence[Case]]],
    memory: Mapping[str, Sequence[float]],
    latency: ReadLatency | None,
) -> None:
    series = [
        (count, c.key, 'batch_ms', c.times) for count, cases in groups for c in cases
    ]
    for count, cases in groups:
        if pool := next((c for c in cases if c.key == 'pool' and count == 1), None):
            series.append((
                count,
                'pool',
                'queries_per_second',
                {d: [256_000 / t for t in v] for d, v in pool.times.items()},
            ))
    if memory:
        series.append((1, 'large-fetch', 'peak_rss_growth_mib', memory))
    if latency:
        series.extend([
            (1, 'lookup-latency', 'p50_us', latency.p50),
            (1, 'lookup-latency', 'p95_us', latency.p95),
        ])
    with path.open('w', encoding='utf-8', newline='') as out:
        w = csv.writer(out, lineterminator='\n')
        w.writerow((
            'client_processes',
            'workload',
            'metric',
            'driver',
            'blocks',
            'median',
            'ci95_low',
            'ci95_high',
            'observed_min',
            'observed_max',
            'peer_over_gres',
            'ratio_ci95_low',
            'ratio_ci95_high',
        ))
        for count, key, metric, values in series:
            ratios = (
                {r.peer: r for r in _paired(values)}
                if metric != 'queries_per_second'
                else {}
            )
            for d, v in values.items():
                ratio = ratios.get(d)
                w.writerow((
                    count,
                    key,
                    metric,
                    d,
                    len(v),
                    statistics.median(v),
                    *_interval(v),
                    min(v),
                    max(v),
                    *((ratio.speedup, *ratio.interval) if ratio else ('', '', '')),
                ))


def _public_gain(case: Case) -> tuple[str, str] | None:
    """Return a display multiplier and only the peers it is drawn from."""
    wins = [c for c in case.contrasts if c.faster]
    if not wins:
        return None
    factor = f'{max(c.speedup for c in wins):.1f}'
    # Keep absolute results when the displayed multiplier would round to parity.
    if factor == '1.0':
        return None
    prefix = 'up to ' if len(wins) > 1 else ''
    return (
        f'{prefix}{factor}\u00d7',
        ' and '.join(NAMES[c.peer] for c in wins),
    )


def _public_copy(
    cases: Sequence[Case],
    memory: Mapping[str, Sequence[float]],
    latency: ReadLatency | None = None,
) -> tuple[str, str]:
    """Write the homepage headline and linked benchmark-page summary."""
    by_key = {c.key: c for c in cases}
    pool, copy = by_key['pool'], by_key['row-copy']
    rate = statistics.median(256_000 / t for t in pool.times['gres'])
    pool_rate = f'{round(rate / 100) * 100:,}' if rate >= 100 else _value(rate)
    copy_time = f'{statistics.median(copy.times["gres"]):.2f} ms'
    pool_gain, copy_gain = _public_gain(pool), _public_gain(copy)
    pool_head = f'<strong>{pool_rate} pooled queries per second</strong>'
    copy_head = f'<strong>8,192-row binary COPY in {copy_time}</strong>'
    pool_note = copy_note = ''
    if pool_gain:
        factor, peers = pool_gain
        pool_head = f'<strong>{factor} the pooled throughput</strong>'
        if not copy_gain or copy_gain[1] != peers:
            pool_head += f' of {peers}'
        pool_note = f' ({factor} the throughput of {peers})'
    if copy_gain:
        factor, peers = copy_gain
        copy_head = f'<strong>{factor} the binary COPY speed</strong> of {peers}'
        copy_note = f' ({factor} the speed of {peers})'
    headline = f'Gres delivered {pool_head} and {copy_head}.'

    fetch = _typical(by_key['large-fetch'])['gres']
    growth = statistics.median(memory['gres'])
    parts = [
        f'Gres reached **{pool_rate} [pooled queries per second](#results)**{pool_note}',
    ]
    if latency is not None:
        p50 = statistics.median(latency.p50['gres'])
        parts.append(f'**{p50:.1f} µs** median [single-read latency](#result-latency)')
    parts.extend((
        f'**{copy_time}** for [8,192-row binary COPY](#result-bulk){copy_note}',
        f'**{fetch:.0f} ms / {growth:.0f} MiB** peak client memory growth for [524,288 rows](#result-memory)',
    ))
    return headline, ', '.join(parts[:-1]) + ', and ' + parts[-1] + '.'


def render(
    directory: Path,
    cases: Sequence[Case],
    memory: Mapping[str, Sequence[float]],
    environment: Mapping[str, str],
    package: Path | None,
    saturated: Saturated | None = None,
    latency: ReadLatency | None = None,
    provenance: dict[str, str] | None = None,
    service: Sequence[tuple[Path, Case]] = (),
) -> None:
    """Generate the comparison and optionally install its report and evidence in the docs."""
    fragment = directory / 'benchmark-results.md'
    fragment.write_text(
        _fragment(cases, memory, environment, saturated, latency), encoding='utf-8'
    )
    stats = directory / 'comparisons.csv'
    groups = [(1, cases)]
    if saturated:
        groups.append((saturated.processes, saturated.cases))
    if service:
        groups.append((1, [case for _, case in service]))
    _statistics(stats, groups, memory, latency)
    if package is None:
        return
    if not service:
        raise ValueError('deployment evidence required for publication')
    headline, intro = _public_copy(cases, memory, latency)
    readme = package / 'README.md'
    text = readme.read_text(encoding='utf-8')
    before, start, rest = text.partition('  <!-- --8<-- [start:pooled-summary] -->')
    _, end, after = rest.partition('  <!-- --8<-- [end:pooled-summary] -->')
    if not start or not end:
        raise ValueError('missing benchmark summary section in README')
    assets = package / 'docs' / 'assets' / 'benchmarks'
    assets.mkdir(parents=True, exist_ok=True)
    for label, source in (('latency', latency), ('saturated', saturated)):
        if source is None or source.directory == directory:
            for name, suffix in (('samples', 'jsonl'), ('manifest', 'json')):
                (assets / f'{name}-{label}.{suffix}').unlink(missing_ok=True)
    shutil.copyfile(stats, assets / stats.name)
    for name in ('samples.jsonl', 'manifest.json'):
        shutil.copyfile(directory / name, assets / name)
        if latency and latency.directory != directory:
            stem, suffix = name.split('.')
            shutil.copyfile(
                latency.directory / name, assets / f'{stem}-latency.{suffix}'
            )
        if saturated:
            stem, suffix = name.split('.')
            shutil.copyfile(
                saturated.directory / name, assets / f'{stem}-saturated.{suffix}'
            )
    target = ' '.join(environment['server'].split()[:2]).split('.')[0]
    proxy = json.loads((service[1][0] / 'manifest.json').read_text())['route'][
        'version'
    ]
    service_cases = []
    for folder, case in service:
        for filename in ('manifest.json', 'samples.jsonl'):
            stem, suffix = filename.split('.')
            shutil.copyfile(folder / filename, assets / f'{stem}-{case.key}.{suffix}')
        service_cases.append(case)
    service_text = (
        '\n'.join([
            '## Inventory reservations {#deployments}',
            '',
            f"Time to commit 128 inventory reservations on local {target}. Sixteen tasks share each driver's default pool. Each reservation updates stock and inserts a row in one transaction on logged tables. Lower times are better.",
            '',
            *_matrix('Deployment', service_cases),
            f'The second deployment uses {proxy} in transaction mode with named-statement tracking; Gres declares that capability with `auto_prepare=True`. {environment["proxy_placement"]} See [Workload notes](#workloads).',
            '',
        ])
        + '\n'
    )
    note = ''
    build = assets / 'build.json'
    if provenance:
        build.write_text(json.dumps(provenance, indent=2) + '\n', encoding='utf-8')
        note = '\nGres used the release profile with profile-guided optimization ([wheel and profile identities](assets/benchmarks/build.json)).\n'
    else:
        build.unlink(missing_ok=True)
    key = (
        '**Reading the charts.** Values are medians. Capped whiskers show 95% confidence intervals across process blocks; '
        'the latency chart instead shows the median and p95 of individual reads. A dagger (†) or a note of no clear difference means the paired runs did not resolve a difference.'
    )
    (package / 'bench' / 'published.md').write_text(
        f'{intro}\n\n{key}\n\n'
        + service_text
        + fragment.read_text(encoding='utf-8')
        + note,
        encoding='utf-8',
    )
    readme.write_text(f'{before}{start}\n  {headline}\n{end}{after}', encoding='utf-8')
