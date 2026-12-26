"""Render complete, balanced interface measurements for the Gres benchmark page."""

import argparse
from collections import defaultdict
from pathlib import Path
from statistics import median

from charts import LOWER_IS_BETTER, NAMES, ReadLatency, _interval, bars, latency_chart
from interface_workloads import ASYNC_DRIVERS, FETCH_REPEAT, FETCH_ROWS, SYNC_DRIVERS
from interfaces import orders, percentile, read_collection

LABELS = {**NAMES, 'psycopg2': 'psycopg2', 'pg8000': 'pg8000', 'psqlpy': 'PSQLPy'}
DRIVERS = {d: LABELS[d.removesuffix('-sync')] for d in (*ASYNC_DRIVERS, *SYNC_DRIVERS)}
WORK = {
    'lookup-latency': 128,
    'pool': 256,
    'fetch-tuple': FETCH_REPEAT * FETCH_ROWS,
    'fetch-dataclass': FETCH_REPEAT * FETCH_ROWS,
    'row-copy': 8192,
    'sa-lookup': 128,
}


def paired(first, second):
    return f'<div class="bench-pair">{first}{second}</div>'


def section(data, drivers):
    reads = data['lookup-latency']

    def quantile(q):
        return {
            d: [percentile(s['read_latency_ns'], q) / 1000 for s in reads[d]]
            for d in drivers
        }

    latency = ReadLatency(
        quantile(50), quantile(95), WORK['lookup-latency'] * 3, len(reads[drivers[0]])
    )

    def measurements(case):
        def measure(sample):
            ms = median(sample['elapsed_ns']) / 1e6
            return sample['items'] * 1000 / ms if case == 'pool' else ms

        return {
            DRIVERS[d]: [measure(s) for s in data[case][d]]
            for d in drivers
            if d in data[case]
        }

    return '\n\n'.join((
        paired(
            bars('Pooled queries per second', measurements('pool')),
            latency_chart(latency, DRIVERS),
        ),
        formats(measurements('fetch-tuple'), measurements('fetch-dataclass')),
        paired(
            timings('Binary COPY of 8,192 rows', measurements('row-copy')),
            timings('128 SQLAlchemy lookups', measurements('sa-lookup')),
        ),
    ))


def formats(tuples, records):
    # Equal-width columns and a common zero make lengths comparable across formats.
    ceiling = max(
        median(samples) for series in (tuples, records) for samples in series.values()
    )

    def cell(samples):
        low, high = _interval(samples)
        ms = median(samples)
        return (
            f'<td>{ms:.1f}&nbsp;ms <span>({low:.1f}&ndash;{high:.1f})</span>'
            f'<i aria-hidden="true" style="width:{100 * ms / ceiling:.3f}%"></i></td>'
        )

    rows = ''.join(
        f'<tr><th scope="row">{driver}</th>{cell(values)}{cell(records[driver])}</tr>'
        for driver, values in tuples.items()
    )
    return (
        '<figure class="bench-formats">'
        f'<figcaption>Reading {WORK["fetch-tuple"]:,} rows '
        f'{LOWER_IS_BETTER}</figcaption>'
        '<table class="bench-values"><thead><tr><th>Driver</th><th>Tuples</th>'
        f'<th>Dataclasses</th></tr></thead><tbody>{rows}</tbody></table></figure>'
    )


def timings(caption, values):
    intervals = {name: _interval(samples) for name, samples in values.items()}
    ceiling = max(high for _, high in intervals.values())
    rows = []
    for name, samples in values.items():
        low, high = intervals[name]
        ms = median(samples)
        rows.append(
            f'<li><span>{name}</span> <span class="bench-range" aria-hidden="true">'
            f'<i style="left:{100 * low / ceiling:.3f}%;width:{100 * (high - low) / ceiling:.3f}%"></i>'
            f'<b style="left:{100 * ms / ceiling:.3f}%"></b></span> <b>{ms:.2f}&nbsp;ms</b></li>'
        )
    return (
        f'<figure class="bench-rate"><figcaption>{caption} '
        f'{LOWER_IS_BETTER}</figcaption>'
        f'<ul>{"".join(rows)}</ul></figure>'
    )


def render(directory):
    manifest, samples = read_collection(directory)
    for case, items in WORK.items():
        plan = manifest['cases'].get(case)
        if (
            not plan
            or plan['items'] != items
            or plan['blocks'] % len(orders(plan['drivers']))
        ):
            raise ValueError(
                f'expected complete driver rotations for {case} ({items} items)'
            )
    data = defaultdict(lambda: defaultdict(list))
    versions = {}
    for sample in samples:
        driver = sample['driver']
        versions[DRIVERS[driver]] = sample['version']
        data[sample['label']][driver].append(sample)
    # Reject degraded runs on this local reference machine, regardless of Gres's time.
    for driver in ('asyncpg', 'psycopg'):
        reads = data['lookup-latency'][driver]
        batch = median(median(s['elapsed_ns']) for s in reads) / 1e6
        p50 = median(median(s['read_latency_ns']) for s in reads) / 1e3
        if batch > 11.25 or p50 > 80:
            raise ValueError(
                f'{driver} reference lookup outside budget: {batch:.2f} ms, {p50:.1f} µs'
            )
    sa_versions = {s['sqlalchemy'] for s in samples if s['case'] == 'sa-lookup'}
    (sqlalchemy,) = sa_versions
    packages = ', '.join(f'{name} {versions[name]}' for name in LABELS.values())
    server = manifest['server'].split(' on ')[0]
    return '\n\n'.join((
        '## Async {#async}',
        section(data, ASYNC_DRIVERS),
        '## Sync {#sync}',
        section(data, SYNC_DRIVERS),
        '## What the numbers mean {#measurement-method}',
        f'{packages} and SQLAlchemy {sqlalchemy} on Python {manifest["python"].split()[0]}, using a local {server} database over a Unix socket.',
    ))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    parser.add_argument(
        '--output', type=Path, help='Write only after the collection passes validation'
    )
    args = parser.parse_args()
    comparison = render(args.directory)
    if args.output is None:
        print(comparison)
    else:
        args.output.write_text(comparison + '\n', encoding='utf-8')
