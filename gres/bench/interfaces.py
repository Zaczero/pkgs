"""Compare synchronous and asynchronous interfaces on one server: collect, then report.

Run each driver in a fresh process, checking its result, server and work count.
Use comparison.py for the published report, or report here for per-arm diagnostics.
"""

import argparse
import json
import os
import statistics
import subprocess
import sys
from collections import defaultdict, deque
from pathlib import Path
from tempfile import TemporaryDirectory

from interface_workloads import ALL_DRIVERS, CASES, SHARED_CASES
from workloads import DRIVERS, file_sha256

HERE = Path(__file__).parent


def orders(drivers):
    """Williams design: each driver takes every position and follows every other equally."""
    n = len(drivers)
    first = [0]
    first.extend((i + 1) // 2 if i % 2 else n - i // 2 for i in range(1, n))
    square = [[drivers[(x + shift) % n] for x in first] for shift in range(n)]
    if n % 2 and n > 1:
        square += [row[::-1] for row in square]
    return square


def command(driver, case):
    if driver in DRIVERS and case in SHARED_CASES:
        return [sys.executable, str(HERE / 'workloads.py'), driver, case]
    return [sys.executable, str(HERE / 'interface_workloads.py'), driver, case]


def variants(cases, threads):
    for case in cases:
        if case.startswith('pool-scale'):
            yield from ((case, n) for n in threads)
        else:
            yield case, None


def collect(directory, cases, threads, blocks, environment):
    for name in ('PGHOST', 'PGPORT', 'PGDATABASE', 'PGUSER'):
        if not environment.get(name):
            raise ValueError(f'set {name} for the disposable benchmark database')
    if (blocks is not None and blocks < 1) or any(t < 1 for t in threads):
        raise ValueError('block and thread counts must be positive')
    if len(set(cases)) != len(cases) or len(set(threads)) != len(threads):
        raise ValueError('duplicate case or thread count')
    directory.mkdir(parents=True, exist_ok=False)
    manifest = {
        'argv': sys.argv,
        'client_cpus': sorted(os.sched_getaffinity(0)),
        'cgroup': Path('/proc/self/cgroup').read_text().strip(),
        'python': sys.version,
        'sources': {p.name: file_sha256(p) for p in HERE.glob('*.py')},
        'cases': {},
    }
    with (directory / 'samples.jsonl').open('x') as output:
        for case, thread_count in variants(cases, threads):
            drivers = list(CASES[case])
            schedule = orders(drivers)
            count = blocks or len(schedule)
            label = case if thread_count is None else f'{case}/threads={thread_count}'
            plan = {'case': case, 'drivers': drivers, 'blocks': count}
            manifest['cases'][label] = plan
            env = dict(environment)
            if thread_count is not None:
                env['BENCH_THREADS'] = str(thread_count)
            for block in range(count):
                for driver in schedule[block % len(schedule)]:
                    print(
                        f'{label}: block {block + 1}/{count}, {driver}',
                        file=sys.stderr,
                        flush=True,
                    )
                    result = subprocess.run(
                        command(driver, case),
                        env=env,
                        capture_output=True,
                        check=False,
                        timeout=600,
                    )
                    if result.returncode:
                        sys.stderr.write(result.stderr.decode())
                        raise subprocess.CalledProcessError(
                            result.returncode, result.args
                        )
                    data = json.loads(result.stdout)
                    if (data['case'], data['driver']) != (case, driver):
                        raise ValueError(f'wrong worker result: {case}, {driver}')
                    data.update(label=label, block=block, load=os.getloadavg()[0])
                    plan.setdefault('items', data['items'])
                    for field in ('server', 'server_started', 'port', 'gil'):
                        manifest.setdefault(field, data[field])
                    check_sample(manifest, data)
                    print(json.dumps(data), file=output, flush=True)
    # A missing manifest marks an incomplete collection; partial samples survive.
    (directory / 'manifest.json').write_text(json.dumps(manifest, indent=2))


def check_sample(manifest, sample):
    plan = manifest['cases'][sample['label']]
    for field in ('server', 'server_started', 'port', 'python', 'gil'):
        if sample[field] != manifest[field]:
            raise ValueError(
                f'inconsistent {field}: {sample[field]} != {manifest[field]}'
            )
    if (
        sample['case'] != plan['case']
        or sample['items'] != plan['items']
        or sample['items'] < 1
    ):
        raise ValueError(f'unmatched work: {sample["driver"]} {sample["label"]}')
    timings = {'elapsed_ns': 3}
    if sample['case'] == 'lookup-latency':
        timings['read_latency_ns'] = 3 * plan['items']
    for field, count in timings.items():
        values = sample.get(field, ())
        if len(values) != count or any(type(t) is not int or t <= 0 for t in values):
            raise ValueError(f'expected {count} positive {field} measurements')


def read_collection(directory):
    """Load complete blocks of matched work for both report formats."""
    manifest = json.loads((directory / 'manifest.json').read_text())
    expected = deque()
    for label, plan in manifest['cases'].items():
        if plan['blocks'] < 1 or tuple(plan['drivers']) != CASES[plan['case']]:
            raise ValueError(f'invalid collection plan for {label}')
        schedule = orders(plan['drivers'])
        for block in range(plan['blocks']):
            expected.extend((label, block, d) for d in schedule[block % len(schedule)])
    samples = []
    identities = {}
    for line in (directory / 'samples.jsonl').read_text().splitlines():
        data = json.loads(line)
        driver = data['driver']
        key = data['label'], data['block'], driver
        if not expected or expected.popleft() != key:
            raise ValueError(f'unexpected or reordered sample: {key}')
        check_sample(manifest, data)
        identity = (
            data['version'],
            data['module'],
            data['module_sha256' if driver == 'pg8000-sync' else 'native_sha256'],
        )
        if identity != identities.setdefault(driver.removesuffix('-sync'), identity):
            raise ValueError(f'inconsistent driver: {driver}')
        samples.append(data)
    if expected or not samples:
        raise ValueError(f'incomplete collection: missing {len(expected)} samples')
    return manifest, samples


def percentile(values, q):
    return statistics.quantiles(values, n=100, method='inclusive')[q - 1]


def report(directory):
    """Each block is one process; summarize its median sample, then the blocks."""
    _, samples = read_collection(directory)
    cases = defaultdict(lambda: defaultdict(list))
    for sample in samples:
        cases[sample['label']][sample['driver']].append(sample)
    for label, drivers in cases.items():
        print(f'\n### {label}')
        first = next(iter(drivers.values()))[0]
        print(
            f'items per sample: {first["items"]}; blocks: {len(next(iter(drivers.values())))}'
        )
        print('| driver | median ms | min-max ms | us/item | vs gres same style |')
        print('| --- | ---: | ---: | ---: | ---: |')
        medians = {
            d: statistics.median(statistics.median(s['elapsed_ns']) for s in records)
            / 1e6
            for d, records in drivers.items()
        }
        for driver in ALL_DRIVERS:
            if driver not in drivers:
                continue
            values = [statistics.median(s['elapsed_ns']) / 1e6 for s in drivers[driver]]
            base = medians.get('gres-sync' if driver.endswith('-sync') else 'gres')
            ratio = f'{medians[driver] / base:.2f}x' if base else '-'
            print(
                f'| {driver} | {medians[driver]:.3f} | {min(values):.3f}-{max(values):.3f} '
                f'| {medians[driver] * 1000 / drivers[driver][0]["items"]:.3f} | {ratio} |'
            )
        if all('read_latency_ns' in s for r in drivers.values() for s in r):
            print('\n| driver | p50 us (range) | p95 us | p99 us | max us |')
            print('| --- | ---: | ---: | ---: | ---: |')
            for driver, records in drivers.items():
                p = {
                    q: [percentile(s['read_latency_ns'], q) / 1000 for s in records]
                    for q in (50, 95, 99)
                }
                peak = max(max(s['read_latency_ns']) for s in records) / 1000
                print(
                    f'| {driver} | {statistics.median(p[50]):.1f} ({min(p[50]):.1f}-{max(p[50]):.1f}) '
                    f'| {statistics.median(p[95]):.1f} | {statistics.median(p[99]):.1f} | {peak:.0f} |'
                )
    loads = [s['load'] for s in samples]
    print(f'\nhost load average during collection: {min(loads):.1f}-{max(loads):.1f}')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    run = sub.add_parser(
        'collect', help='Measure installed drivers and save raw timings'
    )
    run.add_argument('directory', type=Path, help='New output directory')
    run.add_argument(
        '--local',
        action='store_true',
        help='Start a private PostgreSQL server for this collection instead of using PG* settings',
    )
    run.add_argument(
        '--case',
        action='append',
        choices=tuple(CASES),
        help='default: all but pool-scale',
    )
    run.add_argument(
        '--threads',
        type=int,
        nargs='+',
        default=[1, 4, 16],
        help='pool-scale thread counts',
    )
    run.add_argument('--blocks', type=int, help='default: one complete Williams design')
    sub.add_parser('report', help='Print Markdown tables').add_argument(
        'directory', type=Path
    )
    args = parser.parse_args()
    if args.command == 'collect':
        cases = args.case or [c for c in CASES if not c.startswith('pool-scale')]
        if args.local:
            # Start the server inside the same reservation as the measured clients.
            from pgo.database import client_env, server

            with (
                TemporaryDirectory() as tmp,
                server(Path(tmp) / 's', postgis=False) as socket,
            ):
                collect(
                    args.directory, cases, args.threads, args.blocks, client_env(socket)
                )
        else:
            collect(args.directory, cases, args.threads, args.blocks, os.environ)
    else:
        report(args.directory)


if __name__ == '__main__':
    main()
