#!/usr/bin/env python3
"""Compare cumulative RJAI compiler telemetry at an aligned boundary and at exit."""

import argparse
import json
from collections import Counter
from pathlib import Path

SCHEMA = 'jai.compiler.telemetry.v1'


def load_report(path):
    with path.open(encoding='utf-8') as source:
        report = json.load(source)
    if report.get('schema') != SCHEMA or not report.get('instrumented'):
        raise ValueError(f'{path}: expected an instrumented {SCHEMA} report')
    return report


def indexed_milestones(report):
    occurrences = Counter()
    for index, point in enumerate(report.get('milestones', []), start=1):
        identity = tuple(sorted(point['name'].items()))
        occurrences[identity] += 1
        yield (identity, occurrences[identity]), (index, point)


def last_common(baseline, candidate):
    """Use the latest candidate point also reached in the baseline."""
    earlier = dict(indexed_milestones(baseline))
    return next(
        (
            (key, earlier[key], right)
            for key, right in reversed(list(indexed_milestones(candidate)))
            if key in earlier
        ),
        None,
    )


def ranked_deltas(before, after, top):
    rows = []
    for name in before.keys() | after.keys():
        left, right = before.get(name, 0), after.get(name, 0)
        if left != right:
            rows.append((name, left, right, right - left))
    rows.sort(key=lambda row: (-abs(row[3]), row[0]))
    return rows[:top]


def print_cut(label, before, after, top):
    print(label)
    left, right = before.get('owners', {}), after.get('owners', {})
    owner_rows = [*left.values(), *right.values()]
    time_key = (
        'self_cpu_ns'
        if owner_rows and all(row.get('self_cpu_ns') is not None for row in owner_rows)
        else 'self_wall_ns'
    )
    print(f'  Owners by {time_key} delta (baseline -> candidate, change; calls change)')
    times = [
        {name: row[time_key] for name, row in owners.items()}
        for owners in (left, right)
    ]
    rows = ranked_deltas(*times, top)
    for name, old, new, delta in rows:
        calls = right.get(name, {}).get('calls', 0) - left.get(name, {}).get('calls', 0)
        print(
            f'    {name:<35} {old:>15,} -> {new:>15,}  {delta:>+15,}; calls {calls:+,}'
        )
    if not rows:
        print('    (no changes)')
    print('  Counters by delta (baseline -> candidate, change)')
    counters = [
        {
            f'{kind}.{name}': value
            for kind in ('work', 'metrics')
            for name, value in point.get(kind, {}).items()
        }
        for point in (before, after)
    ]
    rows = ranked_deltas(*counters, top)
    for name, old, new, delta in rows:
        print(f'    {name:<44} {old:>12,} -> {new:>12,}  {delta:>+12,}')
    if not rows:
        print('    (no changes)')


def end(report):
    return {**report.get('owner_summary', {}), 'metrics': report.get('metrics', {})}


def positive_int(value):
    value = int(value)
    if value <= 0:
        raise argparse.ArgumentTypeError('must be positive')
    return value


def main():
    parser = argparse.ArgumentParser(
        description=__doc__,
        epilog=(
            'The last common milestone is the latest one in the candidate that also occurs '
            'in the baseline; repeated names match by occurrence. Older reports without '
            'milestones can still be compared at command end.'
        ),
    )
    parser.add_argument(
        'baseline', type=Path, help='baseline RJAI_TELEMETRY_JSON report'
    )
    parser.add_argument(
        'candidate', type=Path, help='candidate RJAI_TELEMETRY_JSON report'
    )
    parser.add_argument(
        '--top', type=positive_int, default=15, help='rows per ranking (default: 15)'
    )
    args = parser.parse_args()
    try:
        baseline, candidate = load_report(args.baseline), load_report(args.candidate)
        common = last_common(baseline, candidate)
        if common is None:
            print('No common milestone; command totals may cover different work.')
        else:
            (_, occurrence), (left_index, left), (right_index, right) = common
            print_cut(
                f'Last common milestone: {json.dumps(right["name"], sort_keys=True)} '
                f'(occurrence {occurrence}; baseline #{left_index}, candidate #{right_index})',
                left,
                right,
                args.top,
            )
        print_cut('Command end', end(baseline), end(candidate), args.top)
    except (OSError, ValueError, TypeError, KeyError, AttributeError) as error:
        parser.error(str(error))


if __name__ == '__main__':
    main()
