"""Select only the data the documentation charts and tables display."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pathlib import Path

README_PLOT = 'benchmark_http_1_get_1_worker-loopback'


def _scalars(source: dict[str, Any], keys: str) -> dict[str, Any]:
    return {key: source[key] for key in keys.split() if key in source}


def scenario_results(record: dict[str, Any]) -> dict[str, Any]:
    """Retain plot points, displayed summaries and labels, not trial records."""
    result = _scalars(
        record,
        'scenario type requested_servers stack_labels rate_unit reference_label '
        'benchmark_family duration warmup_duration planned_trials workload '
        'calibration_limited',
    )
    if record.get('look_history'):
        result.update(look_history=True, stopped=record['stopped'])
    for key in ('failures', 'not_selected'):
        if names := record.get(key):
            result[key] = dict.fromkeys(names, True)
    columns = 'rps rps_samples rps_range latency_percentiles peak_memory_bytes'
    if record.get('benchmark_family') == 'grpc':
        columns += ' completed'
        if record['rate_unit'] == 'messages/s':
            columns += ' rpc_rate'
    result['aggregate'] = {
        name: _scalars(values, columns) for name, values in record['aggregate'].items()
    }
    if contrasts := record.get('paired_contrasts'):
        result['paired_contrasts'] = {
            name: _scalars(contrast, 'decision decision_reason')
            for name, contrast in contrasts.items()
        }
    return result


def write_publication(
    families: dict[str, dict[str, dict[str, Any]]], target: Path
) -> None:
    """Write one complete HTTP and gRPC comparison, ordered by public anchors."""
    if set(families) != {'http', 'grpc'} or not all(families.values()):
        raise ValueError('publication requires HTTP and gRPC results')
    result = {}
    for family, records in families.items():
        first = records[min(records)]
        environment = {
            'system_summary': first['system_summary'],
            'package_versions': {
                name: version
                for name, version in first['package_versions'].items()
                if version is not None
            },
        }
        result[family] = {
            'environment': environment,
            'scenarios': {
                name: scenario_results(record)
                for name, record in sorted(records.items())
            },
        }
    target.write_text(
        json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False) + '\n',
        encoding='utf-8',
    )
