"""Render cross-server charts and tables from measured presentation data."""

from __future__ import annotations

import math
import textwrap
from typing import TYPE_CHECKING, Any

import matplotlib as mpl
from benchroom.plot import PALETTE, save, theme
from matplotlib.figure import Figure

if TYPE_CHECKING:
    from pathlib import Path

SERVER_COLORS = {
    'h2corn': PALETTE['blue'],
    'gunicorn': PALETTE['green'],
    'hypercorn': PALETTE['red'],
    'uvicorn': PALETTE['gold'],
    'grpcio': PALETTE['green'],
    'grpclib': PALETTE['gold'],
}
SERVER_MARKERS = {
    'h2corn': 'o',
    'gunicorn': 's',
    'hypercorn': 'D',
    'uvicorn': '^',
    'grpcio': 's',
    'grpclib': '^',
}
SERVER_LINESTYLES = {
    'h2corn': '-',
    'gunicorn': ':',
    'hypercorn': '-.',
    'uvicorn': '--',
    'grpcio': ':',
    'grpclib': '--',
}


def format_rate(value: float) -> str:
    return f'{value:,.0f}' if value >= 100 else f'{value:.2f}'


def alt_text(
    title: str,
    results: dict[str, Any],
    unit: str,
    failures: dict[str, Any] | None = None,
    labels: dict[str, str] | None = None,
) -> str:
    ordered = sorted(results.items(), key=lambda item: item[1]['rps'], reverse=True)
    parts = [
        f'{(labels or {}).get(name, name)} {format_rate(result["rps"])} {unit}'
        + (
            f' p99 {result["latency_percentiles"]["p99"] * 1000:.1f}ms'
            if 'p99' in result['latency_percentiles']
            else ''
        )
        + (
            f' peak memory (PSS) {result["peak_memory_bytes"] / 1e6:.1f} MB'
            if 'peak_memory_bytes' in result
            else ''
        )
        for name, result in ordered
    ]
    parts.extend(
        f'{(labels or {}).get(name, name)}: failed' for name in (failures or {})
    )
    return f'{title}. ' + ', '.join(parts) + '.'


def render_accessible_results(record: dict[str, Any]) -> str:
    """Render compact results with throughput classifications."""
    results = record['aggregate']
    failures = record.get('failures', {})
    websocket = record['type'] == 'ws'
    rpc = record.get('benchmark_family') == 'grpc'
    message_rate = rpc and record['rate_unit'] == 'messages/s'
    duration = 'session' if websocket else 'latency'
    headers = [
        'Server',
        (
            f'Median {record["rate_unit"]}'
            if rpc
            else record.get('rate_unit', 'Sessions/s' if websocket else 'Requests/s')
        ),
        'Blocks',
        *(['Median complete RPC/s'] if message_rate else []),
        *(['Median completed RPCs/trial'] if rpc else []),
        f'p50 {duration} (ms)',
        f'p99 {duration} (ms)',
        'PSS (MB)',
        'Throughput vs ' + record.get('reference_label', 'h2corn'),
    ]
    rows = [
        '| ' + ' | '.join(headers) + ' |',
        '| ' + ' | '.join('---' for _ in headers) + ' |',
    ]
    contrasts = record.get('paired_contrasts', {})
    names = record.get('requested_servers', list(results))
    for name in names:
        if name not in results:
            status = (
                'failed'
                if name in failures
                else 'not selected'
                if name in record.get('not_selected', {})
                else 'unsupported'
            )
            rows.append(
                '| ' + ' | '.join([name, status, *(['-'] * (len(headers) - 2))]) + ' |'
            )
            continue
        result = results[name]
        comparison = '-'
        if name in contrasts:
            contrast = contrasts[name]
            comparison = contrast['decision']
            if contrast.get('decision_reason'):
                comparison += f' ({contrast["decision_reason"]})'
        percentiles = result['latency_percentiles']
        cells = [
            record.get('stack_labels', {}).get(name, name),
            format_rate(result['rps']),
            str(len(result['rps_samples'])),
            *([format_rate(result['rpc_rate'])] if message_rate else []),
            *([f'{result["completed"]:,.1f}'.removesuffix('.0')] if rpc else []),
            *(
                f'{percentiles[key] * 1000:,.3f}' if key in percentiles else '-'
                for key in ('p50', 'p99')
            ),
            f'{result["peak_memory_bytes"] / 1e6:,.1f}',
            comparison,
        ]
        rows.append('| ' + ' | '.join(cells) + ' |')
    if record.get('look_history'):
        rows.extend(['', f'Collection: {record["stopped"]}.'])
    return '\n'.join(rows) + '\n'


def plot_variants(path: Path) -> tuple[Path, ...]:
    """Paths in wide light, wide dark, narrow light, narrow dark order."""
    return tuple(
        path.with_stem(path.stem + suffix)
        for suffix in ('', '-dark', '-narrow', '-narrow-dark')
    )


def plot_results(record: dict[str, Any], path: Path) -> tuple[Path, ...]:
    """Render wide and narrow, light and dark variants of one scenario."""
    plots = plot_variants(path)
    styles = ((False, False), (False, True), (True, False), (True, True))
    for destination, (narrow, dark) in zip(plots, styles, strict=True):
        with theme(dark=dark):
            _plot_results(record, destination, dark=dark, narrow=narrow)
    return plots


def _plot_results(
    record: dict[str, Any], path: Path, *, dark: bool, narrow: bool
) -> None:
    results = record['aggregate']
    title = record['scenario']
    websocket = record['type'] == 'ws'
    failures = record.get('failures', {})
    figure = Figure(
        figsize=(5.2, 8.4) if narrow else (10.5, 5.6),
        layout='constrained',
    )
    axes = figure.subplots(2 if narrow else 1, 1 if narrow else 2)
    figure.suptitle(
        textwrap.fill(title, width=44) if narrow else title,
        fontsize=15 if narrow else 17,
        fontweight='bold',
    )

    names = sorted(
        record.get('requested_servers', [*results, *failures]),
        key=lambda name: list(SERVER_COLORS).index(name),
    )
    labels = [record.get('stack_labels', {}).get(name, name) for name in names]
    rates = [results[name]['rps'] if name in results else math.nan for name in names]
    colors = [SERVER_COLORS[name][dark] for name in names]
    foreground = mpl.rcParams['text.color']

    throughput = axes[0]
    bars = throughput.bar(
        [label.replace(' / ', ' /\n') for label in labels], rates, color=colors
    )
    throughput.set_xlim(-0.6, len(names) - 0.4)
    for bar, name in zip(bars, names, strict=True):
        if name not in results:
            throughput.text(
                bar.get_x() + bar.get_width() / 2,
                0.05,
                'failed'
                if name in failures
                else 'not selected'
                if name in record.get('not_selected', {})
                else 'unsupported',
                ha='center',
                va='bottom',
                transform=throughput.get_xaxis_transform(),
                fontsize=9,
            )
            continue
        low, high = results[name]['rps_range']
        median = results[name]['rps']
        if high > low:
            throughput.errorbar(
                bar.get_x() + bar.get_width() / 2,
                median,
                yerr=[[median - low], [high - median]],
                fmt='none',
                color=foreground,
                capsize=4,
            )
        samples = results[name]['rps_samples']
        throughput.scatter(
            [
                bar.get_x()
                + bar.get_width() / 2
                + (index - (len(samples) - 1) / 2) * 0.045
                for index in range(len(samples))
            ],
            samples,
            s=20,
            facecolors='#111923' if dark else '#ffffff',
            edgecolors=foreground,
            linewidths=0.8,
            zorder=3,
        )
    unit = record.get('rate_unit', 'sessions/s' if websocket else 'requests/s')
    throughput.set_title('Throughput · higher is better')
    throughput.set_ylabel(unit)
    throughput.margins(y=0.24)
    for bar, name in zip(bars, names, strict=True):
        if name not in results:
            continue
        _, high = results[name]['rps_range']
        result = results[name]
        value = result['rps']
        center = bar.get_x() + bar.get_width() / 2
        top = max(value, high)
        throughput.annotate(
            format_rate(value),
            (center, top),
            xytext=(0, 17),
            textcoords='offset points',
            ha='center',
            va='bottom',
            fontsize=10,
        )
        throughput.annotate(
            f'{result["peak_memory_bytes"] / 1e6:.1f} MB PSS',
            (center, top),
            xytext=(0, 4),
            textcoords='offset points',
            ha='center',
            va='bottom',
            fontsize=8,
            alpha=0.85,
        )

    latency = axes[1]
    plotted = False
    for name, label in zip(names, labels, strict=True):
        if name not in results:
            continue
        percentiles = results[name]['latency_percentiles']
        if not percentiles:
            continue
        points = sorted(
            percentiles.items(), key=lambda item: float(item[0].removeprefix('p'))
        )
        latency.plot(
            [float(key.removeprefix('p')) for key, _ in points],
            [value * 1000 for _, value in points],
            color=SERVER_COLORS[name][dark],
            linestyle=SERVER_LINESTYLES.get(name, '-'),
            marker=SERVER_MARKERS.get(name, 'o'),
            label=label,
            linewidth=2,
            markersize=6,
            markeredgewidth=0,
        )
        plotted = True
    if plotted:
        latency.set_title(
            ('Session duration' if websocket else 'Latency')
            + ' percentiles · lower is better'
        )
        latency.set_xlabel('Percentile')
        latency.set_ylabel('Latency (ms)')
        latency.legend()
        latency.grid(True)
    else:
        latency.set_title('Latency data unavailable')

    sampling = (
        f'\nSampling: {record["duration"]} load · {record["warmup_duration"]} warmup · '
        f'{record["planned_trials"]} production blocks · calibration excluded'
    )
    if record.get('look_history'):
        sampling += f' · {record["stopped"]}'
    calibration_note = (
        ' · calibration-limited; comparisons inconclusive'
        if record.get('calibration_limited')
        else ''
    )
    footer = (
        'Bars: median rate · Dots: fresh-start production blocks · Whiskers: observed range'
        + sampling
        + calibration_note
        + (
            '\nLatency: median trial histogram bounds (1% buckets)'
            if record.get('benchmark_family') == 'grpc'
            else '\nLatency: median trial percentiles'
        )
        + ' · PSS: maximum of initial, 1s periodic, and final samples; decimal MB\n'
        + textwrap.fill(record.get('workload', ''), width=55 if narrow else 110)
    )
    if narrow:
        footer = '\n'.join(
            textwrap.fill(line, width=55) for line in footer.splitlines()
        )
    figure.supxlabel(footer, fontsize=9)
    save(figure, path)
