"""Render scaling figures from the benchmark page's published measurements."""

from __future__ import annotations

import json
import math
import sys
from collections import Counter
from pathlib import Path

import matplotlib as mpl
from matplotlib.ticker import FuncFormatter, NullLocator

mpl.use('Agg')
import matplotlib.pyplot as plt

_ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(_ROOT / 'tools'), str(Path(__file__).resolve().parent)]
from _gatelib import prepend_tools_import_paths

prepend_tools_import_paths()

from benchmark_inputs import published_manifest
from benchroom.plot import save

sys.path.insert(0, str(_ROOT / 'benches' / 'support'))
from summarize_bench import (
    DOMAIN_ORDER,
    PRACTICAL_EQUIVALENCE_MARGIN,
    _build_rows,
    _humanize_seconds,
    _load_all_blocks,
    _parse_public_operations,
    load_run_artifacts,
    scaling_unit_label,
    validate_exact_paired_matrix,
)

_LIGHT_THEME = {
    'fg': '#1e293b',
    'muted': '#64748b',
    'grid': '#e2e8f0',
    'spine': '#cbd5e1',
    'halo': '#ffffff',
    'gometry': '#0f766e',
    'competitor': '#64748b',
}

_DARK_THEME = {
    'fg': '#e2e8f0',
    'muted': '#94a3b8',
    'grid': '#334155',
    'spine': '#475569',
    'halo': '#1e2129',
    'gometry': '#2dd4bf',
    'competitor': '#94a3b8',
}


def _format_x_tick(value: float, unit: str) -> str:
    if unit == 'fraction':
        pct = value * 100
        return f'{pct:g}%'
    if value >= 1_000_000:
        scaled = value / 1_000_000
        return f'{scaled:.1f}M'.replace('.0M', 'M')
    if value >= 1_000:
        scaled = value / 1_000
        if scaled == int(scaled):
            return f'{int(scaled)}k'
        return f'{scaled:.1f}k'
    return f'{value:g}'


def _compact_seconds(seconds: float) -> str:
    if seconds >= 1.0:
        return f'{seconds:.2f} s'
    if seconds >= 1e-3:
        ms = seconds * 1e3
        return (
            f'{ms:.0f} ms'
            if ms >= 100
            else f'{ms:.1f} ms'
            if ms >= 10
            else f'{ms:.2f} ms'
        )
    if seconds >= 1e-6:
        us = seconds * 1e6
        return (
            f'{us:.0f} µs'
            if us >= 100
            else f'{us:.1f} µs'
            if us >= 10
            else f'{us:.2f} µs'
        )
    ns = seconds * 1e9
    return f'{ns:.0f} ns'


def _compact_tick_seconds(seconds: float) -> str:
    if seconds <= 0:
        return '0'
    if seconds >= 1.0:
        return f'{seconds:g} s'
    if seconds >= 1e-3:
        return f'{seconds * 1e3:g} ms'
    if seconds >= 1e-6:
        return f'{seconds * 1e6:g} µs'
    return f'{seconds * 1e9:g} ns'


def _linear_unit(max_seconds: float) -> tuple[float, str]:
    if max_seconds >= 1.0:
        return 1.0, 's'
    if max_seconds >= 1e-3:
        return 1e3, 'ms'
    if max_seconds >= 1e-6:
        return 1e6, 'µs'
    return 1e9, 'ns'


def _render_curve(
    selected: list,
    *,
    dark: bool,
) -> mpl.figure.Figure:
    palette = _DARK_THEME if dark else _LIGHT_THEME
    scaling = selected[0].meta.scaling
    competitor_label = selected[0].meta.competitor_label
    unit = scaling['unit']
    xlabel = scaling['dimension'].replace('-', ' ').capitalize()

    xs = [float(row.meta.scaling['point']) for row in selected]
    gm_med = [row.gometry.median for row in selected]
    gm_lo = [min(block.gometry_median for block in row.blocks) for row in selected]
    gm_hi = [max(block.gometry_median for block in row.blocks) for row in selected]
    cp_med = [row.competitor.median for row in selected]
    cp_lo = [min(block.competitor_median for block in row.blocks) for row in selected]
    cp_hi = [max(block.competitor_median for block in row.blocks) for row in selected]

    all_y = [*gm_lo, *gm_hi, *cp_lo, *cp_hi]
    y_min = min(all_y)
    y_max = max(all_y)
    use_log_y = y_min > 0 and (y_max / y_min) >= 12.0

    figure, ax = plt.subplots(figsize=(5.4, 3.2))
    figure.patch.set_alpha(0.0)
    ax.set_facecolor('none')

    # Multiplicative scaling series always read cleanly on a log X-axis.
    ax.set_xscale('log')
    if use_log_y:
        ax.set_yscale('log')

    # Subtle shaded min-max block envelopes replace noisy T-capped error bars.
    ax.fill_between(
        xs, cp_lo, cp_hi, color=palette['competitor'], alpha=0.11, linewidth=0, zorder=2
    )
    ax.fill_between(
        xs, gm_lo, gm_hi, color=palette['gometry'], alpha=0.16, linewidth=0, zorder=3
    )

    ax.plot(
        xs,
        cp_med,
        label=competitor_label,
        color=palette['competitor'],
        linestyle='--',
        linewidth=1.75,
        marker='s',
        markersize=5.2,
        markerfacecolor=palette['competitor'],
        markeredgecolor=palette['halo'],
        markeredgewidth=1.0,
        zorder=4,
    )
    ax.plot(
        xs,
        gm_med,
        label='gometry',
        color=palette['gometry'],
        linestyle='-',
        linewidth=2.4,
        marker='o',
        markersize=6.2,
        markerfacecolor=palette['gometry'],
        markeredgecolor=palette['halo'],
        markeredgewidth=1.2,
        zorder=5,
    )

    # X-axis formatting: exact measured ticks, compact labels, extra right room for callouts.
    ax.set_xticks(xs)
    ax.xaxis.set_minor_locator(NullLocator())
    ax.xaxis.set_major_formatter(
        FuncFormatter(lambda value, _pos: _format_x_tick(value, unit))
    )
    log_span = math.log10(xs[-1]) - math.log10(xs[0])
    x_left = 10 ** (math.log10(xs[0]) - 0.08 * log_span)
    x_right = 10 ** (math.log10(xs[-1]) + 0.34 * log_span)
    ax.set_xlim(x_left, x_right)

    # Y-axis formatting: log scale with clean powers of 10, or unified-unit linear from 0.
    if use_log_y:
        ax.set_ylabel(
            'Call time (log scale)', color=palette['muted'], fontsize=9.5, labelpad=6
        )
        ax.yaxis.set_minor_locator(NullLocator())
        ax.yaxis.set_major_formatter(
            FuncFormatter(lambda value, _pos: _compact_tick_seconds(value))
        )
        log_y_lo = math.log10(y_min)
        log_y_hi = math.log10(y_max)
        pad = max(0.18, 0.12 * (log_y_hi - log_y_lo))
        ax.set_ylim(10 ** (log_y_lo - pad), 10 ** (log_y_hi + pad))
    else:
        scale, y_unit = _linear_unit(y_max)
        ax.set_ylabel(
            f'Call time ({y_unit})', color=palette['muted'], fontsize=9.5, labelpad=6
        )
        ax.yaxis.set_major_formatter(
            FuncFormatter(
                lambda value, _pos: '0' if value == 0 else f'{value * scale:g}'
            )
        )
        ax.set_ylim(0, y_max * 1.18)

    ax.set_xlabel(xlabel, color=palette['muted'], fontsize=9.5, labelpad=6)

    # Grid & spines: horizontal gridlines only, clean bottom baseline.
    ax.grid(axis='y', color=palette['grid'], linewidth=0.75, alpha=0.85, zorder=1)
    ax.grid(axis='x', visible=False)
    for side in ('top', 'right', 'left'):
        ax.spines[side].set_visible(False)
    ax.spines['bottom'].set_color(palette['spine'])
    ax.spines['bottom'].set_linewidth(0.9)

    ax.tick_params(
        axis='both',
        colors=palette['muted'],
        labelsize=9.0,
        length=0,
        pad=6,
    )
    ax.tick_params(axis='x', length=3, color=palette['spine'])

    # Direct endpoint annotations with collision avoidance in axes-fraction coordinates.
    last_x = xs[-1]
    gm_last = gm_med[-1]
    cp_last = cp_med[-1]
    # Label the plotted median durations. A ratio of these two medians is
    # not the paired speedup or its interval-based classification in the table.
    gm_tag = _compact_seconds(gm_last)
    cp_tag = _compact_seconds(cp_last)

    y_lo_lim, y_hi_lim = ax.get_ylim()
    if use_log_y:
        gm_frac = (math.log10(gm_last) - math.log10(y_lo_lim)) / (
            math.log10(y_hi_lim) - math.log10(y_lo_lim)
        )
        cp_frac = (math.log10(cp_last) - math.log10(y_lo_lim)) / (
            math.log10(y_hi_lim) - math.log10(y_lo_lim)
        )
    else:
        gm_frac = (gm_last - y_lo_lim) / (y_hi_lim - y_lo_lim)
        cp_frac = (cp_last - y_lo_lim) / (y_hi_lim - y_lo_lim)

    gm_offset_y = 0
    cp_offset_y = 0
    if abs(cp_frac - gm_frac) < 0.16:
        if gm_last <= cp_last:
            gm_offset_y = -11
            cp_offset_y = 11
        else:
            gm_offset_y = 11
            cp_offset_y = -11

    ax.annotate(
        cp_tag,
        xy=(last_x, cp_last),
        xytext=(8, cp_offset_y),
        textcoords='offset points',
        va='center',
        ha='left',
        fontsize=8.5,
        fontweight='normal',
        color=palette['competitor'],
    )
    ax.annotate(
        gm_tag,
        xy=(last_x, gm_last),
        xytext=(8, gm_offset_y),
        textcoords='offset points',
        va='center',
        ha='left',
        fontsize=8.5,
        fontweight='bold',
        color=palette['gometry'],
        linespacing=1.2,
    )

    # Clean inline legend above the plot area — never collides with curves.
    handles, labels = ax.get_legend_handles_labels()
    # Put gometry first in the legend.
    ax.legend(
        handles[::-1],
        labels[::-1],
        loc='lower left',
        bbox_to_anchor=(0.0, 1.03),
        ncol=2,
        frameon=False,
        fontsize=9.2,
        labelcolor=palette['fg'],
        handlelength=1.8,
        columnspacing=1.2,
        borderpad=0.0,
        borderaxespad=0.0,
    )

    figure.tight_layout(pad=0.6)
    return figure


def _index_takeaway(row):
    peer = row.meta.competitor_label
    count = row.meta.scaling['point']
    verdict = {
        'faster': f'gometry answered candidate queries faster than {peer}',
        'slower': f'{peer} answered candidate queries faster than gometry',
        'similar': f'gometry and {peer} had similar candidate-query times',
        'inconclusive': 'the candidate-query comparison was inconclusive',
    }[row.status]
    return (
        f'With {count:,} indexed polygons, **{verdict}**. '
        f'For a batch of 1,000 bounding-box queries, the median paired '
        f'{peer}/gometry time ratio was {row.ratio:.2f}\u00d7.'
    )


def _update_readme_takeaway(text):
    path = _ROOT / 'README.md'
    readme = path.read_text(encoding='utf-8')
    start = '<!-- benchmark-takeaway:start -->'
    end = '<!-- benchmark-takeaway:end -->'
    prefix, _, rest = readme.partition(start)
    _, separator, suffix = rest.partition(end)
    if not separator or start in rest or end in suffix:
        raise ValueError('README must have one benchmark takeaway block')
    updated = f'{prefix}{start}\n{text}\n{end}{suffix}'
    if updated != readme:
        path.write_text(updated, encoding='utf-8')


def on_pre_build(config, **_kwargs):
    manifest = published_manifest(_ROOT)
    payload = json.loads(manifest.read_text())
    artifacts = load_run_artifacts(payload, manifest)
    validate_exact_paired_matrix(payload, artifacts)
    rows = _build_rows(
        _parse_public_operations(payload['public_operations']),
        _load_all_blocks(artifacts),
        equivalence_margin=PRACTICAL_EQUIVALENCE_MARGIN,
        sampling=payload['sampling'],
    )
    classifications = Counter(row.status for row in rows)
    config.extra['_benchmark_home'] = (
        f'**gometry ran faster on {classifications["faster"]} of '
        f'{len(rows)} measured workloads** on one Linux host.'
    )
    config.extra['_benchmark_verdict'] = (
        f'**On this run ({len(rows)} workloads):** '
        f'gometry faster: {classifications["faster"]}; '
        f'slower: {classifications["slower"]}; '
        f'similar: {classifications["similar"]}; '
        f'inconclusive: {classifications["inconclusive"]}.'
    )
    by_curve = {}
    for row in rows:
        if row.meta.scaling is not None:
            by_curve.setdefault(row.meta.scaling['curve_id'], []).append(row)
    cards = ['<div class="benchmark-scaling-grid" markdown="1">', '']
    for curve, selected in sorted(
        by_curve.items(), key=lambda item: DOMAIN_ORDER.index(item[1][0].meta.domain)
    ):
        selected.sort(key=lambda row: row.meta.scaling['point'])
        unit = selected[0].meta.scaling['unit']
        label = selected[0].meta.label
        cards.extend((
            '<div class="benchmark-scaling-card" markdown="1">',
            '',
            f'### {label}',
            '',
            selected[0].meta.workload + '.',
            '',
        ))
        if selected[0].meta.domain == 'Spatial index':
            cards.extend((
                'Bounding-box candidates, without exact predicate refinement.',
                '',
            ))
        measurements = []
        for row in selected:
            point = row.meta.scaling['point']
            measurements.append(
                f'{point:g} {scaling_unit_label(unit, point)}: '
                f'gometry {_humanize_seconds(row.gometry.median)}, '
                f'{row.meta.competitor_label} {_humanize_seconds(row.competitor.median)}'
            )
        measurement_text = '; '.join(measurements)
        for dark in (False, True):
            figure = _render_curve(selected, dark=dark)
            theme = 'dark' if dark else 'light'
            save(figure, _ROOT / f'docs/assets/benchmark-{curve}-{theme}.svg')
            plt.close(figure)
            cards.extend((
                f'![{label}. Median call times — {measurement_text}.]'
                f'(assets/benchmark-{curve}-{theme}.svg#only-{theme})',
                '',
            ))
        last = selected[-1]
        if curve == 'spatial-index-cardinality':
            _update_readme_takeaway(_index_takeaway(last))
        point = last.meta.scaling['point']
        size = (
            f'{point:.0%}'
            if unit == 'fraction'
            else f'{point:,} {scaling_unit_label(unit, point)}'
        )
        verdict = (
            f'gometry {last.status}'
            if last.status in {'faster', 'slower'}
            else last.status
        )
        cards.extend((
            f'At {size}, the paired {last.meta.competitor_label}/gometry '
            f'time ratio is **{last.ratio:.2f}\u00d7** ({verdict}).',
            '',
            '</div>',
            '',
        ))
    cards.append('</div>')
    config.extra['_benchmark_scaling'] = '\n'.join(cards)


def on_page_markdown(markdown, page, config, **_kwargs):
    if page.file.src_uri == 'index.md':
        return markdown.replace(
            '<!-- benchmark-home -->', config.extra['_benchmark_home']
        )
    if page.file.src_uri == 'benchmarks.md':
        return markdown.replace(
            '<!-- benchmark-verdict -->', config.extra['_benchmark_verdict']
        ).replace('<!-- benchmark-scaling -->', config.extra['_benchmark_scaling'])
    return markdown


if __name__ == '__main__':
    from types import SimpleNamespace

    on_pre_build(SimpleNamespace(extra={}))
