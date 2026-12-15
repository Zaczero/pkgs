import re
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

import h2corn
import pytest

from bench.report import render_accessible_results
from tools.docs.check import (
    _Anchors,
    check_api,
    check_benchmark_results,
    check_configuration,
)
from tools.docs.config_reference import (
    format_type,
    python_input_type,
    stored_type,
)

ROOT = Path(__file__).resolve().parents[1]


def _rendered_configuration() -> dict[str, _Anchors]:
    from h2corn._cli import build_parser
    from h2corn._config import Config, config_options

    options = config_options()
    option_names = {option.name for option in options}
    parts = ['<h1 id="configuration">Configuration</h1>']
    parts.extend(
        (
            f'<h3 id="option-{option.name}">{option.name}</h3>'
            f'{option.env_var} Python input {format_type(python_input_type(option))} '
            f'Normalized value '
            f'{format_type(stored_type(option.name))} '
            f'{" ".join(option.cli_flags)} '
            'TOML key'
        )
        for option in options
    )
    for action in build_parser(Config(), None)._actions:
        if action.dest in option_names or not action.option_strings:
            continue
        parts.append(
            f'<h3 id="command-{action.dest}">{" ".join(action.option_strings)}</h3>'
        )
    parser = _Anchors()
    parser.feed(''.join(parts))
    parser.close()
    return {'configuration/index.html': parser}


def _rendered_api() -> dict[str, _Anchors]:
    import h2corn.types as public_types

    parts: list[str] = [
        f'<h2 id="h2corn.{name}">{name}</h2>' for name in h2corn.__all__
    ]
    for name in public_types.__all__:
        parts.append(f'<h2 id="h2corn.types.{name}">{name}</h2>')
        value = getattr(public_types, name, None)
        annotations = getattr(value, '__annotations__', None)
        if annotations and hasattr(value, '__required_keys__'):
            parts.extend(
                f'<h3 id="h2corn.types.{name}.{field}">{field}</h3>'
                for field in annotations
            )
    parser = _Anchors()
    parser.feed(''.join(parts))
    parser.close()
    return {'api/index.html': parser}


def test_rendered_config_gate_rejects_removed_option_anchor() -> None:
    rendered = _rendered_configuration()
    page = rendered['configuration/index.html']
    identifier = next(
        identifier for identifier in page.ids if identifier.startswith('option-')
    )
    page.ids.remove(identifier)
    page.sections.pop(identifier)
    with pytest.raises(AssertionError, match='canonical heading'):
        check_configuration(rendered=rendered)


def test_rendered_config_gate_rejects_mutated_option_flag() -> None:
    rendered = _rendered_configuration()
    page = rendered['configuration/index.html']
    identifier = next(
        identifier for identifier in page.ids if identifier.startswith('option-')
    )
    page.sections[identifier][0] = page.sections[identifier][0].replace('--', '++')
    with pytest.raises(AssertionError, match='incomplete rendered entry'):
        check_configuration(rendered=rendered)


def test_rendered_config_gate_requires_python_constructor_types() -> None:
    from h2corn._config import config_options

    rendered = _rendered_configuration()
    page = rendered['configuration/index.html']
    identifier = next(
        identifier for identifier in page.ids if identifier.startswith('option-')
    )
    option = next(
        option for option in config_options() if f'option-{option.name}' == identifier
    )
    python_type = format_type(python_input_type(option))
    page.sections[identifier][0] = page.sections[identifier][0].replace(
        python_type, 'unsupported'
    )
    with pytest.raises(AssertionError, match='incomplete rendered entry'):
        check_configuration(rendered=rendered)


def test_rendered_config_gate_requires_help_entry() -> None:
    rendered = _rendered_configuration()
    page = rendered['configuration/index.html']
    page.ids.remove('command-help')
    page.sections.pop('command-help')
    with pytest.raises(AssertionError, match='command-only flag group'):
        check_configuration(rendered=rendered)


def test_rendered_api_gate_rejects_removed_export() -> None:
    rendered = _rendered_api()
    page = rendered['api/index.html']
    page.ids.remove('h2corn.Config')
    with pytest.raises(AssertionError, match='__all__ partition'):
        check_api(rendered=rendered)


def test_rendered_api_gate_rejects_removed_literal_typeddict_field() -> None:
    rendered = _rendered_api()
    page = rendered['api/index.html']
    identifier = 'h2corn.types.HTTPExtensions.http.response.pathsend'
    page.ids.remove(identifier)
    with pytest.raises(AssertionError, match='TypedDict fields'):
        check_api(rendered=rendered)


def test_rendered_benchmark_table_resolves_relative_figure_assets(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from tools.docs import check as docs_check

    page = tmp_path / 'benchmarks' / 'index.html'
    page.parent.mkdir(parents=True)
    asset = tmp_path / 'assets' / 'benchmarks' / 'chart.svg'
    asset.parent.mkdir(parents=True)
    asset.write_text('<svg></svg>', encoding='utf-8')
    page.write_text(
        '<table><thead><tr><th>Comparison availability</th></tr></thead>'
        '<tbody><tr><td>Timed</td></tr></tbody></table>'
        '<img alt="HTTP/1 request rate" src="../assets/benchmarks/chart.svg">'
        '<table><thead><tr><th>Server</th></tr></thead>'
        '<tbody><tr><td>h2corn</td></tr></tbody></table>'
        '<table><thead><tr><th>Paired comparison</th></tr></thead>'
        '<tbody><tr><td>1.5 (1.4-1.6)</td></tr></tbody></table>',
        encoding='utf-8',
    )
    monkeypatch.setattr(docs_check, 'SITE', tmp_path)

    check_benchmark_results()


def test_benchmark_page_requires_results(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tools.docs import check as docs_check

    page = tmp_path / 'benchmarks' / 'index.html'
    page.parent.mkdir()
    page.write_text('<h1>Benchmarks</h1><p>Measurement method only.</p>')
    monkeypatch.setattr(docs_check, 'SITE', tmp_path)
    with pytest.raises(AssertionError, match='contains no results'):
        check_benchmark_results()


def _benchmark_record(kind: str = 'h1') -> dict[str, Any]:
    return {
        'aggregate': {
            'h2corn': {
                'rps': 100.0,
                'rps_range': [96.0, 104.0],
                'rps_samples': [96.0, 98.0, 100.0, 102.0, 103.0, 104.0],
                'elapsed_seconds': 1.25,
                'completed': 1000,
                'peak_memory_bytes': 1_500_000,
                'latency_percentiles': {'p50': 0.0008, 'p99': 0.004},
            },
            'uvicorn': {
                'rps': 40.0,
                'rps_range': [36.0, 44.0],
                'rps_samples': [36.0, 38.0, 40.0, 42.0, 43.0, 44.0],
                'elapsed_seconds': 1.5,
                'completed': 400,
                'peak_memory_bytes': 2_500_000,
                'latency_percentiles': {'p50': 0.002, 'p99': 0.01},
            },
        },
        'type': kind,
        'paired_contrasts': {
            'uvicorn': {
                'h2corn_over_competitor': 2.5,
                'interval': [2.3, 2.7],
                'achieved_coverage': 62 / 64,
                'decision': 'slower',
            },
        },
        'scenario': 'HTTP/1 GET (1 worker)',
        'planned_trials': 6,
        'requested_servers': ['h2corn', 'uvicorn'],
        'package_versions': {'h2corn': '1.6.0', 'uvicorn': '0.43.0'},
        'network_profile': 'loopback',
        'system_summary': 'Python 3.14; Linux; x86_64\nCPU: Example CPU',
        'duration': '10s',
        'warmup_duration': '2s',
        'excluded': {},
    }


@pytest.mark.parametrize('unsupported_server', [False, True])
def test_benchmark_publication_accepts_complete_supported_measurements(
    tmp_path: Path, unsupported_server: bool
) -> None:
    import json
    from dataclasses import asdict

    from bench.bench import SAMPLING_POLICY, assert_publishable, paired_contrasts

    raw = tmp_path / 'raw'
    raw.mkdir()
    record = _benchmark_record()
    policy = json.loads(json.dumps(asdict(SAMPLING_POLICY)))
    scenario = {
        'family': 'http',
        'profile': 'loopback',
        'slug': 'comparison',
        'supported_servers': ['h2corn', 'uvicorn'],
        'minimum_blocks': 6,
        'maximum_blocks': 12,
        'calibration_limited': False,
        'calibration': {
            'servers': {
                'h2corn': {'status': 'stable'},
                'uvicorn': {'status': 'stable'},
            },
        },
    }
    record.update(
        calibration_limited=False,
        duration='1s',
        warmup_duration='0.25s',
        sample_blocks={
            'h2corn': [1, 2, 3, 4, 5, 6],
            'uvicorn': [1, 2, 3, 4, 5, 6],
        },
        sampling=scenario,
        sampling_policy=policy,
        samples={
            name: [{'rps': rate} for rate in values['rps_samples']]
            for name, values in record['aggregate'].items()
        },
        failures={},
    )
    if unsupported_server:
        record['requested_servers'].append('gunicorn')
        record['unsupported'] = {
            'gunicorn': 'The selected release has no prior-knowledge cleartext HTTP/2 mode.'
        }
    record['paired_contrasts'] = paired_contrasts(
        record['samples'], record['sample_blocks']
    )
    record['stopped'] = 'direction-resolved'
    record['look_history'] = [
        {
            'blocks': 6,
            'contrasts': record['paired_contrasts'],
            'decision': 'direction-resolved',
        }
    ]
    (raw / 'comparison.json').write_text(json.dumps(record))
    (tmp_path / 'identity.json').write_text(
        json.dumps({'build': {'command': ['maturin']}})
    )
    (tmp_path / 'profile.json').write_text(
        json.dumps({
            'profile': 'loopback',
            'benchmark_family': 'http',
            'status': 'completed',
        })
    )
    (tmp_path / 'suite-plan.json').write_text(
        json.dumps({
            'status': 'frozen',
            'sampling_policy': policy,
            'scenarios': [scenario],
        })
    )
    for name in ('h2corn', 'uvicorn'):
        calibration_trial = (
            tmp_path / 'evidence/comparison/calibration' / name / 'trial.json'
        )
        calibration_trial.parent.mkdir(parents=True)
        calibration_trial.write_text(json.dumps({'status': 'completed'}))
    for block in range(1, 7):
        for name in record['aggregate']:
            path = tmp_path / 'evidence/comparison' / f'block-{block:02d}' / name
            path.mkdir(parents=True)
            (path / 'trial.json').write_text(json.dumps({'status': 'completed'}))
    assert_publishable([tmp_path])


def test_benchmark_publication_rejects_missing_results(tmp_path: Path) -> None:
    from bench.bench import BenchmarkError, assert_publishable

    with pytest.raises(BenchmarkError, match='no benchmark results'):
        assert_publishable([tmp_path])


def test_benchmark_table_reports_rates_latency_memory_and_comparison() -> None:
    markdown = render_accessible_results(_benchmark_record())

    assert '| h2corn | 100 | 6 | 0.800 | 4.000 | 1.5 | - |' in markdown
    assert '| uvicorn | 40.00 | 6 | 2.000 | 10.000 | 2.5 | slower |' in markdown


def test_websocket_benchmark_table_names_sessions_and_durations() -> None:
    markdown = render_accessible_results(_benchmark_record('ws'))

    assert 'Sessions/s' in markdown
    assert 'p99 session (ms)' in markdown


@pytest.mark.parametrize(
    ('interval', 'classification'),
    [
        ([0.7, 0.9], 'faster'),
        ([0.9, 1.1], 'inconclusive'),
        ([1.0, 1.2], 'inconclusive'),
    ],
)
def test_benchmark_table_classifies_paired_uncertainty(
    interval: list[float], classification: str
) -> None:
    record = _benchmark_record()
    decision = (
        'slower' if interval[0] > 1 else 'faster' if interval[1] < 1 else 'inconclusive'
    )
    record['paired_contrasts']['uvicorn'].update(
        interval=interval,
        decision=decision,
        decision_reason=None,
    )

    markdown = render_accessible_results(record)

    assert (
        f'| uvicorn | 40.00 | 6 | 2.000 | 10.000 | 2.5 | {classification} |' in markdown
    )


def test_benchmark_table_preserves_sub_request_per_second_rates() -> None:
    record = _benchmark_record()
    del record['aggregate']['uvicorn']
    record['paired_contrasts'] = {}
    result = record['aggregate']['h2corn']
    result.update(rps=0.25, rps_range=[0.24, 0.26], rps_samples=[0.24, 0.25, 0.26])
    markdown = render_accessible_results(record)
    assert '| h2corn | 0.25 |' in markdown


def test_benchmark_failed_response_has_no_numeric_rate_or_ratio() -> None:
    record = _benchmark_record()
    del record['aggregate']['uvicorn']
    del record['paired_contrasts']['uvicorn']
    record['failures'] = {
        'uvicorn': {
            'block': 1,
            'phase': 'correctness-before',
            'error': 'response body mismatch',
        }
    }
    markdown = render_accessible_results(record)
    assert '| uvicorn | failed | - | - | - | - | - |' in markdown
    assert 'response body mismatch' not in markdown


def test_benchmark_table_does_not_claim_a_winner_without_a_comparator() -> None:
    record = _benchmark_record()
    del record['aggregate']['uvicorn']

    markdown = render_accessible_results(record)

    assert '| uvicorn | unsupported | - | - | - | - | - |' in markdown


def test_api_docs_partition_every_top_level_export_once() -> None:
    import h2corn.types as public_types

    text = '\n'.join(
        path.read_text(encoding='utf-8') for path in (ROOT / 'docs/api').glob('*.md')
    )
    directives = re.findall(
        r'^::: (h2corn(?:\.types)?\.[A-Za-z_][A-Za-z0-9_]*)', text, re.MULTILINE
    )
    expected = [
        *(f'h2corn.{name}' for name in h2corn.__all__),
        *(f'h2corn.types.{name}' for name in public_types.__all__),
    ]
    assert set(directives) == set(expected)
    assert len(directives) == len(expected)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('version', 'wrap_receive', 'wrap_send', 'reads_utf8', 'sends_utf8'),
    [
        (1, False, False, True, True),
        (1, True, False, False, False),
        (1, False, True, True, False),
        (None, False, False, False, False),
        (2, False, False, False, False),
    ],
    ids=['direct', 'wrapped-receive', 'wrapped-send', 'missing', 'future-version'],
)
async def test_websocket_utf8_example_preserves_text_and_binary(
    version: int | None,
    wrap_receive: bool,
    wrap_send: bool,
    reads_utf8: bool,
    sends_utf8: bool,
) -> None:
    path = ROOT / 'docs/asgi.md'
    block = re.search(
        r'^```python title="websocket_echo.py"\n(.*?)\n```$',
        path.read_text(encoding='utf-8'),
        re.MULTILINE | re.DOTALL,
    )
    assert block is not None
    namespace: dict[str, Any] = {}
    # Execute only the version-controlled example, not application input.
    exec(compile(block[1], str(path), 'exec'), namespace)  # ruff: ignore[exec]

    name = 'h2corn.websocket.utf8'
    text = 'café 😀'
    payload = text.encode()
    utf8_event = {'type': name, 'bytes': payload}
    binary_event = {'type': 'websocket.receive', 'bytes': payload}
    events = iter([
        {'type': 'websocket.connect'},
        {'type': 'websocket.receive', 'text': text},
        binary_event,
        {'type': 'websocket.disconnect', 'code': 1000},
    ])
    calls: list[str] = []
    sent: list[dict[str, Any]] = []

    class Receive:
        async def __call__(self) -> dict[str, Any]:
            calls.append('standard')
            return next(events)

        async def utf8(self) -> dict[str, Any]:
            calls.append('utf8')
            event = next(events)
            return utf8_event if 'text' in event else event

    class Send:
        async def __call__(self, event: dict[str, Any]) -> None:
            sent.append(event)

    # Preserve the attributes to distinguish exact identity from isinstance()
    # or detecting receive.utf8() without consulting the metadata.
    class WrappedReceive(Receive):
        pass

    class WrappedSend(Send):
        pass

    extensions = (
        {}
        if version is None
        else {name: {'version': version, 'receive_type': Receive, 'send_type': Send}}
    )
    await namespace['app'](
        {'type': 'websocket', 'extensions': extensions},
        WrappedReceive() if wrap_receive else Receive(),
        WrappedSend() if wrap_send else Send(),
    )
    assert calls == ['utf8' if reads_utf8 else 'standard'] * 4
    assert sent == [
        {'type': 'websocket.accept'},
        utf8_event if sends_utf8 else {'type': 'websocket.send', 'text': text},
        {'type': 'websocket.send', 'bytes': payload},
    ]
    if sends_utf8:
        assert sent[1] is utf8_event


# The accessible description restates the bars in words, which is the only form
# of them a screen-reader user receives, so it drifting is invisible to sighted
# review of the diagram.
_SPELLED_SECONDS = {10: 'ten', 30: 'thirty', 90: 'ninety', 100: 'one hundred'}


def _operations_page() -> str:
    return (ROOT / 'docs/guide/operations.md').read_text(encoding='utf-8')


def _gantt(text: str) -> tuple[str, list[tuple[str, str, int, int]]]:
    """Read the actual CSS bar endpoints and compare them with the printed ranges."""
    block = re.search(r'<figure class="shutdown-budget">.*?</figure>', text, re.DOTALL)
    assert block is not None, 'operations.md no longer publishes a shutdown diagram'
    # Only the checked-in figure from operations.md is parsed.
    diagram = ET.fromstring(block[0]).find('div[@role="img"]')  # ruff: ignore[suspicious-xml-element-tree-usage]
    assert diagram is not None
    bars: list[tuple[str, str, int, int]] = []
    for row in diagram.findall('p'):
        style = dict(item.strip().split(':') for item in row.attrib['style'].split(';'))
        start, end = int(style['--start']), int(style['--end'])
        assert row.findtext('strong') == f'{start}\u2013{end} s', (
            'bar and label disagree'
        )
        bars.append((row.attrib['class'], ''.join(row.itertext()), start, end))
    return diagram.attrib['aria-label'], bars


def _check_shutdown_budget(text: str, config: h2corn.Config) -> None:
    described, bars = _gantt(text)
    timeouts = {
        name: getattr(config, name)
        for name in dir(config)
        if name.startswith('timeout_')
    }

    bounded = 0
    for _section, label, start, end in bars:
        for name, default in timeouts.items():
            if name in label:
                assert end - start == default, (
                    f'{label!r} spans {end - start}s, but {name} defaults to {default}s'
                )
                bounded += 1
    assert bounded == 3, f'expected three option-bounded phases, matched {bounded}'

    envelope = [bar for bar in bars if bar[0] == 'deadline']
    assert len(envelope) == 1, 'expected one service-manager envelope bar'
    sequential = [bar for bar in bars if bar[0] != 'deadline']

    boundary = 0
    for _section, label, start, end in sequential:
        assert start == boundary, f'{label!r} starts at {start}s, not {boundary}s'
        boundary = end

    _, envelope_label, envelope_start, envelope_end = envelope[0]
    assert envelope_start == 0, 'the stop budget has to start with the first phase'
    assert envelope_end == boundary, (
        f'the stop budget covers {envelope_end}s against {boundary}s of phases'
    )
    assert 'TimeoutStopSec' in envelope_label, (
        f'the envelope bar no longer names the stop budget: {envelope_label!r}'
    )
    # The bar and the copyable systemd unit publish the same number, and a unit
    # shorter than the phases sends SIGKILL into whichever is still running.
    budgets = {int(match[1]) for match in re.finditer(r'TimeoutStopSec=(\d+)s', text)}
    assert budgets == {envelope_end}, (
        f'TimeoutStopSec values {sorted(budgets)} against a {envelope_end}s envelope'
    )

    spans = {end - start for _section, _label, start, end in sequential}
    spans.add(max(end for section, _l, _s, end in sequential if section == 'worker'))
    spans.add(envelope_end)
    for value in sorted(spans):
        spelled = _SPELLED_SECONDS.get(value)
        assert spelled is not None, (
            f'aria-label cannot be checked for {value}s; add it to _SPELLED_SECONDS'
        )
        assert f'{spelled} seconds' in described.lower(), (
            f'aria-label no longer states {spelled} seconds for the {value}s span'
        )


def test_shutdown_budget_diagram_matches_the_configured_defaults() -> None:
    _check_shutdown_budget(_operations_page(), h2corn.Config())


def test_shutdown_budget_gate_rejects_a_default_the_diagram_never_followed() -> None:
    with pytest.raises(AssertionError, match='timeout_lifespan_shutdown'):
        _check_shutdown_budget(
            _operations_page(), h2corn.Config(timeout_lifespan_shutdown=45)
        )


def test_shutdown_budget_gate_rejects_a_phase_that_outlives_its_timeout() -> None:
    text = (
        _operations_page()
        .replace('--end: 90', '--end: 85')
        .replace('60\u201390 s', '60\u201385 s')
    )
    with pytest.raises(AssertionError, match='timeout_lifespan_shutdown'):
        _check_shutdown_budget(text, h2corn.Config())


def test_shutdown_budget_gate_rejects_a_label_that_contradicts_the_bar() -> None:
    text = _operations_page().replace('60\u201390 s', '60\u201385 s')
    with pytest.raises(AssertionError, match='bar and label disagree'):
        _check_shutdown_budget(text, h2corn.Config())


def test_shutdown_budget_gate_rejects_a_stop_budget_that_undercuts_the_phases() -> None:
    text = _operations_page().replace('TimeoutStopSec=100s', 'TimeoutStopSec=90s')
    with pytest.raises(AssertionError, match='TimeoutStopSec'):
        _check_shutdown_budget(text, h2corn.Config())


def test_shutdown_budget_gate_rejects_alt_text_that_contradicts_the_bars() -> None:
    text = _operations_page().replace('one hundred seconds', 'two hundred seconds')
    with pytest.raises(AssertionError, match='aria-label'):
        _check_shutdown_budget(text, h2corn.Config())


def _check_start_budget(text: str, config: h2corn.Config) -> None:
    budgets = {int(match[1]) for match in re.finditer(r'TimeoutStartSec=(\d+)s', text)}
    assert budgets, 'the systemd unit no longer publishes a start budget'
    # The margin above the timeout is an editorial choice, so an equality would
    # pin incidental representation. A budget at or below the timeout is the
    # reachable failure: systemd kills the worker part-way through lifespan.
    for budget in budgets:
        assert config.timeout_lifespan_startup is not None
        assert budget > config.timeout_lifespan_startup, (
            f'TimeoutStartSec={budget}s does not cover '
            f'timeout_lifespan_startup={config.timeout_lifespan_startup}s'
        )


def test_start_budget_covers_the_lifespan_startup_timeout() -> None:
    _check_start_budget(_operations_page(), h2corn.Config())


def test_start_budget_gate_rejects_a_unit_that_kills_startup_mid_lifespan() -> None:
    with pytest.raises(AssertionError, match='TimeoutStartSec'):
        _check_start_budget(
            _operations_page(), h2corn.Config(timeout_lifespan_startup=120)
        )


def test_examples_compile_and_embedded_example_requests_then_stops() -> None:
    for path in sorted((ROOT / 'examples').rglob('*.py')):
        compile(path.read_text(encoding='utf-8'), str(path), 'exec')
    result = subprocess.run(
        [sys.executable, str(ROOT / 'examples/embedded.py')],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert 'embedded request: 200' in result.stdout


def test_public_docstrings_match_behavior() -> None:
    """This test exists so documented output cannot drift from behavior."""
    import doctest

    import h2corn._config as config_module
    import h2corn._server as server_module
    import h2corn.types as types_module

    for module in (h2corn, config_module, server_module, types_module):
        result = doctest.testmod(module, optionflags=doctest.ELLIPSIS)
        assert result.failed == 0, (
            f'{module.__name__}: {result.failed} doctest(s) failed'
        )
