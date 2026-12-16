import json
from subprocess import PIPE, CalledProcessError
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from bs4 import BeautifulSoup

from tools.docs import build_browser
from tools.docs.browser.examples import optional_packages

_INSTALL = ['bun', 'install', '--frozen-lockfile']
_TYPECHECK = ['bun', 'run', 'typecheck']
_BUNDLE = ['bun', 'run', 'docs:browser']


def test_optional_packages_follow_adapter_references_not_column_names():
    hints = {'pyarrow': ['to_arrow', 'from_geoparquet'], 'pandas': ['to_pandas']}
    assert optional_packages(
        'frame = rows.to_pandas()\nprint(frame["to_arrow"])  # from_geoparquet', hints
    ) == ['pandas']
    assert optional_packages('export = rows.to_arrow\nexport()', hints) == ['pyarrow']
    assert optional_packages(
        'from gometry import from_geoparquet as read\nread(source)', hints
    ) == ['pyarrow']


def test_examples_have_final_source_controls_and_results_before_scripts(config):
    config.extra['browser_python'] = {}
    html = """<article><h2 id="measure">Measurement</h2>
<div data-python-example data-python-intro data-python-prelude="a = 1&#10;b = 2">
  <div class="language-python highlight"><pre><code>print(a &lt; b)\n</code></pre></div>
  <div class="result"><pre><code>True\n</code></pre></div>
</div>
<div class="language-pycon highlight"><pre><code>&gt;&gt;&gt; for name in ['&lt;a&gt;']:
...     print(name)
&lt;a&gt;
</code></pre></div>
<div class="language-pycon highlight"><pre><code>&gt;&gt;&gt; x = 1</code></pre></div>
<div class="language-python highlight"><pre><code>pass</code></pre></div></article>"""
    page = SimpleNamespace(content=html, url='guide/')
    prefix = '<!doctype html><svg viewBox="0 0 24 24"></svg>'
    suffix = '<script src="theme.js" defer></script>'
    output = prefix + html + suffix
    assert build_browser.on_post_page(output, page=page, config=config) == output
    config.extra['browser_python'] = {'packages': ['numpy']}
    rendered = build_browser.on_post_page(output, page=page, config=config)
    assert rendered.startswith(prefix) and rendered.endswith(suffix)
    soup = BeautifulSoup(rendered, 'html.parser')
    first, console, empty = soup.select('form.python-example')
    for form in (first, console, empty):
        assert form['aria-labelledby'] == 'measure'
        assert form.select_one('.python-example-source span')
        assert not form.select('pre > code, [data-python-code], a')
        assert [b.text for b in form.select('button[disabled]')] == ['Run', 'Edit']
    assert first['data-python-prelude'] == 'a = 1\nb = 2'
    assert not first.has_attr('data-python-console')
    assert console.has_attr('data-python-console')
    assert empty.has_attr('data-python-console')

    def text(root, selector):
        (element,) = root.select(selector)
        return element.text

    assert text(first, '.python-example-source') == 'print(a < b)'
    assert text(first, '[role=status]') == 'Runs locally in your browser.'
    assert not text(console, '[role=status]')
    assert text(first, '.python-example-results pre') == 'True'
    assert (
        text(console, '.python-example-source')
        == "for name in ['<a>']:\n    print(name)"
    )
    assert text(console, '.python-example-results pre') == '<a>'
    assert empty.select_one('.python-example-results pre[hidden]')
    assert text(soup, 'pre code') == 'pass'


@pytest.fixture()
def config(tmp_path):
    return SimpleNamespace(
        site_dir=tmp_path / 'site',
        docs_dir=tmp_path / 'docs',
        site_url='https://docs.example.org/',
        extra_css=[],
        extra={},
        config_file_path=tmp_path / 'properdocs.yml',
    )


@pytest.fixture()
def commands(monkeypatch):
    run = Mock()
    monkeypatch.setattr(
        build_browser, 'subprocess', SimpleNamespace(run=run, PIPE=PIPE)
    )
    return run


def test_serve_checks_tooling_once_but_rebuilds_and_rebundles_wheels(config, commands):
    wasm_command = ['bun', 'run', './gometry/tools/wasm.ts']
    config.extra['browser_python'] = {'build': wasm_command}
    commands.return_value.stdout = '{"wheels":["test.whl"]}'
    build_browser.on_startup(command='serve', dirty=False)

    build_browser.on_post_build(config)
    build_browser.on_serve(None)
    build_browser.on_post_build(config)

    assert [call.args[0][:3] for call in commands.call_args_list] == [
        _INSTALL,
        _TYPECHECK,
        wasm_command,
        _BUNDLE,
        wasm_command,
        _BUNDLE,
    ]
    assert json.loads(commands.call_args.args[0][3])['python']['wheels'] == ['test.whl']

    commands.reset_mock()
    build_browser.on_startup(command='serve', dirty=False)
    build_browser.on_post_build(config)
    assert commands.call_args_list[0].args[0] == _INSTALL


def test_one_shot_build_never_reuses_checks(config, commands):
    build_browser.on_startup(command='build', dirty=False)

    build_browser.on_post_build(config)
    build_browser.on_post_build(config)

    assert [call.args[0][:3] for call in commands.call_args_list] == [
        _INSTALL,
        _TYPECHECK,
        _BUNDLE,
    ] * 2
    assert all(call.kwargs['check'] for call in commands.call_args_list)


def test_failed_typecheck_does_not_mark_serve_session_ready(config, commands):
    build_browser.on_startup(command='serve', dirty=False)
    commands.side_effect = [None, CalledProcessError(1, _TYPECHECK)]

    with pytest.raises(CalledProcessError):
        build_browser.on_post_build(config)
    assert commands.call_count == 2

    commands.side_effect = None
    build_browser.on_post_build(config)

    assert [call.args[0][:3] for call in commands.call_args_list] == [
        _INSTALL,
        _TYPECHECK,
        _INSTALL,
        _TYPECHECK,
        _BUNDLE,
    ]
