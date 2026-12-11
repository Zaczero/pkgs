import json
from subprocess import PIPE, CalledProcessError
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from tools.docs import build_browser

_INSTALL = ['bun', 'install', '--frozen-lockfile']
_TYPECHECK = ['bun', 'run', 'typecheck']
_BUNDLE = ['bun', 'run', 'docs:browser']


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
