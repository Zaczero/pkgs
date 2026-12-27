import argparse
import dataclasses
import inspect
import os
import pickle
import sys
import tomllib
from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Literal, assert_type, cast, get_type_hints

import pytest
from h2corn import Config, RequestPolicy
from h2corn._cli import CliSettings, ImportSettings, build_parser, parse_cli, run_cli
from h2corn._config import config_options

if TYPE_CHECKING:
    from collections.abc import Callable


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class _NamedConfig(Config):
    label: str = 'custom'


@dataclasses.dataclass(frozen=True, slots=True, kw_only=True)
class _NamedPolicy(RequestPolicy):
    label: str = 'custom'


@pytest.mark.parametrize(
    'value',
    [
        Config(
            workers=3,
            backlog=1234,
            limit_request_body_size=456,
            request_policies=(
                RequestPolicy(path='/upload/*', limit_request_body_size=0),
            ),
        ),
        _NamedConfig(workers=3, label='service'),
        RequestPolicy(
            path='/service/*',
            limit_request_body_size=123,
            timeout_request_body_idle=7,
            timeout_response_stall=9,
        ),
        _NamedPolicy(
            path='/service/*',
            limit_request_body_size=123,
            timeout_request_body_idle=7,
            timeout_response_stall=9,
            label='stream',
        ),
    ],
)
def test_config_pickle_round_trips(value: Config | RequestPolicy) -> None:
    restored = pickle.loads(pickle.dumps(value))  # ruff: ignore[suspicious-pickle-usage] - Locally generated configuration.
    assert type(restored) is type(value)
    assert restored == value


def test_server_and_run_reject_non_config_argument() -> None:
    from h2corn import Server, run

    async def app(scope, receive, send) -> None:
        pass

    with pytest.raises(TypeError, match='config must be a Config or None'):
        Server(app, cast('Config', {'workers': 1}))
    with pytest.raises(TypeError, match='config must be a Config or None'):
        run(app, cast('Config', {'workers': 1}))


def test_unknown_server_environment_variable_is_actionable() -> None:
    with pytest.raises(ValueError, match='H2CORN_MAX_REQUEST_BODY_SIZ'):
        Config.from_env({'H2CORN_MAX_REQUEST_BODY_SIZ': '17'})
    assert Config.from_env({'OTHER_APPLICATION_OPTION': '17'}) == Config()


def test_config_fields_are_exactly_the_documented_options() -> None:
    field_names = {config_field.name for config_field in dataclasses.fields(Config)}
    option_names = {option.name for option in config_options()}

    assert field_names == option_names == set(inspect.signature(Config).parameters)


def test_configuration_signatures_show_inputs_not_normalized_values() -> None:
    from collections.abc import Iterable

    for cls in (Config, RequestPolicy):
        params = inspect.signature(cls).parameters
        for field in dataclasses.fields(cls):
            assert params[field.name].kind is inspect.Parameter.KEYWORD_ONLY
            default = (
                inspect.Parameter.empty
                if field.default is dataclasses.MISSING
                else field.default
            )
            assert params[field.name].default == default
    inputs = get_type_hints(Config.__init__)
    assert inputs['bind'] == str | Iterable[str] | None
    assert inputs['pidfile'] == str | os.PathLike[str] | None
    assert inputs['request_policies'] == Iterable[RequestPolicy]
    assert get_type_hints(Config)['bind'] == tuple[str, ...]
    assert get_type_hints(_NamedConfig.__init__)['pidfile'] == Path | None
    assert (
        get_type_hints(RequestPolicy.__init__)['limit_request_body_size']
        == int | Literal['none'] | None
    )
    assert get_type_hints(RequestPolicy)['limit_request_body_size'] == int | None


def test_request_policies_acquire_iterables_once() -> None:
    policies = [
        RequestPolicy(path='/upload', timeout_request_body_idle='none'),
        _NamedPolicy(path='/more/*'),
    ]
    config = Config(request_policies=iter(policies))
    assert config.request_policies == tuple(policies)
    assert config.request_policies[0].timeout_request_body_idle == 0.0
    assert (
        dataclasses.replace(config, access_log=False).request_policies
        == config.request_policies
    )
    with pytest.raises(TypeError, match='request_policies'):
        Config(request_policies=[{'path': '/bad'}])  # type: ignore[list-item]


@pytest.mark.parametrize(
    ('kwargs', 'match'),
    [
        ({'backlog': 0}, 'backlog'),
        ({'workers': 0}, 'workers'),
        ({'runtime_threads': 0}, 'runtime_threads'),
        ({'loop_threads': 0}, 'loop_threads'),
        ({'user': ''}, 'user'),
        ({'group': ''}, 'group'),
        ({'umask': -1}, 'umask'),
        ({'umask': 0o1000}, 'umask'),
        ({'unix_permissions': -1}, 'unix_permissions'),
        ({'unix_permissions': 0o1000}, 'unix_permissions'),
        ({'limit_request_line_size': 0}, 'limit_request_line_size'),
        ({'limit_request_line_size': -1}, 'limit_request_line_size'),
        ({'limit_request_head_size': 0}, 'limit_request_head_size'),
        ({'limit_request_head_size': -1}, 'limit_request_head_size'),
        ({'limit_request_fields': 0}, 'limit_request_fields'),
        ({'limit_request_fields': -1}, 'limit_request_fields'),
        ({'limit_request_field_size': 0}, 'limit_request_field_size'),
        ({'limit_request_field_size': -1}, 'limit_request_field_size'),
        ({'timeout_graceful_shutdown': -1}, 'timeout_graceful_shutdown'),
        ({'timeout_keep_alive': 0}, 'timeout_keep_alive'),
        ({'timeout_response_stall': 0}, 'timeout_response_stall'),
        ({'timeout_response_stall': -1}, 'timeout_response_stall'),
        ({'timeout_h2_write': 0}, 'timeout_h2_write'),
        ({'timeout_h2_write': -1}, 'timeout_h2_write'),
        ({'h2_max_concurrent_streams': 0}, 'h2_max_concurrent_streams'),
        ({'h2_max_concurrent_streams': -1}, 'h2_max_concurrent_streams'),
        ({'h2_max_concurrent_streams': 4_294_967_296}, 'h2_max_concurrent_streams'),
        ({'h2_max_header_list_size': 0}, 'h2_max_header_list_size'),
        ({'h2_max_header_list_size': -1}, 'h2_max_header_list_size'),
        ({'h2_max_header_list_size': 4_294_967_296}, 'h2_max_header_list_size'),
        ({'h2_max_header_block_size': 0}, 'h2_max_header_block_size'),
        ({'h2_max_header_block_size': -1}, 'h2_max_header_block_size'),
        ({'h2_max_inbound_frame_size': 16_383}, 'h2_max_inbound_frame_size'),
        ({'h2_max_inbound_frame_size': 16_777_216}, 'h2_max_inbound_frame_size'),
        ({'h2_initial_stream_window_size': 65_534}, 'h2_initial_stream_window_size'),
        (
            {'h2_initial_stream_window_size': 2_147_483_648},
            'h2_initial_stream_window_size',
        ),
        (
            {'h2_initial_connection_window_size': 65_534},
            'h2_initial_connection_window_size',
        ),
        ({'limit_request_body_size': 0}, 'limit_request_body_size'),
        ({'limit_request_body_size': -1}, 'limit_request_body_size'),
        ({'limit_request_body_size': 1 << 64}, 'limit_request_body_size'),
        ({'max_requests': 0}, 'max_requests'),
        ({'max_requests': -1}, 'max_requests'),
        ({'max_requests_jitter': -1}, 'max_requests_jitter'),
        ({'limit_concurrency': 0}, 'limit_concurrency'),
        ({'limit_concurrency': -1}, 'limit_concurrency'),
        ({'limit_connections': 0}, 'limit_connections'),
        ({'limit_connections': -1}, 'limit_connections'),
        ({'timeout_handshake': 0}, 'timeout_handshake'),
        ({'timeout_handshake': -1}, 'timeout_handshake'),
        ({'websocket_max_message_size': 0}, 'websocket_max_message_size'),
        ({'websocket_max_message_size': -1}, 'websocket_max_message_size'),
        # `nan < 0` is false, so a NaN would pass a non-negative check and then
        # silently disable every `> 0` branch that reads it.
        ({'timeout_graceful_shutdown': float('nan')}, 'finite'),
        ({'timeout_graceful_shutdown': float('inf')}, 'finite'),
        ({'timeout_lifespan_startup': float('nan')}, 'finite'),
        ({'timeout_lifespan_shutdown': float('-inf')}, 'finite'),
        ({'timeout_worker_healthcheck': float('inf')}, 'finite'),
        ({'timeout_keep_alive': float('nan')}, 'finite'),
        ({'websocket_ping_interval': float('nan')}, 'finite'),
        ({'timeout_websocket_ping': float('inf')}, 'finite'),
    ],
)
def test_config_rejects_invalid_numeric_values(
    kwargs: dict[str, int | float],
    match: str,
) -> None:
    # The parametrized table intentionally dispatches runtime-invalid values
    # across heterogeneous Config fields. Keep that dynamic boundary local.
    construct_config = cast('Callable[..., Config]', Config)
    with pytest.raises(ValueError, match=match):
        construct_config(**kwargs)


# Integer fields spanning every bound family: min-only, non-negative, u32,
# frame/window, and optional mask/size. Used for exact-type ingress checks.
_INTEGER_FIELDS: tuple[str, ...] = (
    'backlog',
    'workers',
    'runtime_threads',
    'loop_threads',
    'max_requests',
    'max_requests_jitter',
    'h2_max_concurrent_streams',
    'limit_request_head_size',
    'limit_request_line_size',
    'limit_request_fields',
    'limit_request_field_size',
    'h2_max_header_list_size',
    'h2_max_header_block_size',
    'h2_max_inbound_frame_size',
    'h2_initial_stream_window_size',
    'h2_initial_connection_window_size',
    'limit_request_body_size',
    'limit_concurrency',
    'limit_connections',
    'websocket_max_message_size',
    'umask',
    'unix_permissions',
)

_FLOAT_FIELDS: tuple[str, ...] = (
    'timeout_lifespan_startup',
    'timeout_lifespan_shutdown',
    'timeout_worker_healthcheck',
    'timeout_handshake',
    'timeout_graceful_shutdown',
    'timeout_keep_alive',
    'timeout_request_header',
    'timeout_request_body_idle',
    'timeout_response_stall',
    'timeout_h2_write',
    'websocket_ping_interval',
    'timeout_websocket_ping',
)

_BOOL_FIELDS: tuple[str, ...] = (
    'reuse_port',
    'http1',
    'h2_extended_connect',
    'grpc',
    'access_log',
    'websocket_per_message_deflate',
    'proxy_headers',
    'date_header',
)

# Valid boundary values for each integer field (at the declared minimum or a
# representative in-range value for optional fields where None is also legal).
_INTEGER_BOUNDARIES: dict[str, int] = {
    'backlog': 1,
    'workers': 1,
    'runtime_threads': 1,
    'loop_threads': 1,
    'max_requests': 1,
    'max_requests_jitter': 0,
    'h2_max_concurrent_streams': 1,
    'limit_request_head_size': 1,
    'limit_request_line_size': 1,
    'limit_request_fields': 1,
    'limit_request_field_size': 1,
    'h2_max_header_list_size': 1,
    'h2_max_header_block_size': 1,
    'h2_max_inbound_frame_size': 16_384,
    'h2_initial_stream_window_size': 65_535,
    'h2_initial_connection_window_size': 65_535,
    'limit_request_body_size': 1,
    'limit_concurrency': 1,
    'limit_connections': 1,
    'websocket_max_message_size': 1,
    'umask': 0,
    'unix_permissions': 0o777,
}


@pytest.mark.parametrize('field_name', _INTEGER_FIELDS)
@pytest.mark.parametrize(
    'bad_value',
    [
        pytest.param(True, id='True'),
        pytest.param(False, id='False'),
        pytest.param(1.0, id='float-1.0'),
        pytest.param(1.5, id='float-1.5'),
        pytest.param('1', id='str-1'),
    ],
)
def test_config_integer_fields_reject_non_exact_int(
    field_name: str,
    bad_value: object,
) -> None:
    construct_config = cast('Callable[..., Config]', Config)
    with pytest.raises(TypeError, match=field_name):
        construct_config(**{field_name: bad_value})
    # Strings are env-parsed in from_mapping (TOML/env path); only non-string
    # impostors must still be rejected there.
    if not isinstance(bad_value, str):
        with pytest.raises(TypeError, match=field_name):
            Config.from_mapping({field_name: bad_value})


class _IntSubclass(int):
    """int subclass used only to prove exact-type ingress (not isinstance)."""


@pytest.mark.parametrize('field_name', _INTEGER_FIELDS)
def test_config_integer_fields_reject_int_subclass(field_name: str) -> None:
    # isinstance(value, int) is True for subclasses; type(value) is int is not.
    # A regression to isinstance would silently accept this and stay green.
    construct_config = cast('Callable[..., Config]', Config)
    bad = _IntSubclass(_INTEGER_BOUNDARIES[field_name])
    with pytest.raises(TypeError, match=field_name):
        construct_config(**{field_name: bad})
    with pytest.raises(TypeError, match=field_name):
        Config.from_mapping({field_name: bad})


@pytest.mark.parametrize('field_name', _INTEGER_FIELDS)
def test_config_integer_fields_accept_boundary(field_name: str) -> None:
    value = _INTEGER_BOUNDARIES[field_name]
    construct_config = cast('Callable[..., Config]', Config)
    values = {field_name: value}
    if field_name == 'h2_initial_connection_window_size':
        values['h2_initial_stream_window_size'] = value
    config = construct_config(**values)
    assert getattr(config, field_name) is value or getattr(config, field_name) == value
    assert type(getattr(config, field_name)) is int
    mapped = Config.from_mapping(values)
    assert getattr(mapped, field_name) == value
    assert type(getattr(mapped, field_name)) is int


@pytest.mark.parametrize('field_name', _FLOAT_FIELDS)
def test_config_float_fields_accept_exact_int_as_float(field_name: str) -> None:
    construct_config = cast('Callable[..., Config]', Config)
    config = construct_config(**{field_name: 1})
    assert getattr(config, field_name) == 1.0
    assert type(getattr(config, field_name)) is float
    mapped = Config.from_mapping({field_name: 1})
    assert getattr(mapped, field_name) == 1.0
    assert type(getattr(mapped, field_name)) is float


@pytest.mark.parametrize('field_name', _FLOAT_FIELDS)
@pytest.mark.parametrize(
    'bad_value',
    [
        pytest.param(True, id='True'),
        pytest.param(False, id='False'),
        pytest.param('1.0', id='str'),
        pytest.param(float('nan'), id='nan'),
        pytest.param(float('inf'), id='inf'),
        pytest.param(float('-inf'), id='neg-inf'),
    ],
)
def test_config_float_fields_reject_bool_str_and_nonfinite(
    field_name: str,
    bad_value: object,
) -> None:
    construct_config = cast('Callable[..., Config]', Config)
    # Non-finite values are ValueError; wrong types are TypeError.
    expected = ValueError if isinstance(bad_value, float) else TypeError
    with pytest.raises(
        expected, match=field_name if expected is TypeError else 'finite'
    ):
        construct_config(**{field_name: bad_value})


@pytest.mark.parametrize('field_name', _BOOL_FIELDS)
@pytest.mark.parametrize(
    'bad_value',
    [
        pytest.param(0, id='int-0'),
        pytest.param(1, id='int-1'),
        pytest.param('true', id='str-true'),
        pytest.param('false', id='str-false'),
        pytest.param(1.0, id='float'),
    ],
)
def test_config_bool_fields_reject_coercible_values(
    field_name: str,
    bad_value: object,
) -> None:
    # Programmatic ingress rejects 0/1/strings; from_mapping env-parses strings.
    construct_config = cast('Callable[..., Config]', Config)
    with pytest.raises(TypeError, match=field_name):
        construct_config(**{field_name: bad_value})
    if not isinstance(bad_value, str):
        with pytest.raises(TypeError, match=field_name):
            Config.from_mapping({field_name: bad_value})


@pytest.mark.parametrize('field_name', _BOOL_FIELDS)
def test_config_bool_fields_accept_exact_bool(field_name: str) -> None:
    if field_name == 'reuse_port' and sys.platform == 'win32':
        pytest.skip('reuse_port is unavailable on Windows')
    construct_config = cast('Callable[..., Config]', Config)
    for value in (True, False):
        config = construct_config(**{field_name: value})
        assert getattr(config, field_name) is value
        mapped = Config.from_mapping({field_name: value})
        assert getattr(mapped, field_name) is value


@pytest.mark.parametrize('field_name', ['user', 'group'])
@pytest.mark.parametrize('bad_value', [True, False])
def test_config_principal_rejects_bool(field_name: str, bad_value: bool) -> None:
    construct_config = cast('Callable[..., Config]', Config)
    with pytest.raises(TypeError, match=field_name):
        construct_config(**{field_name: bad_value})
    with pytest.raises(TypeError, match=field_name):
        Config.from_mapping({field_name: bad_value})


def test_tcp_port_requires_exact_int_in_range() -> None:
    assert Config().with_tcp(port=0).bind == ('127.0.0.1:0',)
    assert Config().with_tcp(port=65_535).bind == ('127.0.0.1:65535',)
    with pytest.raises(TypeError, match='port'):
        Config().with_tcp(port=True)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match='port'):
        Config().with_tcp(port=1.0)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match='port'):
        Config().with_tcp(port=_IntSubclass(8000))  # type: ignore[arg-type]
    with pytest.raises(ValueError, match='port'):
        Config().with_tcp(port=-1)
    with pytest.raises(ValueError, match='port'):
        Config().with_tcp(port=65_536)
    with pytest.raises(TypeError, match='port'):
        Config.from_mapping({'port': 1.0})
    with pytest.raises(ValueError, match='port'):
        Config.from_mapping({'port': 65_536})


def test_edit_tcp_listener_preserves_inherited_components() -> None:
    config = _NamedConfig.load(env={'H2CORN_HOST': '::1', 'H2CORN_PORT': '8080'})
    local = assert_type(config.with_tcp(port=0), _NamedConfig)
    assert local.bind == ('[::1]:0',)
    assert config.with_tcp(host='localhost').bind == ('localhost:8080',)
    assert config.with_tcp(host='[::1]', port=0) == local
    assert config.bind == ('[::1]:8080',)
    assert dataclasses.replace(config, workers=2).bind == config.bind
    assert dataclasses.replace(config, bind=('127.0.0.1:9010',)).bind == (
        '127.0.0.1:9010',
    )
    for name in ('host', 'port'):
        assert not hasattr(config, name)
        with pytest.raises(TypeError, match=name):
            dataclasses.replace(config, **{name: 0})
    with pytest.raises(ValueError, match='bind cannot be combined'):
        Config.from_mapping({'bind': '127.0.0.1:8000', 'port': 9000})


@pytest.mark.parametrize(
    'bind', [('fd://3',), ('unix:test.sock',), ('localhost:80', 'localhost:81')]
)
def test_edit_tcp_never_discards_other_listeners(bind: tuple[str, ...]) -> None:
    with pytest.raises(ValueError, match='single configured TCP listener'):
        Config(bind=bind).with_tcp(host='127.0.0.1', port=0)


def test_config_from_env_defaults_to_os_environ(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv('H2CORN_WORKERS', '4')

    config = Config.from_env()

    assert config.workers == 4


def test_config_optional_sentinels_accept_none_and_keep_graceful_zero() -> None:
    assert Config(timeout_graceful_shutdown=0).timeout_graceful_shutdown == 0.0
    disabled = Config(
        timeout_keep_alive=None,
        limit_request_body_size=None,
        limit_request_line_size=None,
    )
    assert disabled.timeout_keep_alive is None
    assert disabled.limit_request_body_size is None
    assert disabled.limit_request_line_size is None

    from_env = Config.from_env({
        'H2CORN_TIMEOUT_KEEP_ALIVE': 'none',
        'H2CORN_LIMIT_REQUEST_BODY_SIZE': 'none',
    })
    assert from_env.timeout_keep_alive is None
    assert from_env.limit_request_body_size is None

    _cli, _import, from_cli = parse_cli(
        [
            '--timeout-keep-alive',
            'none',
            '--limit-request-body-size',
            'none',
            'example:app',
        ],
        {},
    )
    assert from_cli.timeout_keep_alive is None
    assert from_cli.limit_request_body_size is None


def test_config_from_toml_reads_options_and_request_policy_tables(
    tmp_path: Path,
) -> None:
    config_path = tmp_path / 'h2corn.toml'
    config_path.write_text(
        """
port = 9010
workers = 2
max_requests = 11
max_requests_jitter = 3
timeout_worker_healthcheck = 4.5
http1 = false
grpc = true
lifespan = "on"
pidfile = "server.pid"
certfile = "server.crt"
keyfile = "server.key"
cafile = "clients.pem"
client_cert_mode = "optional"
user = "www-data"
group = "www-data"
umask = "027"
proxy_headers = true
trusted_peers = ["127.0.0.1"]
forwarded_fields = ["for", "proto", "host"]
timeout_keep_alive = 1.5
timeout_request_header = 2.5
timeout_request_body_idle = 3.5
timeout_response_stall = 4.5
timeout_h2_write = 7.5
limit_concurrency = 9
limit_connections = 11
runtime_threads = 4
timeout_lifespan_startup = 6.5
timeout_lifespan_shutdown = 7.5
websocket_per_message_deflate = false
websocket_ping_interval = 8.5
timeout_websocket_ping = 9.5
server_header = "full"
date_header = false
response_headers = ["x-demo: one", "x-extra: two"]

[[request_policies]]
path = "/example.Chat/*"
limit_request_body_size = 0
timeout_request_body_idle = 0
timeout_response_stall = 4.25
""".strip()
    )

    config = Config.from_toml(config_path)

    assert config.bind == ('127.0.0.1:9010',)
    assert config.workers == 2
    assert config.max_requests == 11
    assert config.max_requests_jitter == 3
    assert config.timeout_worker_healthcheck == 4.5
    assert config.http1 is False
    assert config.grpc is True
    assert config.pidfile == Path('server.pid')
    assert config.certfile == Path('server.crt')
    assert config.keyfile == Path('server.key')
    assert config.cafile == Path('clients.pem')
    assert config.client_cert_mode == 'optional'
    assert config.user == 'www-data'
    assert config.group == 'www-data'
    assert config.umask == 0o27
    assert config.proxy_headers is True
    assert config.forwarded_fields == ('for', 'proto', 'host')
    assert config.timeout_keep_alive == 1.5
    assert config.timeout_request_header == 2.5
    assert config.timeout_request_body_idle == 3.5
    assert config.timeout_response_stall == 4.5
    assert config.timeout_h2_write == 7.5
    assert config.limit_concurrency == 9
    assert config.limit_connections == 11
    assert config.runtime_threads == 4
    assert config.lifespan == 'on'
    assert config.timeout_lifespan_startup == 6.5
    assert config.timeout_lifespan_shutdown == 7.5
    assert config.websocket_per_message_deflate is False
    assert config.websocket_ping_interval == 8.5
    assert config.timeout_websocket_ping == 9.5
    assert config.server_header == 'full'
    assert config.date_header is False
    assert config.response_headers == ('x-demo: one', 'x-extra: two')
    assert config.request_policies == (
        RequestPolicy(
            path='/example.Chat/*',
            limit_request_body_size=0,
            timeout_request_body_idle=0,
            timeout_response_stall=4.25,
        ),
    )


def test_config_from_toml_rejects_websocket_message_size_inherit(
    tmp_path: Path,
) -> None:
    config_path = tmp_path / 'h2corn.toml'
    config_path.write_text('websocket_max_message_size = "inherit"')

    with pytest.raises(
        ValueError, match=r'websocket_max_message_size.*integer.*"none"'
    ):
        Config.from_toml(config_path)


def test_config_from_mapping_converts_request_policy_tables() -> None:
    config = Config.from_mapping({
        'request_policies': [
            {
                'path': '/upload/*',
                'limit_request_body_size': 0,
                'timeout_request_body_idle': 0,
                'timeout_response_stall': 2.5,
            }
        ]
    })

    assert config.request_policies == (
        RequestPolicy(
            path='/upload/*',
            limit_request_body_size=0,
            timeout_request_body_idle=0,
            timeout_response_stall=2.5,
        ),
    )


@pytest.mark.parametrize(
    'path',
    [
        pytest.param('upload', id='relative'),
        pytest.param('/upload?format=json', id='query'),
        pytest.param('/upload#fragment', id='fragment'),
        pytest.param('/upload*part', id='embedded-wildcard'),
        pytest.param('/upload/**', id='multiple-wildcards'),
        pytest.param('/upload/%2', id='invalid-percent-escape'),
        pytest.param('/upload/é', id='non-ascii'),
    ],
)
def test_request_policy_rejects_invalid_paths(path: str) -> None:
    with pytest.raises((TypeError, ValueError), match='request policy path'):
        RequestPolicy(
            path=path,
            limit_request_body_size=0,
            timeout_request_body_idle=0,
            timeout_response_stall=0,
        )


@pytest.mark.parametrize(
    ('field', 'value', 'error'),
    [
        ('limit_request_body_size', True, TypeError),
        ('limit_request_body_size', -1, ValueError),
        ('limit_request_body_size', 1 << 64, ValueError),
        ('timeout_request_body_idle', True, TypeError),
        ('timeout_request_body_idle', -0.1, ValueError),
        ('timeout_request_body_idle', float('nan'), ValueError),
        ('timeout_response_stall', False, TypeError),
        ('timeout_response_stall', float('inf'), ValueError),
    ],
)
def test_request_policy_uses_config_field_validators(
    field: str, value: object, error: type[Exception]
) -> None:
    values: dict[str, object] = {
        'path': '/upload',
        'limit_request_body_size': 4,
        'timeout_request_body_idle': 5.0,
        'timeout_response_stall': 6.0,
    }
    values[field] = value

    with pytest.raises(error, match=field):
        RequestPolicy(**values)  # type: ignore[arg-type]


def test_config_mapping_accepts_partial_request_policy_and_rejects_invalid_keys() -> (
    None
):
    partial = Config.from_mapping({
        'request_policies': [{'path': '/upload/*', 'limit_request_body_size': 0}]
    })
    assert partial.request_policies == (
        RequestPolicy(path='/upload/*', limit_request_body_size=0),
    )

    for table in (
        {'limit_request_body_size': 0},
        {'path': '/upload', 'limit_request_body_size': 0, 'extra': True},
    ):
        with pytest.raises(
            ValueError, match='request_policies entries require path and accept only'
        ):
            Config.from_mapping({'request_policies': [table]})


def test_config_from_env_reads_layered_values(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv('H2CORN_PORT', '9000')
    monkeypatch.setenv('H2CORN_WORKERS', '3')
    monkeypatch.setenv('H2CORN_MAX_REQUESTS', '8')
    monkeypatch.setenv('H2CORN_MAX_REQUESTS_JITTER', '2')
    monkeypatch.setenv('H2CORN_TIMEOUT_WORKER_HEALTHCHECK', '3.5')
    monkeypatch.setenv('H2CORN_HTTP1', 'false')
    monkeypatch.setenv('H2CORN_H2_EXTENDED_CONNECT', 'false')
    monkeypatch.setenv('H2CORN_GRPC', 'true')
    monkeypatch.setenv('H2CORN_PIDFILE', 'server.pid')
    monkeypatch.setenv('H2CORN_CERTFILE', 'server.crt')
    monkeypatch.setenv('H2CORN_KEYFILE', 'server.key')
    monkeypatch.setenv('H2CORN_CAFILE', 'clients.pem')
    monkeypatch.setenv('H2CORN_CLIENT_CERT_MODE', 'required')
    monkeypatch.setenv('H2CORN_USER', 'www-data')
    monkeypatch.setenv('H2CORN_GROUP', 'www-data')
    monkeypatch.setenv('H2CORN_UMASK', '027')
    monkeypatch.setenv('H2CORN_ACCESS_LOG', 'false')
    monkeypatch.setenv('H2CORN_PROXY_HEADERS', 'true')
    monkeypatch.setenv('H2CORN_TRUSTED_PEERS', '127.0.0.1,unix')
    monkeypatch.setenv('H2CORN_FORWARDED_FIELDS', 'FOR,PROTO,HOST')
    monkeypatch.setenv('H2CORN_PROXY_PROTOCOL', 'v1')
    monkeypatch.setenv('H2CORN_TIMEOUT_HANDSHAKE', '3.5')
    monkeypatch.setenv('H2CORN_TIMEOUT_KEEP_ALIVE', '1.5')
    monkeypatch.setenv('H2CORN_TIMEOUT_REQUEST_HEADER', '2.5')
    monkeypatch.setenv('H2CORN_TIMEOUT_REQUEST_BODY_IDLE', '3.5')
    monkeypatch.setenv('H2CORN_LIMIT_CONCURRENCY', '7')
    monkeypatch.setenv('H2CORN_LIMIT_CONNECTIONS', '9')
    monkeypatch.setenv('H2CORN_RUNTIME_THREADS', '5')
    monkeypatch.setenv('H2CORN_LIFESPAN', 'off')
    monkeypatch.setenv('H2CORN_TIMEOUT_LIFESPAN_STARTUP', '5.5')
    monkeypatch.setenv('H2CORN_TIMEOUT_LIFESPAN_SHUTDOWN', '6.5')
    monkeypatch.setenv('H2CORN_LIMIT_REQUEST_LINE_SIZE', '4094')
    monkeypatch.setenv('H2CORN_H2_MAX_HEADER_LIST_SIZE', '65536')
    monkeypatch.setenv('H2CORN_LIMIT_REQUEST_BODY_SIZE', '1048576')
    monkeypatch.setenv(
        'H2CORN_REQUEST_POLICIES',
        '[{ path = "/example.Chat/*", limit_request_body_size = 0, '
        'timeout_request_body_idle = 0, timeout_response_stall = 60.0 }]',
    )
    monkeypatch.setenv('H2CORN_WEBSOCKET_MAX_MESSAGE_SIZE', '2048')
    monkeypatch.setenv('H2CORN_WEBSOCKET_PER_MESSAGE_DEFLATE', 'false')
    monkeypatch.setenv('H2CORN_WEBSOCKET_PING_INTERVAL', '8.5')
    monkeypatch.setenv('H2CORN_TIMEOUT_WEBSOCKET_PING', '9.5')
    monkeypatch.setenv('H2CORN_SERVER_HEADER', 'full')
    monkeypatch.setenv('H2CORN_DATE_HEADER', 'false')
    # One header per line: a comma belongs to a header value.
    monkeypatch.setenv('H2CORN_RESPONSE_HEADERS', 'x-demo: one\nx-extra: two')

    config = Config.from_env(os.environ)

    assert config.bind == ('127.0.0.1:9000',)
    assert config.workers == 3
    assert config.max_requests == 8
    assert config.max_requests_jitter == 2
    assert config.timeout_worker_healthcheck == 3.5
    assert config.http1 is False
    assert config.h2_extended_connect is False
    assert config.grpc is True
    assert config.pidfile == Path('server.pid')
    assert config.certfile == Path('server.crt')
    assert config.keyfile == Path('server.key')
    assert config.cafile == Path('clients.pem')
    assert config.client_cert_mode == 'required'
    assert config.user == 'www-data'
    assert config.group == 'www-data'
    assert config.umask == 0o27
    assert config.access_log is False
    assert config.proxy_headers is True
    assert config.trusted_peers == ('127.0.0.1', 'unix')
    assert config.forwarded_fields == ('for', 'proto', 'host')
    assert config.proxy_protocol == 'v1'
    assert config.timeout_handshake == 3.5
    assert config.timeout_keep_alive == 1.5
    assert config.timeout_request_header == 2.5
    assert config.timeout_request_body_idle == 3.5
    assert config.limit_concurrency == 7
    assert config.limit_connections == 9
    assert config.runtime_threads == 5
    assert config.lifespan == 'off'
    assert config.timeout_lifespan_startup == 5.5
    assert config.timeout_lifespan_shutdown == 6.5
    assert config.limit_request_line_size == 4094
    assert config.h2_max_header_list_size == 65536
    assert config.limit_request_body_size == 1048576
    assert config.request_policies == (
        RequestPolicy(
            path='/example.Chat/*',
            limit_request_body_size=0,
            timeout_request_body_idle=0,
            timeout_response_stall=60.0,
        ),
    )
    assert config.websocket_max_message_size == 2048
    assert config.websocket_per_message_deflate is False
    assert config.websocket_ping_interval == 8.5
    assert config.timeout_websocket_ping == 9.5
    assert config.server_header == 'full'
    assert config.date_header is False
    assert config.response_headers == ('x-demo: one', 'x-extra: two')


def test_grpc_admission_is_opt_in_across_configuration_sources() -> None:
    assert Config().grpc is False
    assert Config.from_mapping({'grpc': True}).grpc is True
    assert Config.from_env({'H2CORN_GRPC': 'true'}).grpc is True

    _cli, _import, enabled = parse_cli(['--grpc', 'example:app'], {})
    _cli, _import, disabled = parse_cli(['--no-grpc', 'example:app'], {})

    assert enabled.grpc is True
    assert disabled.grpc is False


def test_config_from_env_applies_explicit_empty_values(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv('H2CORN_TRUSTED_PEERS', '')

    config = Config.from_env(os.environ)

    assert config.trusted_peers == ()


def test_config_from_env_accepts_csv_bind_values() -> None:
    config = Config.from_env({'H2CORN_BIND': '127.0.0.1:9000,[::1]:9000'})

    assert config.bind == ('127.0.0.1:9000', '[::1]:9000')


def test_config_from_env_rejects_websocket_message_size_inherit() -> None:
    with pytest.raises(
        ValueError, match=r'H2CORN_WEBSOCKET_MAX_MESSAGE_SIZE.*integer.*"none"'
    ):
        Config.from_env({'H2CORN_WEBSOCKET_MAX_MESSAGE_SIZE': 'inherit'})


@pytest.mark.parametrize(
    'seconds',
    [
        pytest.param(1e20, id='too-large-for-a-duration'),
        pytest.param(1e300, id='astronomically-large'),
        pytest.param(float('inf'), id='infinite'),
        pytest.param(float('nan'), id='not-a-number'),
    ],
)
def test_config_rejects_unrepresentable_durations(seconds: float) -> None:
    """Report an invalid native deadline before starting the server."""
    with pytest.raises(
        ValueError, match=r'timeout_keep_alive.*positive.*seconds.*"none"'
    ):
        Config(timeout_keep_alive=seconds)


@pytest.mark.parametrize(
    ('field', 'seconds'),
    [
        ('timeout_request_body_idle', 1e20),
        ('timeout_response_stall', 1e300),
    ],
)
def test_request_policy_rejects_unrepresentable_durations(
    field: str,
    seconds: float,
) -> None:
    values: dict[str, object] = {
        'path': '/upload',
        'limit_request_body_size': 0,
        'timeout_request_body_idle': 0.0,
        'timeout_response_stall': 0.0,
    }
    values[field] = seconds
    with pytest.raises(ValueError, match=field):
        RequestPolicy(**values)  # type: ignore[arg-type]


def test_tcp_host_named_unix_stays_tcp_across_config_updates(tmp_path: Path) -> None:
    config = Config(bind=('[unix]:0',))
    assert config.bind == ('[unix]:0',)
    assert config.with_tcp(port=80).bind == ('[unix]:80',)
    with pytest.raises(ValueError, match='single configured TCP listener'):
        Config(bind='unix:0').with_tcp(port=80)
    assert Config.from_mapping({'host': 'unix', 'port': 0}) == config
    path = tmp_path / 'service.toml'
    path.write_text('host = "[unix]"')
    layered = Config.load(env={'H2CORN_CONFIG': str(path), 'H2CORN_PORT': '0'})
    assert layered == config
    updated = dataclasses.replace(layered, workers=2)
    assert dataclasses.replace(updated, workers=1).bind == config.bind


@pytest.mark.parametrize('host', ['[[unix]]', '[ unix]', '[ ]', 'unix]', '[unix'])
def test_rejects_malformed_tcp_hosts(host: str) -> None:
    with pytest.raises(ValueError, match='invalid TCP bind target'):
        Config(bind=(f'{host}:0',))
    with pytest.raises(ValueError, match='H2CORN_HOST'):
        Config.load(env={'H2CORN_HOST': host})


def test_config_rejects_empty_unix_bind_path() -> None:
    with pytest.raises(ValueError, match='invalid unix bind target'):
        Config(bind=('unix:',))


def test_config_rejects_partial_tls_keypair() -> None:
    with pytest.raises(ValueError, match='certfile and keyfile'):
        Config(certfile='server.crt')


def test_config_rejects_tls_on_unix_listener() -> None:
    with pytest.raises(ValueError, match='TLS is supported only on TCP'):
        Config(
            bind=('unix:/tmp/h2corn.sock',),
            certfile='server.crt',
            keyfile='server.key',
        )


def test_config_rejects_mtls_without_ca_bundle() -> None:
    with pytest.raises(ValueError, match='requires cafile'):
        Config(client_cert_mode='required')


def test_config_rejects_mtls_without_tls_keypair() -> None:
    with pytest.raises(ValueError, match='requires certfile and keyfile'):
        Config(cafile='clients.pem', client_cert_mode='required')


def test_config_rejects_unused_ca_bundle() -> None:
    with pytest.raises(ValueError, match='cafile requires client_cert_mode'):
        Config(cafile='clients.pem')


def test_parse_cli_accepts_tls_options() -> None:
    cli_settings, import_settings, config = parse_cli(
        [
            '--certfile',
            'server.crt',
            '--keyfile',
            'server.key',
            '--cafile',
            'clients.pem',
            '--client-cert-mode',
            'optional',
            'example:app',
        ],
        {},
    )

    assert cli_settings == CliSettings()
    assert import_settings == ImportSettings(target='example:app')
    assert config.certfile == Path('server.crt')
    assert config.keyfile == Path('server.key')
    assert config.cafile == Path('clients.pem')
    assert config.client_cert_mode == 'optional'


def test_mount_paths_are_canonical_across_layers(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from h2corn._cli import _print_config

    assert Config(root_path='/', stripped_prefix='/') == Config()
    path = tmp_path / 'service.toml'
    path.write_text('root_path = "/portal/"\nstripped_prefix = "/outer/"')
    env = {'H2CORN_CONFIG': str(path), 'H2CORN_STRIPPED_PREFIX': '/edge//'}
    config = Config.load(env=env)
    assert (config.root_path, config.stripped_prefix) == ('/portal', '/edge')
    _, _, resolved = parse_cli(
        ['--root-path', '/inner/', '--stripped-prefix', '/public/', '--print-config'],
        env,
    )
    _print_config(resolved)
    printed = tomllib.loads(capsys.readouterr().out)
    assert printed['root_path'] == '/inner'
    assert printed['stripped_prefix'] == '/public'
    assert Config.from_mapping(printed) == resolved
    with pytest.raises(ValueError, match=r'root_path.*start with /'):
        Config(root_path='relative')
    with pytest.raises(ValueError, match=r'H2CORN_STRIPPED_PREFIX.*start with /'):
        Config.load(env={'H2CORN_STRIPPED_PREFIX': 'relative'})
    with pytest.raises(ValueError, match=r'forwarded_fields.*X-Forwarded-Prefix'):
        Config(forwarded_fields=('prefix', 'stripped-prefix'))
    with pytest.raises(ValueError, match=r'proxy_protocol.*trusted_peers'):
        Config(proxy_protocol='v2', trusted_peers=())


def test_parse_cli_accepts_forwarded_fields() -> None:
    _cli_settings, _import_settings, config = parse_cli(
        ['--proxy-headers', '--forwarded-fields', 'host,port', 'example:app'],
        {},
    )

    assert config.forwarded_fields == ('host', 'port')


def test_config_rejects_invalid_trusted_proxy_entry() -> None:
    with pytest.raises(ValueError, match='trusted_peers'):
        Config(trusted_peers=('example.invalid',))


def test_config_allows_empty_trusted_proxy_set() -> None:
    config = Config(trusted_peers=())

    assert config.trusted_peers == ()


def test_config_normalizes_forwarded_fields_and_allows_empty() -> None:
    assert Config(forwarded_fields='FOR, proto, for').forwarded_fields == (
        'for',
        'proto',
    )
    assert Config.from_mapping({'forwarded_fields': 'HOST,PORT'}).forwarded_fields == (
        'host',
        'port',
    )
    assert Config(forwarded_fields=()).forwarded_fields == ()


def test_config_rejects_unknown_forwarded_field_with_accepted_values() -> None:
    with pytest.raises(
        ValueError,
        match=r'invalid forwarded_fields entry.*for.*proto.*host.*port.*prefix.*forwarded',
    ):
        Config(forwarded_fields=('for', 'authority'))  # type: ignore[arg-type]


def test_config_rejects_mixed_forwarding_dialects() -> None:
    with pytest.raises(ValueError, match=r"forwarded.*'host'"):
        Config(forwarded_fields=('forwarded', 'host'))


def test_config_rejects_proxy_headers_that_can_believe_nothing() -> None:
    with pytest.raises(ValueError, match=r'proxy_headers requires.*forwarded_fields'):
        Config(proxy_headers=True, forwarded_fields=())


def test_config_rejects_proxy_headers_that_can_trust_no_peer() -> None:
    with pytest.raises(ValueError, match=r'proxy_headers requires.*trusted_peers'):
        Config(proxy_headers=True, trusted_peers=())


def test_forwarding_options_stay_inert_while_proxy_headers_is_off() -> None:
    """
    Both forwarding options default to a non-empty value, so a symmetric check
    on the other direction would reject the default configuration itself. A
    boundary described but not in force is also how one file serves several
    environments.
    """
    assert Config(proxy_headers=False, forwarded_fields=()).forwarded_fields == ()
    assert Config(proxy_headers=False, trusted_peers=()).trusted_peers == ()
    assert Config(forwarded_fields=('host',)).forwarded_fields == ('host',)


def test_config_normalizes_multiple_bind_entries() -> None:
    config = Config(bind=['127.0.0.1:8000', '[::1]:8000', 'unix:/tmp/h2corn.sock'])

    assert config.bind == (
        '127.0.0.1:8000',
        '[::1]:8000',
        'unix:/tmp/h2corn.sock',
    )


def test_native_config_reads_sequence_entries_without_size_callbacks() -> None:
    from h2corn._lib import prepare_config, validate_response_headers

    calls: list[str] = []

    class Cursor(Iterator[str]):
        def __init__(self, items: Iterator[str]) -> None:
            self.items = items

        def __next__(self) -> str:
            return next(self.items)

        def __length_hint__(self) -> int:
            calls.append('hint')
            return 0

    class Entries(tuple[str, ...]):
        __slots__ = ()

        def __len__(self) -> int:
            calls.append('len')
            raise KeyboardInterrupt('unexpected size callback')

        def __iter__(self) -> Iterator[str]:
            calls.append('iter')
            return Cursor(super().__iter__())

    config = Config(bind='127.0.0.1:8000', response_headers='x-demo: one')
    # Config normally stores exact tuples. Exercise the native boundary directly.
    object.__setattr__(config, 'bind', Entries(config.bind))
    object.__setattr__(config, 'response_headers', Entries(config.response_headers))
    validate_response_headers(config.response_headers)
    prepare_config(config)
    assert calls == ['iter', 'iter', 'iter']


def test_native_header_validation_propagates_iteration_errors() -> None:
    from h2corn._lib import validate_response_headers

    class Interrupted(tuple[str, ...]):
        __slots__ = ()

        def __iter__(self) -> Iterator[str]:
            yield 'x-demo: one'
            raise KeyboardInterrupt('interrupted during iteration')

    with pytest.raises(KeyboardInterrupt, match='interrupted during iteration'):
        validate_response_headers(Interrupted())


def test_config_allows_ping_timeout_with_disabled_interval() -> None:
    # Interval None is the typed off state; timeout may still be set and is
    # ignored at runtime (keep_alive is entirely off).
    config = Config(websocket_ping_interval=None, timeout_websocket_ping=1.0)
    assert config.websocket_ping_interval is None
    assert config.timeout_websocket_ping == 1.0
    # Construction and preparation succeed; no cross-field rejection.
    from h2corn._lib import prepare_config

    prepare_config(config)


def test_trusted_peer_netmask_is_normalized_before_native_extraction() -> None:
    from h2corn._lib import prepare_config

    config = Config(trusted_peers=('192.0.2.0/255.255.255.0',))
    assert config.trusted_peers == ('192.0.2.0/24',)
    prepare_config(config)
    with pytest.raises(ValueError, match='trusted_peers'):
        Config(trusted_peers=('fe80::1%eth0/64',))


def test_config_normalizes_numeric_user_and_group_strings() -> None:
    config = Config(user='1000', group='1001')

    assert config.user == 1000
    assert config.group == 1001


def test_config_rejects_unknown_mapping_keys() -> None:
    with pytest.raises(ValueError, match='unknown config keys'):
        Config.from_mapping({'proxy': {'proxy_headers': True}})


@pytest.mark.parametrize(
    'flag', ['--pid', '--limit-request-line', '--header', '--worker']
)
def test_cli_rejects_unknown_flags(
    flag: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as excinfo:
        parse_cli([f'{flag}=1', '--check-config'], {})
    assert excinfo.value.code == 2
    assert f'unrecognized arguments: {flag}=1' in capsys.readouterr().err


def test_unknown_config_names_are_rejected(tmp_path: Path) -> None:
    config_file = tmp_path / 'h2corn.toml'
    config_file.write_text('ca_certs = "clients.pem"\n')
    with pytest.raises(ValueError, match=r'^unknown config keys: ca_certs$'):
        Config.from_toml(config_file)
    with pytest.raises(
        ValueError, match=r'^unknown environment variables: H2CORN_PID$'
    ):
        Config.from_env({'H2CORN_PID': 'server.pid'})


def test_trusted_peers_wildcard_cannot_be_narrowed() -> None:
    assert Config(trusted_peers=('*',)).trusted_peers == ('*',)
    with pytest.raises(ValueError, match=r"'\*' trusts every peer"):
        Config(trusted_peers=('*', '127.0.0.1'))


def test_config_option_schema_has_unique_external_names() -> None:
    options = config_options()

    assert len({option.name for option in options}) == len(options)
    assert len({option.env_var for option in options}) == len(options)
    assert len({flag for option in options for flag in option.cli_flags}) == sum(
        len(option.cli_flags) for option in options
    )


def test_config_defaults_follow_config_option_schema() -> None:
    config = Config()

    assert config.grpc is False
    for option in config_options():
        assert getattr(config, option.name) == option.default


def test_websocket_max_message_size_defaults_to_safe_cap() -> None:
    config = Config()

    assert config.websocket_max_message_size == 16_777_216


def test_request_policy_table_defaults_to_global_body_and_stall_values() -> None:
    config = Config()

    assert config.request_policies == ()
    assert config.limit_request_body_size == 1_073_741_824
    assert config.timeout_request_body_idle == 60.0
    assert config.timeout_response_stall == 60.0

    disabled = Config(
        limit_request_body_size=None,
        timeout_request_body_idle=None,
        timeout_response_stall=None,
    )
    assert disabled.request_policies == ()
    assert disabled.limit_request_body_size is None
    assert disabled.timeout_request_body_idle is None
    assert disabled.timeout_response_stall is None


def test_config_does_not_trust_forwarding_headers_by_default() -> None:
    config = Config()

    assert config.proxy_headers is False


def test_config_defaults_grow_stream_windows_on_demand() -> None:
    config = Config()

    assert config.h2_initial_stream_window_size is None
    assert config.h2_initial_connection_window_size == 8 * 1024 * 1024


def test_config_rejects_stream_window_larger_than_connection_window() -> None:
    with pytest.raises(
        ValueError,
        match=(
            "h2_initial_stream_window_size '8388608' exceeds "
            "h2_initial_connection_window_size '1048576': "
            'a stream window cannot exceed its connection window'
        ),
    ):
        Config(
            h2_initial_stream_window_size=8 * 1024 * 1024,
            h2_initial_connection_window_size=1024 * 1024,
        )


def test_config_rejects_websocket_message_size_inherit() -> None:
    with pytest.raises(
        ValueError, match=r'websocket_max_message_size.*integer.*"none"'
    ):
        Config.from_mapping({'websocket_max_message_size': 'inherit'})


def test_load_resolves_the_same_server_options_as_the_cli(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / 'service.toml'
    path.write_text(
        'host = "::1"\nworkers = 1\npidfile = "old.pid"\n'
        'response_headers = ["x-stage: default"]\naccess_log = false\n'
    )
    env = {
        'H2CORN_CONFIG': str(path),
        'H2CORN_PORT': '0',
        'H2CORN_WORKERS': '2',
        'H2CORN_UNSET': 'pidfile',
        'H2CORN_RESPONSE_HEADERS': 'x-stage: env',
    }
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    expected = Config(
        bind=('[::1]:0',),
        workers=2,
        response_headers=('x-stage: env',),
        access_log=False,
    )
    assert Config.load() == parse_cli(['--print-config'], env)[2] == expected
    assert Config.load(env={}) == Config()
    assert Config.from_toml(path).pidfile == Path('old.pid')
    assert Config.from_env(env).bind == ('127.0.0.1:0',)
    env['H2CORN_CONFIG'] = ''
    assert parse_cli(['-c', str(path), '--print-config'], env)[2] == expected
    env.update(H2CORN_FACTORY='bad', H2CORN_APP_DIR='', H2CORN_ENV_FILE='')
    loaded = assert_type(Config.load(path, env=env), Config)
    assert loaded == expected
    named = assert_type(_NamedConfig.load(path, env=env), _NamedConfig)
    assert named.label == 'custom'


def test_cross_source_requirements_use_the_effective_config(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / 'tls.toml'
    path.write_text('certfile = "cert.pem"')
    env = {'H2CORN_CONFIG': str(path), 'H2CORN_KEYFILE': 'key.pem'}
    tls = Config.load(env=env)
    assert tls == Config(certfile='cert.pem', keyfile='key.pem')
    assert Config.load(path, env={'H2CORN_UNSET': 'certfile'}) == Config()
    env['H2CORN_MAX_REQUESTS_JITTER'] = '5'
    _, _, effective = parse_cli(['--check-config', '--max-requests', '100'], env)
    assert effective == dataclasses.replace(
        tls, max_requests=100, max_requests_jitter=5
    )
    with pytest.raises(SystemExit):
        parse_cli(['--check-config', '--unset', 'keyfile'], env)
    error = capsys.readouterr().err
    assert 'tls.toml: certfile' in error and '--unset (keyfile)' in error


def test_load_rejects_invalid_lower_sources(tmp_path: Path) -> None:
    path = tmp_path / 'broken.toml'
    path.write_text('workers = 0')
    with pytest.raises(ValueError, match=r'broken\.toml: workers'):
        Config.load(path, env={'H2CORN_WORKERS': '1'})
    path.write_text('bind = ["127.0.0.1:8080"]\nport = 80')
    with pytest.raises(ValueError, match='bind cannot be combined'):
        Config.load(path, env={'H2CORN_BIND': '127.0.0.1:9000'})
    path.write_text('bind = ["localhost:0", "localhost:0"]')
    with pytest.raises(ValueError, match='duplicate'):
        Config.load(path, env={'H2CORN_BIND': '127.0.0.1:9000'})
    path.write_text('bind = ["fd://3"]')
    with pytest.raises(ValueError, match=r'H2CORN_PORT.*single.*broken\.toml: bind'):
        Config.load(path, env={'H2CORN_PORT': '80'})


def test_cli_parser_defaults_and_flags_follow_config_option_schema() -> None:
    parser = build_parser()
    option_actions = {
        option.name: next(
            action
            for action in parser._actions
            if set(option.cli_flags).issubset(action.option_strings)
            or any(flag in action.option_strings for flag in option.cli_flags)
        )
        for option in config_options()
    }

    for option in config_options():
        action = option_actions[option.name]
        help_text = option.help_text()
        assert action.default == option.default
        assert action.help == help_text
        assert '`' not in help_text
        assert '][' not in help_text
        assert '\n' not in help_text
        assert '**' not in help_text.replace('2**64', '')
        if option.metadata.cli_action == 'bool':
            assert isinstance(action, argparse.BooleanOptionalAction)
        else:
            assert action.choices == option.metadata.cli_choices
            assert action.metavar == option.metadata.cli_metavar


@pytest.mark.parametrize(
    ('env', 'flags', 'expected_bind'),
    [
        pytest.param(
            {'H2CORN_PORT': '9020'},
            ['--port', '9020'],
            ('192.0.2.1:9020',),
            id='preserve-toml-host',
        ),
        pytest.param(
            {'H2CORN_HOST': '198.51.100.7'},
            ['--host', '198.51.100.7'],
            ('198.51.100.7:9010',),
            id='preserve-toml-port',
        ),
    ],
)
def test_parse_cli_preserves_unoverridden_toml_bind_component(
    tmp_path: Path,
    env: dict[str, str],
    flags: list[str],
    expected_bind: tuple[str, ...],
) -> None:
    config_path = tmp_path / 'h2corn.toml'
    config_path.write_text('bind = ["192.0.2.1:9010"]')

    cli_settings, import_settings, env_config = parse_cli(
        ['--config', str(config_path), 'example:app'],
        env,
    )
    _cli_settings, _import_settings, cli_config = parse_cli(
        ['--config', str(config_path), *flags, 'example:app'],
        {},
    )
    assert cli_settings == CliSettings()
    assert import_settings == ImportSettings(target='example:app')
    assert env_config.bind == expected_bind
    assert cli_config.bind == expected_bind


def test_request_policy_environment_and_cli_precedence(tmp_path: Path) -> None:
    config_path = tmp_path / 'h2corn.toml'
    config_path.write_text(
        """
[[request_policies]]
path = "/from-toml"
limit_request_body_size = 10
timeout_request_body_idle = 11.0
timeout_response_stall = 12.0
""".strip()
    )
    env = {
        'H2CORN_REQUEST_POLICIES': (
            '[{ path = "/from-env", limit_request_body_size = 20, '
            'timeout_request_body_idle = 21.0, timeout_response_stall = 22.0 }]'
        )
    }

    _cli, _import, from_env = parse_cli(
        ['--config', str(config_path), 'example:app'],
        env,
    )
    assert tuple(policy.path for policy in from_env.request_policies) == ('/from-env',)

    _cli, _import, from_cli = parse_cli(
        [
            '--config',
            str(config_path),
            '--request-policy',
            '{ path = "/first", limit_request_body_size = 30, timeout_request_body_idle = 31.0, timeout_response_stall = 32.0 }',
            '--request-policy',
            '{ path = "/second", limit_request_body_size = 40, timeout_request_body_idle = 41.0, timeout_response_stall = 42.0 }',
            'example:app',
        ],
        env,
    )
    assert tuple(policy.path for policy in from_cli.request_policies) == (
        '/first',
        '/second',
    )


def test_check_config_accepts_partial_request_policy_and_rejects_missing_path(
    tmp_path: Path,
) -> None:
    partial_path = tmp_path / 'partial.toml'
    partial_path.write_text(
        """
[[request_policies]]
path = "/upload/*"
limit_request_body_size = 0
""".strip()
    )
    _cli, _import, parsed = parse_cli(
        ['--check-config', '--config', str(partial_path)], {}
    )
    assert parsed.request_policies == (
        RequestPolicy(path='/upload/*', limit_request_body_size=0),
    )

    missing_path = tmp_path / 'missing-path.toml'
    missing_path.write_text(
        """
[[request_policies]]
limit_request_body_size = 0
""".strip()
    )

    with pytest.raises(SystemExit) as raised:
        parse_cli(['--check-config', '--config', str(missing_path)], {})

    assert raised.value.code == 2


def test_check_config_rejects_unrepresentable_policy_before_importing_target(
    capsys: pytest.CaptureFixture[str],
) -> None:
    from h2corn._cli import run_cli

    with pytest.raises(SystemExit) as raised:
        run_cli(
            lambda *_: pytest.fail('check-config must not load the application'),
            [
                '--check-config',
                '--request-policy',
                '{ path = "/upload", limit_request_body_size = 0, timeout_request_body_idle = 1e300, timeout_response_stall = 0 }',
                'missing_application:app',
            ],
            {},
        )

    assert raised.value.code == 2
    assert 'timeout_request_body_idle' in capsys.readouterr().err


def test_parse_cli_rejects_websocket_message_size_inherit() -> None:
    with pytest.raises(SystemExit) as raised:
        parse_cli(['--websocket-max-message-size', 'inherit', 'example:app'], {})

    assert raised.value.code == 2


def test_parse_cli_reports_configuration_file_errors_through_the_full_parser(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    config_path = tmp_path / 'broken.toml'
    config_path.write_text('workers = 0')

    with pytest.raises(SystemExit) as raised:
        parse_cli(['--config', str(config_path), 'example:app'], {})

    assert raised.value.code == 2
    stderr = capsys.readouterr().err
    assert stderr.startswith('usage: h2corn ')
    assert str(config_path) in stderr
    assert 'workers' in stderr


def test_parse_cli_reports_cli_configuration_errors_without_a_traceback(
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as raised:
        parse_cli(['--workers', '0', 'example:app'], {})

    assert raised.value.code == 2
    stderr = capsys.readouterr().err
    assert stderr.startswith('usage: h2corn ')
    assert 'workers' in stderr


def test_parse_cli_accepts_factory_flag() -> None:
    cli_settings, import_settings, config = parse_cli(
        ['--factory', 'example:create_app'],
        {},
    )

    assert cli_settings == CliSettings()
    assert import_settings == ImportSettings(target='example:create_app', factory=True)
    assert isinstance(config, Config)


def test_parse_cli_accepts_app_dir() -> None:
    cli_settings, import_settings, config = parse_cli(
        ['--app-dir', 'src', 'example:app'],
        {},
    )

    assert cli_settings == CliSettings()
    assert import_settings == ImportSettings(
        target='example:app',
        app_dir=Path('src').resolve(),
    )
    assert isinstance(config, Config)


def test_parse_cli_accepts_env_file() -> None:
    cli_settings, import_settings, config = parse_cli(
        ['--env-file', '.env', 'example:app'],
        {},
    )

    assert cli_settings == CliSettings()
    assert import_settings == ImportSettings(
        target='example:app',
        env_file=Path('.env').resolve(),
    )
    assert isinstance(config, Config)


def test_cli_loads_import_settings_from_environment(tmp_path: Path) -> None:
    env = {
        'H2CORN_FACTORY': 'yes',
        'H2CORN_APP_DIR': str(tmp_path / 'src'),
        'H2CORN_ENV_FILE': str(tmp_path / 'dev.env'),
    }
    _, app, _ = parse_cli(['example:create_app'], env)
    assert app == ImportSettings(
        target='example:create_app',
        factory=True,
        app_dir=tmp_path / 'src',
        env_file=tmp_path / 'dev.env',
    )
    _, overridden, _ = parse_cli(
        ['--no-factory', '--app-dir', 'other', '--env-file', '.env', 'example:app'],
        env,
    )
    assert overridden == ImportSettings(
        target='example:app',
        app_dir=Path('other').resolve(),
        env_file=Path('.env').resolve(),
    )
    assert Config.from_env(env) == Config()


def test_invalid_factory_environment_names_the_option(
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as raised:
        parse_cli(['example:create_app'], {'H2CORN_FACTORY': 'maybe'})
    assert raised.value.code == 2
    assert 'H2CORN_FACTORY: expected true or false' in capsys.readouterr().err


@pytest.mark.parametrize(
    'shortcuts',
    [('H2CORN_HOST',), ('H2CORN_PORT',), ('H2CORN_HOST', 'H2CORN_PORT')],
)
def test_bind_environment_rejects_tcp_shortcuts(
    shortcuts: tuple[str, ...],
    capsys: pytest.CaptureFixture[str],
) -> None:
    env = {'H2CORN_BIND': '127.0.0.1:9001'} | dict.fromkeys(shortcuts, 'not parsed')
    with pytest.raises(ValueError, match='H2CORN_BIND cannot be combined') as error:
        Config.from_env(env)
    with pytest.raises(SystemExit) as excinfo:
        parse_cli(['--print-config'], env)
    assert excinfo.value.code == 2
    captured = capsys.readouterr()
    assert not captured.out
    for variable in shortcuts:
        assert variable in str(error.value)
        assert variable in captured.err


def test_bind_environment_ignores_unprefixed_variables() -> None:
    env = {'H2CORN_BIND': '127.0.0.1:9001', 'HOST': 'inherited', 'PORT': 'invalid'}
    assert Config.from_env(env).bind == ('127.0.0.1:9001',)


def test_parse_cli_accepts_check_config_flag() -> None:
    cli_settings, import_settings, config = parse_cli(
        ['--check-config', 'example:app'],
        {},
    )

    assert cli_settings == CliSettings(check_config=True)
    assert import_settings == ImportSettings(target='example:app')
    assert isinstance(config, Config)


def test_print_config_round_trips_every_control_character() -> None:
    """`--print-config` output must parse back as TOML.

    TOML forbids raw control characters and gives only some of them a
    shorthand escape, so anything else needs `\\uXXXX`.
    """
    from h2corn._cli import _toml_literal

    for code in (*range(0x20), 0x7F, 0x2028, 0x1F600):
        value = f'a{chr(code)}b'
        parsed = tomllib.loads(f'key = {_toml_literal(value)}')
        assert parsed['key'] == value, f'U+{code:04X} did not round-trip'


def test_print_config_round_trips_request_policy_inline_tables(
    capsys: pytest.CaptureFixture[str],
) -> None:
    from h2corn._cli import _print_config

    config = Config(
        request_policies=(
            RequestPolicy(
                path='/example.Chat/*',
                limit_request_body_size=0,
                timeout_request_body_idle=0,
                timeout_response_stall=60.0,
            ),
            RequestPolicy(
                path='/upload/%2F',
                limit_request_body_size=4096,
                timeout_request_body_idle=2.5,
                timeout_response_stall=0,
            ),
        )
    )

    _print_config(config)

    printed = capsys.readouterr().out
    assert tomllib.loads(printed)['request_policies'] == [
        {
            'path': '/example.Chat/*',
            'limit_request_body_size': 0,
            'timeout_request_body_idle': 0.0,
            'timeout_response_stall': 60.0,
        },
        {
            'path': '/upload/%2F',
            'limit_request_body_size': 4096,
            'timeout_request_body_idle': 2.5,
            'timeout_response_stall': 0.0,
        },
    ]
    assert Config.from_mapping(tomllib.loads(printed)) == config


def test_parse_cli_accepts_print_config_flag() -> None:
    cli_settings, import_settings, config = parse_cli(
        ['--print-config', 'example:app'],
        {},
    )

    assert cli_settings == CliSettings(print_config=True)
    assert import_settings == ImportSettings(target='example:app')
    assert isinstance(config, Config)


def test_parse_cli_accepts_check_config_without_target() -> None:
    cli_settings, import_settings, config = parse_cli(
        ['--check-config'],
        {},
    )

    assert cli_settings == CliSettings(check_config=True)
    assert import_settings == ImportSettings(target=None)
    assert isinstance(config, Config)


@pytest.mark.parametrize('action', ['--help', '--version'])
def test_cli_recovery_ignores_environment_and_config(
    action: str, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    def output(args: list[str], env: dict[str, str]) -> str:
        with pytest.raises(SystemExit) as exc:
            parse_cli(args, env)
        assert exc.value.code == 0
        return capsys.readouterr().out

    assert output(
        ['-c', str(tmp_path / 'missing'), action],
        {
            'H2CORN_FACTORY': 'yes',
            'H2CORN_WORKERS': 'two',
        },
    ) == output([action], {})


def test_parse_cli_version_exits_without_target(
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as exc:
        parse_cli(['--version'], {})

    assert exc.value.code == 0
    assert capsys.readouterr().out.startswith('h2corn ')


def test_parse_cli_accepts_print_config_without_target() -> None:
    cli_settings, import_settings, config = parse_cli(
        ['--print-config'],
        {},
    )

    assert cli_settings == CliSettings(print_config=True)
    assert import_settings == ImportSettings(target=None)
    assert isinstance(config, Config)


def test_parse_cli_accepts_reload_flag() -> None:
    cli_settings, import_settings, config = parse_cli(
        ['--reload', 'example:app'],
        {},
    )

    assert cli_settings == CliSettings(reload=True)
    assert import_settings == ImportSettings(target='example:app')
    assert isinstance(config, Config)


def test_parse_cli_accepts_reload_dirs() -> None:
    cli_settings, import_settings, config = parse_cli(
        ['--reload', '--reload-dir', 'src', '--reload-dir', 'locale', 'example:app'],
        {},
    )

    assert cli_settings == CliSettings(
        reload=True,
        reload_dirs=(Path('src').resolve(), Path('locale').resolve()),
    )
    assert import_settings == ImportSettings(target='example:app')
    assert isinstance(config, Config)


def test_parse_cli_accepts_pidfile_path() -> None:
    cli_settings, import_settings, config = parse_cli(
        ['--pidfile', 'server.pid', 'example:app'],
        {},
    )

    assert cli_settings == CliSettings()
    assert import_settings == ImportSettings(target='example:app')
    assert config.pidfile == Path('server.pid')


def test_parse_cli_accepts_user_group_and_umask() -> None:
    cli_settings, import_settings, config = parse_cli(
        [
            '--user',
            'www-data',
            '--group',
            'www-data',
            '--umask',
            '027',
            'example:app',
        ],
        {},
    )

    assert cli_settings == CliSettings()
    assert import_settings == ImportSettings(target='example:app')
    assert config.user == 'www-data'
    assert config.group == 'www-data'
    assert config.umask == 0o27


@pytest.mark.parametrize(
    ('args', 'reason'),
    [
        (['--reload', '--workers', '2'], '--reload requires --workers to be 1'),
        (
            ['--reload', '--check-config'],
            '--reload cannot be combined with --check-config',
        ),
        (['--reload-exclude', 'tests'], '--reload-exclude require --reload'),
        (
            ['--reload-dir', 'src'],
            '--reload-dir, --reload-include, and --reload-exclude require --reload',
        ),
    ],
    ids=[
        'multiple-workers',
        'check-config',
        'exclude-without-reload',
        'dir-without-reload',
    ],
)
def test_parse_cli_rejects_reload_conflicts(
    args: list[str], reason: str, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as raised:
        parse_cli([*args, 'example:app'], {})
    assert raised.value.code == 2
    assert reason in capsys.readouterr().err


def test_parse_cli_accepts_reload_patterns() -> None:
    cli_settings, import_settings, config = parse_cli(
        [
            '--reload',
            '--reload-include',
            '*.mo',
            '--reload-include',
            '*.html',
            '--reload-exclude',
            'tests',
            '--reload-exclude',
            'scripts',
            'example:app',
        ],
        {},
    )

    assert cli_settings == CliSettings(
        reload=True,
        reload_includes=('*.mo', '*.html'),
        reload_excludes=('tests', 'scripts'),
    )
    assert import_settings == ImportSettings(target='example:app')
    assert isinstance(config, Config)


def test_cli_lists_replace_inherited_values(tmp_path: Path) -> None:
    config_file = tmp_path / 'h2corn.toml'
    config_file.write_text(
        'response_headers = ["x-toml: one"]\n'
        'trusted_peers = ["192.0.2.1"]\n'
        'forwarded_fields = ["for"]\n'
    )
    env = {
        'H2CORN_CONFIG': str(config_file),
        'H2CORN_RESPONSE_HEADERS': 'x-env: two',
        'H2CORN_TRUSTED_PEERS': '192.0.2.2',
        'H2CORN_FORWARDED_FIELDS': 'forwarded',
    }
    _, _, inherited = parse_cli(['--print-config'], env)
    assert inherited.response_headers == ('x-env: two',)
    assert inherited.trusted_peers == ('192.0.2.2',)
    assert inherited.forwarded_fields == ('forwarded',)

    _, _, overridden = parse_cli(
        [
            '--print-config',
            '--response-header',
            'x-cli: three',
            '--response-header',
            'cache-control: public, max-age=60',
            '--trusted-peers',
            '127.0.0.1,::1',
            '--trusted-peers',
            'unix',
            '--forwarded-fields',
            'host,port',
            '--forwarded-fields',
            'prefix',
        ],
        env,
    )
    assert overridden.response_headers == (
        'x-cli: three',
        'cache-control: public, max-age=60',
    )
    assert overridden.trusted_peers == ('127.0.0.1', '::1', 'unix')
    assert overridden.forwarded_fields == ('host', 'port', 'prefix')


def test_parse_cli_rejects_host_port_override_for_multi_bind_base(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    config_path = tmp_path / 'h2corn.toml'
    config_path.write_text('bind = ["127.0.0.1:9010", "127.0.0.1:9011"]')

    with pytest.raises(SystemExit) as raised:
        parse_cli(
            ['--config', str(config_path), '--port', '9020', 'example:app'],
            {},
        )
    assert raised.value.code == 2
    assert '--port requires a single configured TCP listener' in capsys.readouterr().err


def test_parse_cli_rejects_env_listener_convenience_override_for_multi_bind_base(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    config_path = tmp_path / 'h2corn.toml'
    config_path.write_text('bind = ["127.0.0.1:9010", "127.0.0.1:9011"]')

    with pytest.raises(SystemExit) as raised:
        parse_cli(
            ['--config', str(config_path), 'example:app'],
            {'H2CORN_PORT': '9020'},
        )
    assert raised.value.code == 2
    assert (
        'H2CORN_PORT requires a single configured TCP listener'
        in capsys.readouterr().err
    )


def test_repeating_a_port_zero_bind_is_rejected() -> None:
    """
    Listeners that ask for port 0 share the one port the kernel assigns, so a
    repeated `host:0` is the same listener twice and the second bind fails
    with EADDRINUSE. Distinct hosts on port 0 remain the supported case.
    """
    with pytest.raises(ValueError, match='duplicate bind entry'):
        Config(bind=('127.0.0.1:0', '127.0.0.1:0'))

    assert Config(bind=('127.0.0.1:0', '[::1]:0')).bind == ('127.0.0.1:0', '[::1]:0')


def test_response_header_values_may_contain_commas(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    A comma is ordinary inside a header value, so response headers are one
    per line rather than comma-separated: splitting on commas turned
    `cache-control: public, max-age=60` into two entries, the second of which
    was not a header at all and failed validation.
    """
    monkeypatch.setenv(
        'H2CORN_RESPONSE_HEADERS', 'cache-control: public, max-age=60\nx-demo: 1'
    )
    from_env = Config.from_env(os.environ)
    assert from_env.response_headers == (
        'cache-control: public, max-age=60',
        'x-demo: 1',
    )

    # A lone string is one header, matching how the CLI's repeated --response-header
    # flag and an explicit tuple both behave.
    assert Config(response_headers='cache-control: public, max-age=60').response_headers
    assert Config(
        response_headers='cache-control: public, max-age=60'
    ).response_headers == ('cache-control: public, max-age=60',)


def test_configuration_errors_identify_the_supplied_spelling(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(ValueError, match=r'H2CORN_ACCESS_LOG.*true.*false.*yes.*no'):
        Config.from_env({'H2CORN_ACCESS_LOG': 'maybe'})
    with pytest.raises(ValueError, match=r'H2CORN_LIMIT_CONCURRENCY.*"none"'):
        Config.from_env({'H2CORN_LIMIT_CONCURRENCY': '0'})
    with pytest.raises(SystemExit) as raised:
        parse_cli(['--check-config', '-w', '0'], {})
    assert raised.value.code == 2
    assert '-w must be at least 1' in capsys.readouterr().err
    path = tmp_path / 'h2corn.toml'
    path.write_text('workers = "oops"\n')
    with pytest.raises(ValueError, match=r'workers.*integer'):
        Config.from_toml(path)


def test_cli_preserves_request_policy_field_error(
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as raised:
        parse_cli(['--check-config', '--request-policy', '{path="/a", bad=1}'], {})
    assert raised.value.code == 2
    assert '--request-policy' in (error := capsys.readouterr().err)
    assert 'unknown: bad' in error


def test_request_policy_toml_error_has_fragment_coordinates() -> None:
    with pytest.raises(
        tomllib.TOMLDecodeError, match=r'H2CORN_REQUEST_POLICIES.*column 1\)'
    ):
        Config.from_env({'H2CORN_REQUEST_POLICIES': 'not TOML'})


def test_enum_and_octal_errors_describe_accepted_values() -> None:
    with pytest.raises(ValueError, match=r'log_format.*text.*json'):
        Config(log_format='yaml')  # type: ignore[arg-type]
    with pytest.raises(ValueError, match=r'unix_permissions.*0o777'):
        Config(unix_permissions=0o1000)


def test_config_validates_string_inputs_and_header_syntax_eagerly() -> None:
    with pytest.raises(TypeError, match=r'root_path.*str'):
        Config(root_path=123)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match=r'host.*str'):
        Config().with_tcp(host=123)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match=r'host.*empty'):
        Config().with_tcp(host='')
    with pytest.raises(ValueError, match=r'response_headers.*name: value'):
        Config(response_headers=('missing colon',))


def test_bad_process_identity_fails_check_config_without_starting(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    if sys.platform == 'win32':
        pytest.skip('process identity lookup requires POSIX')
    import pwd

    def no_account(name: str) -> None:
        raise KeyError(name)

    def no_start(*_: object) -> None:
        pytest.fail('--check-config must not start serving')

    monkeypatch.setattr(pwd, 'getpwnam', no_account)
    with pytest.raises(SystemExit) as raised:
        run_cli(no_start, ['--check-config', '--user', 'unknown'], {})
    assert raised.value.code == 2
    assert '--user' in capsys.readouterr().err


def test_print_config_preserves_octal_modes(capsys: pytest.CaptureFixture[str]) -> None:
    def no_start(*_: object) -> None:
        pytest.fail('--print-config must not start serving')

    run_cli(no_start, ['--print-config', '--umask', '027'], {})
    printed = capsys.readouterr().out
    assert 'umask = 0o27' in printed
    assert Config.from_mapping(tomllib.loads(printed)).umask == 0o27


def test_request_policy_none_disables_across_configuration_sources(
    tmp_path: Path,
) -> None:
    expected = RequestPolicy(
        path='/upload/*',
        limit_request_body_size=0,
        timeout_request_body_idle=0,
        timeout_response_stall=0,
    )
    assert (
        RequestPolicy(
            path='/upload/*',
            limit_request_body_size='none',
            timeout_request_body_idle='none',
            timeout_response_stall='none',
        )
        == expected
    )

    body = (
        'path = "/upload/*", limit_request_body_size = "none", '
        'timeout_request_body_idle = "none", timeout_response_stall = "none"'
    )
    env = {'H2CORN_REQUEST_POLICIES': f'[{{ {body} }}]'}
    path = tmp_path / 'h2corn.toml'
    path.write_text(f'request_policies = [{{ {body} }}]')
    assert Config.from_toml(path).request_policies == (expected,)
    assert Config.from_env(env).request_policies == (expected,)
    assert parse_cli(['--request-policy', f'{{ {body} }}', 'example:app'], {})[
        2
    ].request_policies == (expected,)
    assert RequestPolicy(path='/upload/*').limit_request_body_size is None


def test_unset_optional_paths_and_principals_follows_precedence(tmp_path: Path) -> None:
    path = tmp_path / 'h2corn.toml'
    path.write_text(
        'certfile = "none"\nkeyfile = "key.pem"\ncafile = "ca.pem"\n'
        'client_cert_mode = "optional"\npidfile = "h2corn.pid"\nuser = "none"\ngroup = 7\n'
    )
    args = ['--config', str(path), 'example:app']
    base = parse_cli(args, {})[2]
    assert base.certfile == Path('none')
    assert base.user == 'none'
    env = {
        'H2CORN_UNSET': 'certfile, keyfile, cafile, user',
        'H2CORN_CLIENT_CERT_MODE': 'none',
        'H2CORN_PIDFILE': 'elsewhere.pid',
    }
    config = parse_cli(
        [
            *args,
            '--unset',
            'pidfile',
            '--unset',
            'group',
            '--user',
            'restored',
        ],
        env,
    )[2]
    assert config.certfile is None
    assert config.keyfile is None
    assert config.cafile is None
    assert config.pidfile is None
    assert config.user == 'restored'
    assert config.group is None
    assert Config.from_env({'H2CORN_UNSET': 'pidfile'}).pidfile is None
    assert Config.from_env({'H2CORN_PIDFILE': 'none'}).pidfile == Path('none')
    assert parse_cli(['--user', 'none', 'example:app'], {})[2].user == 'none'


@pytest.mark.parametrize(
    ('args', 'env', 'expected'),
    [
        (['--unset', 'workers'], {}, ('--unset', 'workers', 'pidfile')),
        ([], {'H2CORN_UNSET': 'missing'}, ('H2CORN_UNSET', 'missing', 'pidfile')),
        ([], {'H2CORN_UNSET': ''}, ('H2CORN_UNSET', 'pidfile')),
        (
            ['-u', 'alice', '--unset', 'user'],
            {},
            ('--unset', '-u', 'user'),
        ),
        (
            [],
            {'H2CORN_UNSET': 'pidfile', 'H2CORN_PIDFILE': 'server.pid'},
            ('H2CORN_UNSET', 'H2CORN_PIDFILE', 'pidfile'),
        ),
    ],
)
def test_unset_rejects_bad_names_and_same_source_conflicts(
    args: list[str],
    env: dict[str, str],
    expected: tuple[str, ...],
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as raised:
        parse_cli([*args, 'example:app'], env)
    assert raised.value.code == 2
    error = capsys.readouterr().err
    for text in expected:
        assert text in error


def test_optional_octal_values_disable_and_round_trip(tmp_path: Path) -> None:
    path = tmp_path / 'h2corn.toml'
    path.write_text('unix_permissions = 0o660\numask = 0o022\n')
    args = ['--config', str(path), 'example:app']
    env = {'H2CORN_UNIX_PERMISSIONS': 'NoNe', 'H2CORN_UMASK': '0027'}
    config = parse_cli(args, env)[2]
    assert config.unix_permissions is None
    assert config.umask == 0o27
    config = parse_cli([*args, '--umask', 'none', '--unix-permissions', '000'], env)[2]
    assert config.umask is None
    assert config.unix_permissions == 0
    path.write_text('unix_permissions = "none"\numask = "none"\n')
    config = Config.from_toml(path)
    assert config.unix_permissions is None
    assert config.umask is None


@pytest.mark.parametrize(
    ('name', 'config'),
    [
        ('certfile', lambda: Config(certfile='')),
        ('keyfile', lambda: Config(keyfile='')),
        ('cafile', lambda: Config(cafile='')),
        ('pidfile', lambda: Config(pidfile='')),
    ],
)
def test_empty_config_path_does_not_become_current_directory(
    name: str, config: 'Callable[[], Config]'
) -> None:
    with pytest.raises(ValueError, match=rf'{name}.*must not be empty'):
        config()
    with pytest.raises(ValueError, match=rf'{name}.*must not be empty'):
        Config.from_mapping({name: ''})
    with pytest.raises(ValueError, match=rf'H2CORN_{name.upper()}.*must not be empty'):
        Config.from_env({f'H2CORN_{name.upper()}': ''})


@pytest.mark.parametrize(
    ('args', 'env', 'label'),
    [
        (['-c', ''], {}, '-c'),
        ([], {'H2CORN_CONFIG': ''}, 'H2CORN_CONFIG'),
        (['--reload', '--reload-dir', ''], {}, '--reload-dir'),
        (['--pidfile', ''], {}, '--pidfile'),
        (['--app-dir', ''], {}, '--app-dir'),
        ([], {'H2CORN_APP_DIR': ''}, 'H2CORN_APP_DIR'),
        (['--env-file', ''], {}, '--env-file'),
        ([], {'H2CORN_ENV_FILE': ''}, 'H2CORN_ENV_FILE'),
    ],
)
def test_cli_rejects_empty_filesystem_paths(
    args: list[str],
    env: dict[str, str],
    label: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as raised:
        parse_cli([*args, 'example:app'], env)
    assert raised.value.code == 2
    assert f'{label}: path must not be empty' in capsys.readouterr().err


def test_max_requests_plus_jitter_must_fit_u64() -> None:
    from h2corn._config import _U64_MAX

    Config(max_requests=_U64_MAX - 5, max_requests_jitter=5)
    with pytest.raises(ValueError, match=r'max_requests.*max_requests_jitter'):
        Config(max_requests=_U64_MAX, max_requests_jitter=1)


def test_terminate_and_close_process_handles_unstarted_process() -> None:
    import multiprocessing

    from h2corn._supervisor import _terminate_and_close_process

    process = multiprocessing.get_context('spawn').Process(target=lambda: None)
    _terminate_and_close_process(process)
