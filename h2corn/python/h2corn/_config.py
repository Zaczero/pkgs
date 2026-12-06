from __future__ import annotations

import importlib.util
import ipaddress
import math
import os
import socket
import string
import sys
from collections.abc import Callable, Iterable, Mapping
from dataclasses import MISSING, InitVar, dataclass, field, fields
from functools import cache
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Any,
    Literal,
    TypeVar,
    cast,
    dataclass_transform,
    get_args,
    overload,
)

from h2corn.types import (
    ClientCertMode,
    ForwardedField,
    LifespanMode,
    LogFormat,
    LoopImpl,
    ProxyProtocolMode,
    ServerHeaderMode,
)

if TYPE_CHECKING:
    from typing import Self

_CliAction = Literal['bool', 'append']
_StringCollection = tuple[object, ...] | list[object] | set[object] | frozenset[object]
_StringTupleValue = str | _StringCollection | None
_PathValue = str | os.PathLike[str] | Path | None
_PrincipalValue = str | int | None
_BindValue = str | _StringCollection | None
_PROXY_PROTOCOL_MODES = get_args(ProxyProtocolMode)
_LOG_FORMATS = get_args(LogFormat)
_LIFESPAN_MODES = get_args(LifespanMode)
_SERVER_HEADER_MODES = get_args(ServerHeaderMode)
_CLIENT_CERT_MODES = get_args(ClientCertMode)
_LOOP_IMPLS = get_args(LoopImpl)
CONFIG_PATH_ENV_VAR = 'H2CORN_CONFIG'
_OPTION_METADATA_KEY = 'h2corn_option'
_H2_MIN_FRAME_SIZE = 16_384
_H2_MAX_FRAME_SIZE = 16_777_215
_H2_MIN_WINDOW_SIZE = 65_535
_H2_MAX_WINDOW_SIZE = 2_147_483_647
_U32_MAX = (1 << 32) - 1
_U64_MAX = (1 << 64) - 1
DEFAULT_BIND = ('127.0.0.1:8000',)


class _DefaultBind(tuple[str, ...]):
    __slots__ = ()


# Distinct sentinel tuple so `Config(bind=DEFAULT_BIND, port=9000)` is detected
# as an explicit `bind` argument rather than conflated with the default.
_DEFAULT_BIND_SENTINEL: tuple[str, ...] = _DefaultBind(DEFAULT_BIND)
# `host` and `port` are not options in their own right -- they compose into
# `bind` -- so both ingresses have to convert them by hand. One table, so the
# environment and a parsed mapping cannot disagree about what `port` accepts.
CONVENIENCE_PARSERS: Mapping[str, Callable[[str], object]] = {'host': str, 'port': int}
CONVENIENCE_KEYS = frozenset(CONVENIENCE_PARSERS)
_Normalize = Callable[[Any], Any]
_Parse = Callable[[str], Any]
_T = TypeVar('_T')
_InputT = TypeVar('_InputT')
_ClassT = TypeVar('_ClassT')


def _identity(value: Any) -> Any:
    return value


def _parse_bool(value: str) -> bool:
    normalized = value.strip().lower()
    if normalized in {'1', 'true', 'yes', 'on'}:
        return True
    if normalized in {'0', 'false', 'no', 'off'}:
        return False
    raise ValueError(f'invalid boolean value: {value!r}')


def _parse_optional_int(value: str) -> int | None:
    stripped = value.strip()
    if stripped.lower() == 'none':
        return None
    return int(stripped)


def _parse_optional_float(value: str) -> float | None:
    stripped = value.strip()
    if stripped.lower() == 'none':
        return None
    return float(stripped)


def _parse_octal(value: str) -> int:
    return int(value, 8)


def _parse_csv_tuple(value: str) -> tuple[str, ...]:
    return tuple(stripped for item in value.split(',') if (stripped := item.strip()))


def _parse_header_lines(value: str) -> tuple[str, ...]:
    """Split an environment value into `name: value` headers, one per line.

    Not comma-separated like the other list options: a comma is ordinary
    inside a header value, and splitting on it turned
    `cache-control: public, max-age=60` into two headers, the second of which
    is not a header at all.
    """
    return tuple(stripped for item in value.splitlines() if (stripped := item.strip()))


def _parse_bind_env(value: str) -> tuple[str, ...]:
    return tuple(
        stripped
        for line in value.splitlines()
        for item in line.split(',')
        if (stripped := item.strip())
    )


def _validate_trusted_peer(value: str) -> str:
    if value in {'*', 'unix'}:
        return value
    try:
        if '/' in value:
            ipaddress.ip_network(value, strict=False)
        else:
            ipaddress.ip_address(value)
    except ValueError as exc:
        raise ValueError(f'invalid trusted_peers entry: {value!r}') from exc
    return value


# Options renamed in h2corn 3.0 and 4.0. The old names are rejected, not aliased;
# naming the replacement in the error turns a failed upgrade into its own fix.
RENAMED_OPTIONS: Mapping[str, str] = {
    'cert_reqs': 'client_cert_mode',
    'forwarded_allow_ips': 'trusted_peers',
    'h2_timeout_response_stall': 'timeout_h2_response_stall',
    'h2_timeout_write': 'timeout_h2_write',
    'max_concurrent_streams': 'h2_max_concurrent_streams',
    'pid': 'pidfile',
    'uds_permissions': 'unix_permissions',
    'websocket_ping_timeout': 'timeout_websocket_ping',
}


def _unknown_names(
    kind: str, names: Iterable[str], *, env_prefix: str = ''
) -> ValueError:
    """Reject unknown config keys or `H2CORN_*` variables, naming a renamed option's replacement."""
    described: list[str] = []
    for name in names:
        new = RENAMED_OPTIONS.get(
            name.removeprefix(env_prefix).lower() if env_prefix else name
        )
        if new is None:
            described.append(name)
        else:
            described.append(
                f'{name} (renamed to {env_prefix + new.upper() if env_prefix else new})'
            )
    return ValueError(f'unknown {kind}: {", ".join(described)}')


def _invalid_bind_target(kind: str, value: str, detail: str) -> ValueError:
    return ValueError(f'invalid {kind} bind target {value!r}: {detail}')


def _normalize_str_tuple(value: _StringTupleValue) -> tuple[str, ...]:
    """Map None to (), split strings on commas, and stringify collection entries."""
    if value is None:
        return ()
    if isinstance(value, str):
        return _parse_csv_tuple(value)
    return tuple(str(item) for item in value)


def _normalize_header_tuple(value: _StringTupleValue) -> tuple[str, ...]:
    """Map None to (), split strings on newlines (preserving commas in values), and stringify collections."""
    if value is None:
        return ()
    if isinstance(value, str):
        return _parse_header_lines(value)
    return tuple(str(item) for item in value)


def _normalize_trusted_peers(value: _StringTupleValue) -> tuple[str, ...]:
    """Normalize a string or collection, then validate each proxy peer."""
    peers = tuple(
        _validate_trusted_peer(entry) for entry in _normalize_str_tuple(value)
    )
    if '*' in peers and len(peers) > 1:
        # '*' trusts every peer, so a narrower entry beside it restricts nothing.
        raise ValueError(
            "trusted_peers '*' trusts every peer and cannot be combined with other entries"
        )
    return peers


_FORWARDED_FIELD_NAMES: tuple[ForwardedField, ...] = get_args(ForwardedField)


def _normalize_forwarded_fields(
    value: _StringTupleValue,
) -> tuple[ForwardedField, ...]:
    """Trim, lowercase, deduplicate, and validate forwarded-field names."""
    fields = tuple(
        dict.fromkeys(
            entry.strip().lower()
            for entry in _normalize_str_tuple(value)
            if entry.strip()
        )
    )
    unknown = tuple(field for field in fields if field not in _FORWARDED_FIELD_NAMES)
    if unknown:
        raise ValueError(
            f'invalid forwarded_fields entry: {unknown[0]!r}; '
            f'accepted values are: {", ".join(_FORWARDED_FIELD_NAMES)}'
        )
    x_family = tuple(field for field in fields if field != 'forwarded')
    if 'forwarded' in fields and x_family:
        raise ValueError(
            "forwarded_fields cannot combine 'forwarded' with "
            f'X-family field(s): {", ".join(repr(field) for field in x_family)}'
        )
    return cast('tuple[ForwardedField, ...]', fields)


def _optional_path(value: _PathValue) -> Path | None:
    """Convert string and PathLike inputs to Path while preserving None."""
    if value is None or isinstance(value, Path):
        return value
    return Path(value)


def _optional_principal(name: str) -> Callable[[_PrincipalValue], str | int | None]:
    def normalize(value: _PrincipalValue) -> str | int | None:
        """Accept None, an exact int, or a non-empty str; decimal strings become ints."""
        if value is None:
            return None
        # Exact int only: bool is a subclass of int and must not become a uid/gid.
        if type(value) is int:
            if value < 0:
                raise ValueError(f'{name} must be non-negative')
            return value
        if type(value) is not str:
            raise TypeError(f'{name} must be a str or int, got {type(value).__name__}')
        if not value:
            raise ValueError(f'{name} must not be empty')
        return int(value) if value.isdecimal() else value

    return normalize


@dataclass(frozen=True, slots=True)
class TcpBindSpec:
    host: str
    port: int


@dataclass(frozen=True, slots=True)
class UnixBindSpec:
    path: Path


@dataclass(frozen=True, slots=True)
class FdBindSpec:
    fd: int


BindSpec = TcpBindSpec | UnixBindSpec | FdBindSpec


def parse_bind_spec(value: str) -> BindSpec:
    value = value.strip()
    if not value:
        raise ValueError('bind entries must not be empty')
    if value.startswith('unix:'):
        raw_path = value.removeprefix('unix:')
        if not raw_path:
            raise _invalid_bind_target('unix', value, 'path must not be empty')
        return UnixBindSpec(Path(raw_path))
    if value.startswith('fd://'):
        fd = int(value.removeprefix('fd://'))
        if fd < 0:
            raise _invalid_bind_target('fd', value, 'must be non-negative')
        return FdBindSpec(fd)
    if value.startswith('['):
        host, sep, port = value[1:].rpartition(']:')
    else:
        host, sep, port = value.rpartition(':')
    if not sep:
        raise _invalid_bind_target('TCP', value, 'expected host:port')
    if not host:
        raise _invalid_bind_target('TCP', value, 'host must not be empty')
    tcp_port = int(port)
    if not 0 <= tcp_port <= 65_535:
        raise _invalid_bind_target('TCP', value, 'port must be between 0 and 65535')
    return TcpBindSpec(host, tcp_port)


def format_tcp_bind(host: str, port: int) -> str:
    if ':' in host and not host.startswith('['):
        return f'[{host}]:{port}'
    return f'{host}:{port}'


def _normalize_bind_specs(value: _BindValue) -> tuple[str, ...]:
    """Normalize bind strings or collections to validated listener strings."""
    if value is None or value is _DEFAULT_BIND_SENTINEL:
        return DEFAULT_BIND
    if isinstance(value, str):
        items = _parse_bind_env(value)
    else:
        items = tuple(item for item in (str(item).strip() for item in value) if item)
    if not items:
        raise ValueError('bind must contain at least one entry')
    normalized: list[str] = []
    tcp_ports: set[int] = set()
    for item in items:
        spec = parse_bind_spec(item)
        match spec:
            case TcpBindSpec(host, port):
                normalized.append(format_tcp_bind(host, port))
                tcp_ports.add(port)
            case UnixBindSpec(path):
                normalized.append(f'unix:{path.as_posix()}')
            case FdBindSpec(fd):
                normalized.append(f'fd://{fd}')
    if 0 in tcp_ports and len(tcp_ports) > 1:
        raise ValueError('bind cannot mix port 0 with explicit ports')
    return tuple(normalized)


def bind_from_convenience(
    host: str | None,
    port: int | None,
) -> tuple[str, ...] | None:
    if host is None and port is None:
        return None
    if port is not None:
        if type(port) is not int:
            raise TypeError(f'port must be an int, got {type(port).__name__}')
        if not 0 <= port <= 65_535:
            raise ValueError('port must be between 0 and 65535')
    return (format_tcp_bind(host or '127.0.0.1', 8000 if port is None else port),)


def tcp_bind_convenience(bind: tuple[str, ...]) -> tuple[str, int] | None:
    """Return the one TCP listener's host/port, when this has exactly one."""
    if len(bind) != 1:
        return None
    spec = parse_bind_spec(bind[0])
    if isinstance(spec, TcpBindSpec):
        return spec.host, spec.port
    return None


def _choice_normalizer(
    label: str,
    choices: tuple[_T, ...],
) -> Callable[[str], _T]:
    def normalize(value: str) -> _T:
        if value not in choices:
            raise ValueError(f'invalid {label}: {value!r}')
        return cast('_T', value)

    return normalize


_normalize_proxy_protocol = _choice_normalizer(
    'proxy_protocol mode', _PROXY_PROTOCOL_MODES
)
_normalize_server_header = _choice_normalizer(
    'server_header mode', _SERVER_HEADER_MODES
)
_normalize_log_format = _choice_normalizer('log format', _LOG_FORMATS)
_normalize_lifespan = _choice_normalizer('lifespan mode', _LIFESPAN_MODES)
_normalize_client_cert_mode = _choice_normalizer('client_cert_mode', _CLIENT_CERT_MODES)
_normalize_loop = _choice_normalizer('loop implementation', _LOOP_IMPLS)


def _bounded_int(
    name: str,
    *,
    minimum: int | None = None,
    maximum: int | None = None,
) -> Callable[[int], int]:
    def normalize(value: int) -> int:
        # Exact built-in int only: bool and int subclasses are not integers
        # for config purposes, and float/str must not coerce in.
        if type(value) is not int:
            raise TypeError(f'{name} must be an int, got {type(value).__name__}')
        if minimum is not None and value < minimum:
            if minimum == 0 and maximum is None:
                raise ValueError(f'{name} must be non-negative')
            raise ValueError(f'{name} must be at least {minimum}')
        if maximum is not None and value > maximum:
            raise ValueError(f'{name} must be at most {maximum}')
        return value

    return normalize


def _optional_bounded_int(
    name: str,
    *,
    minimum: int | None = None,
    maximum: int | None = None,
) -> Callable[[int | None], int | None]:
    normalize_int = _bounded_int(name, minimum=minimum, maximum=maximum)

    def normalize(value: int | None) -> int | None:
        if value is None:
            return None
        return normalize_int(value)

    return normalize


def _non_negative_float(name: str) -> Callable[[float], float]:
    def normalize(value: float) -> float:
        """Convert exact integers to float; reject bool, non-finite, and negative values."""
        # Exact int or float only; bool is a subclass of int and must not
        # become 1.0/0.0. Normalize ints to float so later code never sees
        # an integer-typed timeout.
        if type(value) is int:
            value = float(value)
        elif type(value) is not float:
            raise TypeError(
                f'{name} must be an int or float, got {type(value).__name__}'
            )
        # `nan < 0` is false, so a NaN timeout would pass a non-negative check
        # and then silently disable every `> 0` branch that consumes it;
        # infinity reaches the supervisor's selector and raises there instead.
        if not math.isfinite(value):
            raise ValueError(f'{name} must be a finite number of seconds')
        if value < 0:
            raise ValueError(f'{name} must be non-negative')
        return value

    return normalize


def _optional_non_negative_float(
    name: str,
) -> Callable[[float | None], float | None]:
    normalize_float = _non_negative_float(name)

    def normalize(value: float | None) -> float | None:
        """Accept None or a non-negative finite int/float; normalize ints to float."""
        if value is None:
            return None
        return normalize_float(value)

    return normalize


def _optional_positive_float(
    name: str,
) -> Callable[[float | None], float | None]:
    def normalize(value: float | None) -> float | None:
        """Accept None or a positive finite int/float; normalize ints to float."""
        if value is None:
            return None
        if type(value) is int:
            value = float(value)
        elif type(value) is not float:
            raise TypeError(
                f'{name} must be an int, float, or None, got {type(value).__name__}'
            )
        if not math.isfinite(value):
            raise ValueError(f'{name} must be a finite number of seconds')
        if value <= 0:
            raise ValueError(f'{name} must be positive, or None ("none") to disable')
        return value

    return normalize


def _exact_bool(name: str) -> Callable[[bool], bool]:
    def normalize(value: bool) -> bool:
        if type(value) is not bool:
            raise TypeError(f'{name} must be a bool, got {type(value).__name__}')
        return value

    return normalize


def _request_policy_path(value: str) -> str:
    """Validate an absolute wire path, optionally ending in one subtree `/*`."""
    if type(value) is not str:
        raise TypeError(
            f'request policy path must be a str, got {type(value).__name__}'
        )
    if not value.isascii():
        raise ValueError('request policy path must contain only ASCII characters')
    if not value.startswith('/'):
        raise ValueError('request policy path must start with `/`')
    if '?' in value or '#' in value:
        raise ValueError('request policy path must not contain a query or fragment')

    path = value[:-1] if value.endswith('/*') else value
    if '*' in path:
        raise ValueError('request policy path supports only one terminal `/*` wildcard')

    index = 0
    while index < len(path):
        char = path[index]
        if char == '%':
            if index + 2 >= len(path) or any(
                digit not in string.hexdigits for digit in path[index + 1 : index + 3]
            ):
                raise ValueError(
                    'request policy path contains an invalid percent escape'
                )
            index += 3
            continue
        if char not in (
            'ABCDEFGHIJKLMNOPQRSTUVWXYZ'
            'abcdefghijklmnopqrstuvwxyz'
            '0123456789'
            "-._~!$&'()+,;=:@/"
        ):
            raise ValueError(f'request policy path contains invalid character {char!r}')
        index += 1
    return value


_VALIDATE_POLICY_BODY_SIZE = _optional_bounded_int(
    'max_request_body_size', minimum=0, maximum=_U64_MAX
)
_VALIDATE_POLICY_BODY_IDLE = _optional_non_negative_float('timeout_request_body_idle')
_VALIDATE_POLICY_RESPONSE_STALL = _optional_non_negative_float(
    'timeout_h2_response_stall'
)


@dataclass(frozen=True, slots=True, kw_only=True)
class RequestPolicy:
    """Path-specific body and HTTP/2 response-stall policy overrides.

    A matching rule takes precedence over global [`Config`][h2corn.Config]
    settings and over native gRPC streaming defaults. Omitted (`None`) fields
    inherit the global `Config` setting, and `0` disables that limit or timer
    for matching paths. Native gRPC admission remains controlled by
    `Config.grpc` (when disabled, native gRPC receives HTTP 415 even if a rule
    matches).

    Timeout fields accept exact integers or floats and normalize to `float`;
    booleans, non-finite numbers, and negative values are rejected. Server
    startup also rejects durations outside the runtime monotonic-clock range.

    Attributes:
        path: Exact ASCII request path or slash-delimited subtree ending in
            `/*`. Matched case-sensitively without query strings or
            percent-decoding; `/service/*` matches `/service/` and descendants,
            not `/service`.
        max_request_body_size: Maximum request body bytes (`0` through
            `2**64 - 1`), `0` to disable, or `None` to inherit.
        timeout_request_body_idle: Maximum idle seconds while reading a request
            body, `0` to disable, or `None` to inherit.
        timeout_h2_response_stall: Maximum seconds HTTP/2 response bytes may
            stay blocked by peer flow control, `0` to disable, or `None` to
            inherit.

    Raises:
        TypeError: A field has the wrong Python type.
        ValueError: The path or a numeric field is outside its accepted range.
    """

    path: str
    max_request_body_size: int | None = None
    timeout_request_body_idle: float | None = None
    timeout_h2_response_stall: float | None = None

    def __reduce__(self) -> tuple[object, tuple[Any, ...]]:
        values = {item.name: getattr(self, item.name) for item in fields(self)}
        args = (values,) if type(self) is RequestPolicy else (values, type(self))
        return _restore_request_policy_v1, args

    def __post_init__(self) -> None:
        object.__setattr__(self, 'path', _request_policy_path(self.path))
        object.__setattr__(
            self,
            'max_request_body_size',
            _VALIDATE_POLICY_BODY_SIZE(self.max_request_body_size),
        )
        object.__setattr__(
            self,
            'timeout_request_body_idle',
            _VALIDATE_POLICY_BODY_IDLE(self.timeout_request_body_idle),
        )
        object.__setattr__(
            self,
            'timeout_h2_response_stall',
            _VALIDATE_POLICY_RESPONSE_STALL(self.timeout_h2_response_stall),
        )


_REQUEST_POLICY_FIELDS = frozenset(item.name for item in fields(RequestPolicy))


def _request_policy_from_mapping(value: object) -> RequestPolicy:
    if not isinstance(value, Mapping):
        raise TypeError('request_policies entries must be tables')
    mapping = cast('Mapping[str, object]', value)
    keys = set(mapping)
    unknown = sorted(keys - _REQUEST_POLICY_FIELDS)
    missing = ['path'] if 'path' not in keys else []
    if missing or unknown:
        details: list[str] = []
        if missing:
            details.append(f'missing: {", ".join(missing)}')
        if unknown:
            details.append(f'unknown: {", ".join(unknown)}')
        raise ValueError(
            'request_policies entries require path and accept only '
            'max_request_body_size, timeout_request_body_idle, and '
            'timeout_h2_response_stall (' + '; '.join(details) + ')'
        )
    return RequestPolicy(
        path=cast('str', mapping['path']),
        max_request_body_size=cast('int | None', mapping.get('max_request_body_size')),
        timeout_request_body_idle=cast(
            'float | None', mapping.get('timeout_request_body_idle')
        ),
        timeout_h2_response_stall=cast(
            'float | None', mapping.get('timeout_h2_response_stall')
        ),
    )


def _request_policies_from_mapping(value: object) -> tuple[RequestPolicy, ...]:
    if not isinstance(value, tuple | list):
        raise TypeError('request_policies must be an array of tables')
    items = cast('tuple[object, ...] | list[object]', value)
    return tuple(
        item if type(item) is RequestPolicy else _request_policy_from_mapping(item)
        for item in items
    )


def _parse_request_policies_toml(value: str) -> tuple[RequestPolicy, ...]:
    import tomllib

    parsed = tomllib.loads(f'request_policies = {value}')
    return _request_policies_from_mapping(parsed['request_policies'])


def _parse_request_policy_cli(value: str) -> RequestPolicy:
    import tomllib

    parsed = tomllib.loads(f'request_policy = {value}')
    return _request_policy_from_mapping(parsed['request_policy'])


def _normalize_request_policies(
    value: tuple[RequestPolicy, ...],
) -> tuple[RequestPolicy, ...]:
    """Require an immutable tuple of validated RequestPolicy records."""
    if type(value) is not tuple:
        raise TypeError(f'request_policies must be a tuple, got {type(value).__name__}')
    if any(type(policy) is not RequestPolicy for policy in value):
        raise TypeError('request_policies must contain RequestPolicy records')
    return value


@dataclass(frozen=True, slots=True)
class OptionMetadata:
    doc: str
    env_parse: _Parse
    normalize: _Normalize = _identity
    cli_help: str | None = None
    cli_flags: tuple[str, ...] = ()
    cli_type: _Parse | None = None
    cli_action: _CliAction | None = None
    cli_choices: tuple[str, ...] | None = None
    cli_metavar: str | None = None


@dataclass(frozen=True, slots=True)
class ConfigOption:
    name: str
    metadata: OptionMetadata
    default: Any

    @property
    def env_var(self) -> str:
        return f'H2CORN_{self.name.upper()}'

    @property
    def cli_flags(self) -> tuple[str, ...]:
        return self.metadata.cli_flags or (f'--{self.name.replace("_", "-")}',)

    def help_text(self) -> str:
        summary = self.metadata.cli_help or self.metadata.doc
        return f'{summary} [env: {self.env_var}]'


@overload
def _option(
    *,
    default: _T,
    doc: str,
    env_parse: _Parse,
    converter: None = None,
    cli_help: str | None = None,
    cli_flags: tuple[str, ...] = (),
    cli_type: _Parse | None = None,
    cli_action: _CliAction | None = None,
    cli_choices: tuple[str, ...] | None = None,
    cli_metavar: str | None = None,
) -> _T: ...


@overload
def _option(
    *,
    default: _InputT,
    doc: str,
    env_parse: _Parse,
    converter: Callable[[_InputT], _T],
    cli_help: str | None = None,
    cli_flags: tuple[str, ...] = (),
    cli_type: _Parse | None = None,
    cli_action: _CliAction | None = None,
    cli_choices: tuple[str, ...] | None = None,
    cli_metavar: str | None = None,
) -> _T: ...


@overload
def _option(
    *,
    default_factory: Callable[[], _T],
    doc: str,
    env_parse: _Parse,
    converter: None = None,
    cli_help: str | None = None,
    cli_flags: tuple[str, ...] = (),
    cli_type: _Parse | None = None,
    cli_action: _CliAction | None = None,
    cli_choices: tuple[str, ...] | None = None,
    cli_metavar: str | None = None,
) -> _T: ...


@overload
def _option(
    *,
    default_factory: Callable[[], _InputT],
    doc: str,
    env_parse: _Parse,
    converter: Callable[[_InputT], _T],
    cli_help: str | None = None,
    cli_flags: tuple[str, ...] = (),
    cli_type: _Parse | None = None,
    cli_action: _CliAction | None = None,
    cli_choices: tuple[str, ...] | None = None,
    cli_metavar: str | None = None,
) -> _T: ...


def _option(
    *,
    default: Any = MISSING,
    default_factory: Any = MISSING,
    doc: str,
    env_parse: _Parse,
    converter: _Normalize | None = None,
    cli_help: str | None = None,
    cli_flags: tuple[str, ...] = (),
    cli_type: _Parse | None = None,
    cli_action: _CliAction | None = None,
    cli_choices: tuple[str, ...] | None = None,
    cli_metavar: str | None = None,
) -> Any:
    metadata = {
        _OPTION_METADATA_KEY: OptionMetadata(
            doc=doc,
            env_parse=env_parse,
            normalize=_identity if converter is None else converter,
            cli_help=cli_help,
            cli_flags=cli_flags,
            cli_type=cli_type,
            cli_action=cli_action,
            cli_choices=cli_choices,
            cli_metavar=cli_metavar,
        )
    }
    if default_factory is not MISSING:
        return field(
            default_factory=default_factory,
            metadata=metadata,
        )
    return field(default=default, metadata=metadata)


@dataclass_transform(
    frozen_default=True,
    kw_only_default=True,
    field_specifiers=(field, _option),
)
def _config_dataclass(cls: type[_ClassT]) -> type[_ClassT]:
    return dataclass(frozen=True, slots=True, kw_only=True)(cls)


@cache
def config_options() -> tuple[ConfigOption, ...]:
    options: list[ConfigOption] = []
    for config_field in fields(Config):
        if _OPTION_METADATA_KEY not in config_field.metadata:
            continue
        metadata = config_field.metadata[_OPTION_METADATA_KEY]
        if config_field.default is not MISSING:
            default = config_field.default
        else:
            default_factory = cast('Callable[[], Any]', config_field.default_factory)
            default = default_factory()
        if default is _DEFAULT_BIND_SENTINEL:
            default = DEFAULT_BIND
        options.append(
            ConfigOption(
                name=config_field.name,
                metadata=metadata,
                default=default,
            )
        )
    return tuple(options)


@dataclass(frozen=True, slots=True)
class OptionGroup:
    title: str
    blurb: str
    options: tuple[str, ...]


# Logical grouping of options by topic — the single source consumed by both
# the CLI parser sections (`_cli.py`) and the generated configuration docs
# (`scripts/gen_config_reference.py`). Both consumers enforce completeness:
# the CLI asserts every option is claimed by a group, and the docs page
# surfaces unclaimed options under an "Other" section.
OPTION_GROUPS: tuple[OptionGroup, ...] = (
    OptionGroup(
        'Application',
        'Where the ASGI app lives and how it is loaded.',
        (
            'root_path',
            'lifespan',
            'timeout_lifespan_startup',
            'timeout_lifespan_shutdown',
        ),
    ),
    OptionGroup(
        'Listeners',
        'How `h2corn` accepts connections.',
        ('bind', 'unix_permissions', 'backlog', 'reuse_port'),
    ),
    OptionGroup(
        'TLS',
        'Direct TLS for TCP listeners. Leave unset when terminating TLS at a proxy.',
        ('certfile', 'keyfile', 'ca_certs', 'client_cert_mode'),
    ),
    OptionGroup(
        'Process and workers',
        'Process identity, worker pool, and lifecycle on Unix.',
        (
            'pidfile',
            'user',
            'group',
            'umask',
            'workers',
            'runtime_threads',
            'loop',
            'loop_threads',
            'max_requests',
            'max_requests_jitter',
            'timeout_worker_healthcheck',
        ),
    ),
    OptionGroup(
        'HTTP and resource limits',
        'Protocol behavior and per-connection bounds.',
        (
            'http1',
            'grpc',
            'h2_max_concurrent_streams',
            'limit_request_head_size',
            'limit_request_line',
            'limit_request_fields',
            'limit_request_field_size',
            'h2_max_header_list_size',
            'h2_max_header_block_size',
            'h2_max_inbound_frame_size',
            'h2_initial_stream_window_size',
            'h2_initial_connection_window_size',
            'max_request_body_size',
            'request_policies',
            'limit_concurrency',
            'limit_connections',
        ),
    ),
    OptionGroup(
        'Timeouts',
        (
            'Connection-level timeouts in seconds. For the optional timeouts, '
            '`None` (or `"none"` in CLI, env, or TOML) disables the timer. For '
            '`timeout_graceful_shutdown`, `0` means no graceful wait — stop '
            'immediately rather than waiting for in-flight work.'
        ),
        (
            'timeout_handshake',
            'timeout_graceful_shutdown',
            'timeout_keep_alive',
            'timeout_request_header',
            'timeout_request_body_idle',
            'timeout_h2_response_stall',
            'timeout_h2_write',
        ),
    ),
    OptionGroup(
        'WebSocket',
        'Limits and keep-alive for RFC 6455 and RFC 8441 WebSockets.',
        (
            'websocket_max_message_size',
            'websocket_per_message_deflate',
            'websocket_ping_interval',
            'timeout_websocket_ping',
        ),
    ),
    OptionGroup(
        'Proxy and response headers',
        'Trust boundaries with the upstream proxy and default response headers.',
        (
            'proxy_headers',
            'trusted_peers',
            'forwarded_fields',
            'proxy_protocol',
            'server_header',
            'date_header',
            'response_headers',
        ),
    ),
    OptionGroup(
        'Logging',
        'Access log output and structured log encoding on stderr.',
        ('access_log', 'log_format'),
    ),
)


def env_values(env: Mapping[str, str] | None = None) -> dict[str, Any]:
    if env is None:
        env = os.environ
    known = {option.env_var for option in config_options()} | {
        CONFIG_PATH_ENV_VAR,
        *(f'H2CORN_{name.upper()}' for name in CONVENIENCE_KEYS),
    }
    unknown = sorted(
        name for name in env if name.startswith('H2CORN_') and name not in known
    )
    if unknown:
        raise _unknown_names('environment variables', unknown, env_prefix='H2CORN_')
    values = {
        option.name: option.metadata.env_parse(raw)
        for option in config_options()
        if (raw := env.get(option.env_var)) is not None
    }
    if 'bind' not in values:
        values |= {
            key: parse(raw)
            for key, parse in CONVENIENCE_PARSERS.items()
            if (raw := env.get(f'H2CORN_{key.upper()}')) is not None
        }
    return values


@_config_dataclass
class Config:
    """Immutable server configuration.

    All fields are keyword-only. Load from external sources with
    [`Config.from_env`][h2corn.Config.from_env],
    [`Config.from_mapping`][h2corn.Config.from_mapping], or
    [`Config.from_toml`][h2corn.Config.from_toml]. Direct construction
    validates and normalizes its keyword arguments without reading CLI flags,
    environment variables, or TOML files; see the
    [Configuration reference](../configuration.md) for all fields, defaults,
    and CLI/env/TOML precedence.

    Unix listeners (`unix:PATH`) and `user`/`group`/`umask` are POSIX-only.

    Raises:
        TypeError: An option has the wrong Python type.
        ValueError: An option value or combination (for example, `certfile`
            without `keyfile`, `bind` with `host`/`port`, or TLS on a Unix
            listener) is invalid.
        NotImplementedError: An option is unsupported on this platform (for
            example, `reuse_port=True` without `SO_REUSEPORT` or
            `loop='uvloop'` on Windows).
        ModuleNotFoundError: `loop='uvloop'` is requested without `uvloop`
            installed.

    Examples:
        Construct and inspect a configuration:

        >>> config = Config(bind=('127.0.0.1:0',), access_log=False)
        >>> (config.bind, config.access_log)
        (('127.0.0.1:0',), False)

        Invalid combinations fail during construction:

        >>> Config(certfile='server.pem')
        Traceback (most recent call last):
        ...
        ValueError: certfile and keyfile must be configured together
    """

    root_path: str = _option(
        default='',
        doc='ASGI root path (to mount the application at a subpath).',
        env_parse=str,
        cli_flags=('-r', '--root-path'),
    )
    lifespan: LifespanMode = _option(
        default='auto',
        doc='ASGI lifespan handling mode.',
        env_parse=_normalize_lifespan,
        converter=_normalize_lifespan,
        cli_choices=_LIFESPAN_MODES,
    )
    timeout_lifespan_startup: float | None = _option(
        default=60.0,
        doc='Maximum time to wait for ASGI lifespan startup in seconds. Use None (or "none") to disable.',
        env_parse=_parse_optional_float,
        converter=_optional_positive_float('timeout_lifespan_startup'),
        cli_type=_parse_optional_float,
    )
    timeout_lifespan_shutdown: float | None = _option(
        default=30.0,
        doc='Maximum time to wait for ASGI lifespan shutdown in seconds. Use None (or "none") to disable.',
        env_parse=_parse_optional_float,
        converter=_optional_positive_float('timeout_lifespan_shutdown'),
        cli_type=_parse_optional_float,
    )
    bind: tuple[str, ...] = _option(
        default_factory=lambda: _DEFAULT_BIND_SENTINEL,
        doc='Listener addresses to bind. Repeat the flag to add more listeners. Supports HOST:PORT, [IPv6]:PORT, unix:PATH, and fd://N.',
        env_parse=_parse_bind_env,
        converter=_normalize_bind_specs,
        cli_flags=('-b', '--bind'),
        cli_action='append',
        cli_type=str,
        cli_metavar='ADDRESS',
    )
    unix_permissions: int | None = _option(
        default=None,
        doc='Octal mask for Unix Domain Socket permissions.',
        env_parse=_parse_octal,
        converter=_optional_bounded_int('unix_permissions', minimum=0, maximum=0o777),
        cli_type=_parse_octal,
    )
    backlog: int = _option(
        default=1024,
        doc='Maximum number of queued connections on the listening socket.',
        env_parse=int,
        converter=_bounded_int('backlog', minimum=1),
        cli_type=int,
    )
    reuse_port: bool = _option(
        default=False,
        doc='Set SO_REUSEPORT on the TCP listeners so other server processes can bind the same port — for zero-downtime deploys or independent processes. Workers of one server always share the inherited listener. TCP listeners only.',
        env_parse=_parse_bool,
        converter=_exact_bool('reuse_port'),
        cli_action='bool',
    )
    certfile: Path | None = _option(
        default=None,
        doc='PEM certificate chain file for direct TLS.',
        env_parse=Path,
        converter=_optional_path,
        cli_type=Path,
    )
    keyfile: Path | None = _option(
        default=None,
        doc='PEM private key file for direct TLS. Encrypted keys are not supported.',
        env_parse=Path,
        converter=_optional_path,
        cli_type=Path,
    )
    ca_certs: Path | None = _option(
        default=None,
        doc='PEM CA bundle used to verify client certificates for direct TLS.',
        env_parse=Path,
        converter=_optional_path,
        cli_type=Path,
    )
    client_cert_mode: ClientCertMode = _option(
        default='none',
        doc='Client certificate verification mode for direct TLS.',
        env_parse=_normalize_client_cert_mode,
        converter=_normalize_client_cert_mode,
        cli_choices=_CLIENT_CERT_MODES,
    )
    pidfile: Path | None = _option(
        default=None,
        doc='Write the server process PID to this file. On POSIX, only its owner may write it; the process umask may further restrict access.',
        env_parse=Path,
        converter=_optional_path,
        cli_type=Path,
    )
    user: str | int | None = _option(
        default=None,
        doc='User name or numeric UID for worker processes and created Unix sockets.',
        env_parse=str,
        converter=_optional_principal('user'),
        cli_flags=('-u', '--user'),
        cli_type=str,
    )
    group: str | int | None = _option(
        default=None,
        doc='Group name or numeric GID for worker processes and created Unix sockets.',
        env_parse=str,
        converter=_optional_principal('group'),
        cli_flags=('-g', '--group'),
        cli_type=str,
    )
    umask: int | None = _option(
        default=None,
        doc='Octal process umask to apply before creating files and sockets. Leave unset to preserve the inherited umask.',
        env_parse=_parse_octal,
        converter=_optional_bounded_int('umask', minimum=0, maximum=0o777),
        cli_flags=('-m', '--umask'),
        cli_type=_parse_octal,
    )
    workers: int = _option(
        default=1,
        doc='Number of worker processes to spawn.',
        env_parse=int,
        converter=_bounded_int('workers', minimum=1),
        cli_flags=('-w', '--workers'),
        cli_type=int,
    )
    runtime_threads: int = _option(
        default=2,
        doc='Number of Tokio runtime worker threads per worker process.',
        env_parse=int,
        converter=_bounded_int('runtime_threads', minimum=1),
        cli_type=int,
    )
    loop: LoopImpl = _option(
        default='auto',
        doc="Python event-loop implementation: 'auto' uses uvloop when installed (the 'h2corn[uvloop]' extra), otherwise the stdlib asyncio loop. h2corn runs its I/O in Rust, so this only affects how application callbacks are scheduled.",
        env_parse=_normalize_loop,
        converter=_normalize_loop,
        cli_choices=_LOOP_IMPLS,
    )
    loop_threads: int = _option(
        default=1,
        doc=(
            'Number of Python event-loop threads per worker, balanced round-robin. '
            'Requires a free-threaded (no-GIL) interpreter; ignored on GIL builds.\n\n'
            'Secondary loops require the built-in asyncio or uvloop factory '
            "(the default 'auto' resolves to one); multiple loop threads are "
            'rejected when embedded in a custom loop.\n\n'
            'Each loop runs its own ASGI lifespan and state. Composes with workers.'
        ),
        cli_help=(
            'Python event-loop threads per worker on free-threaded builds '
            '(ignored on GIL builds; each loop runs its own lifespan).'
        ),
        env_parse=int,
        converter=_bounded_int('loop_threads', minimum=1),
        cli_type=int,
    )
    max_requests: int | None = _option(
        default=None,
        doc='Maximum number of requests or WebSocket sessions a worker should complete before retiring. Use None (or "none") to disable.',
        env_parse=_parse_optional_int,
        converter=_optional_bounded_int('max_requests', minimum=1),
        cli_type=_parse_optional_int,
    )
    max_requests_jitter: int = _option(
        default=0,
        doc='Maximum jitter added to max_requests to stagger worker retirements. Use 0 to disable.',
        env_parse=int,
        converter=_bounded_int('max_requests_jitter', minimum=0),
        cli_type=int,
    )
    timeout_worker_healthcheck: float | None = _option(
        default=30.0,
        doc='Maximum time between worker healthcheck heartbeats before the supervisor replaces the worker. Use None (or "none") to disable.',
        env_parse=_parse_optional_float,
        converter=_optional_positive_float('timeout_worker_healthcheck'),
        cli_type=_parse_optional_float,
    )
    http1: bool = _option(
        default=True,
        doc=(
            'Whether to accept HTTP/1.1 connections, including HTTP/1.1 WebSocket '
            'upgrade routes. Keep enabled when a production route uses HTTP/1.1. '
            'Disable only when every route uses HTTP/2; WebSocket routes then '
            'require an RFC 8441 extended CONNECT path supported by the client '
            'and proxy.'
        ),
        env_parse=_parse_bool,
        converter=_exact_bool('http1'),
        cli_action='bool',
    )
    grpc: bool = _option(
        default=False,
        doc=(
            'Whether to admit native gRPC requests identified by the '
            'case-insensitive `application/grpc` and '
            '`application/grpc+<valid non-empty subtype>` Content-Type media '
            'types. Parameters are ignored.\n\n'
            'When disabled, native gRPC requests receive HTTP 415 '
            'before ASGI dispatch, even if a request policy matches. When '
            'enabled, unmatched native gRPC requests have no request-body size '
            'cap or idle timeout; a matching request policy can set explicit '
            'limits. HTTP/2 response-stall and write timeouts remain active. '
            'Connect and gRPC-Web media types remain ordinary HTTP.\n\n'
            'This controls protocol admission, not network authentication; use '
            'a dedicated RPC listener and network policy when gRPC should be '
            'isolated.'
        ),
        cli_help=(
            'Admit native gRPC (application/grpc[+subtype]) requests; '
            'returns HTTP 415 when disabled.'
        ),
        env_parse=_parse_bool,
        converter=_exact_bool('grpc'),
        cli_action='bool',
    )
    access_log: bool = _option(
        default=True,
        doc='Whether to log requests to stderr.',
        env_parse=_parse_bool,
        converter=_exact_bool('access_log'),
        cli_action='bool',
    )
    log_format: LogFormat = _option(
        default='text',
        doc=(
            'Encoding for h2corn logs on stderr: the startup '
            "banner, worker lifecycle, errors and access records. 'json' "
            'emits one object per line so the stream can be shipped without '
            'parsing prose. Application logging and Python runtime exception '
            'hooks keep their own configuration.'
        ),
        env_parse=_normalize_log_format,
        converter=_normalize_log_format,
        cli_choices=_LOG_FORMATS,
    )
    h2_max_concurrent_streams: int = _option(
        default=256,
        doc='Maximum active HTTP/2 streams per connection. At least 1.',
        env_parse=int,
        converter=_bounded_int(
            'h2_max_concurrent_streams', minimum=1, maximum=_U32_MAX
        ),
        cli_type=int,
    )
    limit_request_head_size: int | None = _option(
        default=1_048_576,
        doc='Maximum total HTTP/1.1 request head size in bytes. Use None (or "none") for no limit.',
        env_parse=_parse_optional_int,
        converter=_optional_bounded_int('limit_request_head_size', minimum=1),
        cli_type=_parse_optional_int,
    )
    limit_request_line: int | None = _option(
        default=16_384,
        doc='Maximum HTTP/1.1 request line size in bytes. Use None (or "none") for no limit.',
        env_parse=_parse_optional_int,
        converter=_optional_bounded_int('limit_request_line', minimum=1),
        cli_type=_parse_optional_int,
    )
    limit_request_fields: int | None = _option(
        default=100,
        doc='Maximum number of request header fields; HTTP/2 counts every decoded field, including duplicates. Use None (or "none") for no limit.',
        env_parse=_parse_optional_int,
        converter=_optional_bounded_int('limit_request_fields', minimum=1),
        cli_type=_parse_optional_int,
    )
    limit_request_field_size: int | None = _option(
        default=32_768,
        doc='Maximum individual HTTP/1.1 header field size in bytes. Use None (or "none") for no limit.',
        env_parse=_parse_optional_int,
        converter=_optional_bounded_int('limit_request_field_size', minimum=1),
        cli_type=_parse_optional_int,
    )
    h2_max_header_list_size: int | None = _option(
        default=1_048_576,
        doc='Maximum decoded HTTP/2 header list size in bytes. Use None (or "none") for no limit.',
        env_parse=_parse_optional_int,
        converter=_optional_bounded_int(
            'h2_max_header_list_size', minimum=1, maximum=_U32_MAX
        ),
        cli_type=_parse_optional_int,
    )
    h2_max_header_block_size: int | None = _option(
        default=1_048_576,
        doc='Maximum compressed HTTP/2 header block size in bytes while collecting HEADERS and CONTINUATION frames. Use None (or "none") for no limit.',
        env_parse=_parse_optional_int,
        converter=_optional_bounded_int('h2_max_header_block_size', minimum=1),
        cli_type=_parse_optional_int,
    )
    h2_max_inbound_frame_size: int = _option(
        default=65_536,
        doc='Maximum inbound HTTP/2 frame payload size to accept and advertise via SETTINGS_MAX_FRAME_SIZE.',
        env_parse=int,
        converter=_bounded_int(
            'h2_max_inbound_frame_size',
            minimum=_H2_MIN_FRAME_SIZE,
            maximum=_H2_MAX_FRAME_SIZE,
        ),
        cli_type=int,
    )
    h2_initial_stream_window_size: int = _option(
        default=8_388_608,
        doc='HTTP/2 per-stream receive flow-control window in bytes (SETTINGS_INITIAL_WINDOW_SIZE). Controls inbound upload throughput; response throughput uses the peer-advertised send window. The default is 8 MiB.',
        env_parse=int,
        converter=_bounded_int(
            'h2_initial_stream_window_size',
            minimum=_H2_MIN_WINDOW_SIZE,
            maximum=_H2_MAX_WINDOW_SIZE,
        ),
        cli_type=int,
    )
    h2_initial_connection_window_size: int = _option(
        default=8_388_608,
        doc='HTTP/2 connection-wide receive flow-control window in bytes. Bounds total charged upload bytes per connection; the default matches the 8 MiB stream window so one upload can use the whole connection budget.',
        env_parse=int,
        converter=_bounded_int(
            'h2_initial_connection_window_size',
            minimum=_H2_MIN_WINDOW_SIZE,
            maximum=_H2_MAX_WINDOW_SIZE,
        ),
        cli_type=int,
    )
    max_request_body_size: int | None = _option(
        default=1_073_741_824,
        doc=(
            'Maximum request body size in bytes as an exact positive integer '
            'up to `2**64 - 1`, or `None` (or `"none"`) for no limit. '
            'Native gRPC requests receive HTTP 415 when `grpc=False` and are '
            'exempt by default when `grpc=True`; Connect and gRPC-Web requests '
            'use this limit.'
        ),
        cli_help=(
            'Maximum request body size in bytes (up to 2**64 - 1), or "none" '
            'for no limit.'
        ),
        env_parse=_parse_optional_int,
        converter=_optional_bounded_int(
            'max_request_body_size', minimum=1, maximum=_U64_MAX
        ),
        cli_type=_parse_optional_int,
    )
    request_policies: tuple[RequestPolicy, ...] = _option(
        default_factory=tuple,
        doc=(
            'Ordered path-specific body and HTTP/2 response-stall policies. '
            'The first exact path or terminal `/*` subtree match applies; '
            'omitted (`None`) fields inherit the global `Config` setting, and '
            '`0` explicitly disables that limit or timer for matching paths.\n\n'
            '**Protocol behavior.** Native '
            'gRPC admission is controlled by `grpc`; when disabled, gRPC '
            'requests receive HTTP 415 even if a path rule matches. When '
            'enabled, unmatched native gRPC requests have no request-body size '
            'limit or idle timeout. Connect and gRPC-Web requests use the '
            'global values unless a path rule matches. '
            'The global HTTP/2 response-stall timeout still applies to RPC '
            'responses.\n\n'
            '**Path matching.** Paths are raw ASCII '
            'URI paths without query or fragment text and match case-sensitively '
            'before the query, without percent-decoding or `root_path` changes. '
            '`/*` matches every normal HTTP path. Rules apply to HTTP/1 and '
            'HTTP/2; WebSockets keep their dedicated policy.\n\n'
            '**Input forms:**\n\n'
            '- Environment: `H2CORN_REQUEST_POLICIES` accepts a TOML array of inline tables.\n'
            '- CLI: repeat `--request-policy` with one TOML inline table per rule. '
            'Explicit CLI rules replace the inherited table as a whole.\n'
            '- Python: pass a tuple of [`RequestPolicy`][h2corn.RequestPolicy] records.\n\n'
            'Config validation rejects timeout values outside the runtime '
            'monotonic-clock range.'
        ),
        cli_help=(
            'Path-specific body and HTTP/2 stall policy as a TOML inline table '
            '(repeatable; replaces inherited policies).'
        ),
        env_parse=_parse_request_policies_toml,
        converter=_normalize_request_policies,
        cli_flags=('--request-policy',),
        cli_type=_parse_request_policy_cli,
        cli_action='append',
        cli_metavar='TOML_TABLE',
    )
    limit_concurrency: int | None = _option(
        default=None,
        doc='Maximum number of concurrent ASGI request or session tasks per worker. Use None (or "none") for no limit.',
        env_parse=_parse_optional_int,
        converter=_optional_bounded_int('limit_concurrency', minimum=1),
        cli_type=_parse_optional_int,
    )
    limit_connections: int | None = _option(
        default=None,
        doc='Maximum number of live client connections per worker. Use None (or "none") for no limit.',
        env_parse=_parse_optional_int,
        converter=_optional_bounded_int('limit_connections', minimum=1),
        cli_type=_parse_optional_int,
    )
    timeout_handshake: float | None = _option(
        default=5.0,
        doc=(
            'Maximum time from accepting a connection to a finished PROXY '
            'preamble, TLS handshake and protocol preface, in seconds. Use None '
            '(or "none") to disable.'
        ),
        env_parse=_parse_optional_float,
        converter=_optional_positive_float('timeout_handshake'),
        cli_type=_parse_optional_float,
    )
    timeout_graceful_shutdown: float = _option(
        default=30.0,
        doc=(
            'Maximum time for workers to finish in-flight requests on shutdown, in seconds. Use 0 to stop '
            'immediately. Request cancellation and lifespan shutdown follow, so the whole stop takes longer.'
        ),
        env_parse=float,
        converter=_non_negative_float('timeout_graceful_shutdown'),
        cli_type=float,
    )
    timeout_keep_alive: float | None = _option(
        default=120.0,
        doc='Idle keep-alive timeout in seconds. Use None (or "none") to disable.',
        env_parse=_parse_optional_float,
        converter=_optional_positive_float('timeout_keep_alive'),
        cli_type=_parse_optional_float,
    )
    timeout_request_header: float | None = _option(
        default=10.0,
        doc='Idle timeout in seconds while reading an HTTP request head or an HTTP/2 header block. Use None (or "none") to disable.',
        env_parse=_parse_optional_float,
        converter=_optional_positive_float('timeout_request_header'),
        cli_type=_parse_optional_float,
    )
    timeout_request_body_idle: float | None = _option(
        default=60.0,
        doc=(
            'Idle timeout in seconds while reading an HTTP request body. Use '
            '`None` (or `"none"`) to disable. Native gRPC requests receive HTTP 415 '
            'when `grpc=False` and are exempt by default when `grpc=True`; '
            'Connect and gRPC-Web requests use this timeout.'
        ),
        cli_help=(
            'Idle timeout in seconds while reading an HTTP request body '
            '(use "none" to disable).'
        ),
        env_parse=_parse_optional_float,
        converter=_optional_positive_float('timeout_request_body_idle'),
        cli_type=_parse_optional_float,
    )
    timeout_h2_response_stall: float | None = _option(
        default=60.0,
        doc='Timeout in seconds for HTTP/2 response body bytes pinned behind peer flow control. Use None (or "none") to disable.',
        env_parse=_parse_optional_float,
        converter=_optional_positive_float('timeout_h2_response_stall'),
        cli_type=_parse_optional_float,
    )
    timeout_h2_write: float | None = _option(
        default=60.0,
        doc='Maximum time in seconds to finish pending HTTP/2 frame output and transport flushing. Progress does not renew the deadline; expiry closes the connection and every stream. Use None (or "none") to disable.',
        env_parse=_parse_optional_float,
        converter=_optional_positive_float('timeout_h2_write'),
        cli_type=_parse_optional_float,
    )
    websocket_max_message_size: int | None = _option(
        default=16_777_216,
        doc='Maximum WebSocket message size in bytes. Defaults to 16 MiB; use None (or "none") for no limit.',
        env_parse=_parse_optional_int,
        converter=_optional_bounded_int('websocket_max_message_size', minimum=1),
        cli_type=_parse_optional_int,
    )
    websocket_per_message_deflate: bool = _option(
        default=True,
        doc='Whether to negotiate permessage-deflate for WebSockets when the client offers it.',
        env_parse=_parse_bool,
        converter=_exact_bool('websocket_per_message_deflate'),
        cli_action='bool',
    )
    websocket_ping_interval: float | None = _option(
        default=60.0,
        doc='Interval in seconds between server WebSocket ping frames. Use None (or "none") to disable.',
        env_parse=_parse_optional_float,
        converter=_optional_positive_float('websocket_ping_interval'),
        cli_type=_parse_optional_float,
    )
    timeout_websocket_ping: float | None = _option(
        default=30.0,
        doc='Time limit in seconds to wait for a pong after a server WebSocket ping. Use None (or "none") to disable. No effect while `websocket_ping_interval` is None.',
        cli_help=(
            'Seconds to wait for a pong after a server WebSocket ping '
            '(use "none" to disable; inactive when ping interval is none).'
        ),
        env_parse=_parse_optional_float,
        converter=_optional_positive_float('timeout_websocket_ping'),
        cli_type=_parse_optional_float,
    )
    proxy_headers: bool = _option(
        default=False,
        doc='Enable forwarding-header processing for peers in `trusted_peers`; `forwarded_fields` selects the facts and dialect.',
        cli_help='Process forwarding headers from peers in trusted_peers.',
        env_parse=_parse_bool,
        converter=_exact_bool('proxy_headers'),
        cli_action='bool',
    )
    trusted_peers: tuple[str, ...] = _option(
        default_factory=lambda: ('127.0.0.1', '::1', 'unix'),
        doc="Allowed IPs, CIDR networks, or 'unix' for proxy headers. Use '*' to trust all.",
        env_parse=_parse_csv_tuple,
        converter=_normalize_trusted_peers,
        cli_type=_parse_csv_tuple,
    )
    forwarded_fields: tuple[ForwardedField, ...] = _option(
        default_factory=lambda: ('for', 'proto'),
        doc=(
            'Forwarding facts to interpret from a trusted proxy: `for`, `proto`, '
            '`host`, `port`, `prefix` select X-Forwarded-* fields; `forwarded` '
            'selects RFC 7239 Forwarded. The dialects cannot be combined.'
        ),
        cli_help=(
            'Forwarding facts to read from trusted proxies: for, proto, host, '
            'port, prefix (X-Forwarded-*), or forwarded (RFC 7239).'
        ),
        env_parse=_parse_csv_tuple,
        converter=_normalize_forwarded_fields,
        cli_type=_parse_csv_tuple,
    )
    proxy_protocol: ProxyProtocolMode = _option(
        default='off',
        doc="Expect HAProxy's PROXY protocol on inbound connections.",
        env_parse=_normalize_proxy_protocol,
        converter=_normalize_proxy_protocol,
        cli_choices=_PROXY_PROTOCOL_MODES,
    )
    server_header: ServerHeaderMode = _option(
        default='off',
        doc=(
            'Identify the server in a Server header: `off` sends none, `on` '
            'sends the name, `full` adds the version. Any other value goes '
            'through `--header`, which also wins over this.'
        ),
        cli_help=(
            'Server response header mode: off (none), on (name), or full '
            '(name and version).'
        ),
        env_parse=_normalize_server_header,
        converter=_normalize_server_header,
        cli_choices=_SERVER_HEADER_MODES,
    )
    date_header: bool = _option(
        default=True,
        doc='Whether to add a default Date header when the application sets none.',
        env_parse=_parse_bool,
        converter=_exact_bool('date_header'),
        cli_action='bool',
    )
    response_headers: tuple[str, ...] = _option(
        default_factory=tuple,
        doc=(
            'Default response headers in lowercase `name: value` form, added '
            'only when the application did not set that name itself. Repeat '
            'the flag to add more headers.'
        ),
        cli_help=(
            'Default response header in lowercase "name: value" form '
            '(repeatable; skipped if the app sets that header).'
        ),
        env_parse=_parse_header_lines,
        converter=_normalize_header_tuple,
        cli_flags=('--header',),
        cli_action='append',
        cli_type=str,
        cli_metavar='HEADER',
    )
    # Constructor-only sugar for the overwhelmingly common one-TCP-listener
    # case. `bind` is the one stored endpoint representation, so replace()
    # keeps it without callers having to clear synchronized shadow fields.
    host: InitVar[str | None] = None
    port: InitVar[int | None] = None

    if TYPE_CHECKING:

        def __init__(
            self,
            *,
            root_path: str = '',
            lifespan: LifespanMode = 'auto',
            timeout_lifespan_startup: float | None = 60.0,
            timeout_lifespan_shutdown: float | None = 30.0,
            bind: str | Iterable[str] | None = ...,
            unix_permissions: int | None = None,
            backlog: int = 1024,
            reuse_port: bool = False,
            certfile: str | os.PathLike[str] | None = None,
            keyfile: str | os.PathLike[str] | None = None,
            ca_certs: str | os.PathLike[str] | None = None,
            client_cert_mode: ClientCertMode = 'none',
            pidfile: str | os.PathLike[str] | None = None,
            user: str | int | None = None,
            group: str | int | None = None,
            umask: int | None = None,
            workers: int = 1,
            runtime_threads: int = 2,
            loop: LoopImpl = 'auto',
            loop_threads: int = 1,
            max_requests: int | None = None,
            max_requests_jitter: int = 0,
            timeout_worker_healthcheck: float | None = 30.0,
            http1: bool = True,
            grpc: bool = False,
            access_log: bool = True,
            log_format: LogFormat = 'text',
            h2_max_concurrent_streams: int = 256,
            limit_request_head_size: int | None = 1_048_576,
            limit_request_line: int | None = 16_384,
            limit_request_fields: int | None = 100,
            limit_request_field_size: int | None = 32_768,
            h2_max_header_list_size: int | None = 1_048_576,
            h2_max_header_block_size: int | None = 1_048_576,
            h2_max_inbound_frame_size: int = 65_536,
            h2_initial_stream_window_size: int = 8_388_608,
            h2_initial_connection_window_size: int = 8_388_608,
            max_request_body_size: int | None = 1_073_741_824,
            request_policies: tuple[RequestPolicy, ...] = (),
            limit_concurrency: int | None = None,
            limit_connections: int | None = None,
            timeout_handshake: float | None = 5.0,
            timeout_graceful_shutdown: float = 30.0,
            timeout_keep_alive: float | None = 120.0,
            timeout_request_header: float | None = 10.0,
            timeout_request_body_idle: float | None = 60.0,
            timeout_h2_response_stall: float | None = 60.0,
            timeout_h2_write: float | None = 60.0,
            websocket_max_message_size: int | None = 16_777_216,
            websocket_per_message_deflate: bool = True,
            websocket_ping_interval: float | None = 60.0,
            timeout_websocket_ping: float | None = 30.0,
            proxy_headers: bool = False,
            trusted_peers: str | Iterable[str] | None = ...,
            forwarded_fields: str | Iterable[ForwardedField] | None = ...,
            proxy_protocol: ProxyProtocolMode = 'off',
            server_header: ServerHeaderMode = 'off',
            date_header: bool = True,
            response_headers: str | Iterable[str] | None = (),
            host: str | None = None,
            port: int | None = None,
        ) -> None: ...

    def __post_init__(self, host: str | None, port: int | None) -> None:
        bind_was_explicit = self.bind is not _DEFAULT_BIND_SENTINEL
        for option in config_options():
            normalized = option.metadata.normalize(getattr(self, option.name))
            object.__setattr__(self, option.name, normalized)
        convenience_bind = bind_from_convenience(host, port)
        if convenience_bind is not None:
            if bind_was_explicit:
                raise ValueError('bind cannot be combined with host or port')
            object.__setattr__(self, 'bind', convenience_bind)
        # Port 0 is no exception: listeners that ask for it share the one port
        # the kernel assigns, so a repeated `host:0` is the same listener twice
        # and the second bind fails with EADDRINUSE.
        seen: set[BindSpec] = set()
        for bind in self.bind:
            spec = parse_bind_spec(bind)
            if spec in seen:
                raise ValueError(f'duplicate bind entry: {bind!r}')
            seen.add(spec)
        if self.reuse_port:
            if not hasattr(socket, 'SO_REUSEPORT'):
                raise NotImplementedError(
                    'reuse_port is not supported on this platform'
                )
            for bind in self.bind:
                if bind.startswith(('unix:', 'fd://')):
                    raise ValueError('reuse_port supports TCP listeners only')
        if self.loop == 'uvloop':
            if sys.platform == 'win32':
                raise NotImplementedError("loop='uvloop' is not supported on Windows")
            if importlib.util.find_spec('uvloop') is None:
                raise ModuleNotFoundError(
                    "loop='uvloop' requires the uvloop package — install it with "
                    "the 'h2corn[uvloop]' extra",
                    name='uvloop',
                )
        tls_enabled = self.certfile is not None or self.keyfile is not None
        if tls_enabled and (self.certfile is None or self.keyfile is None):
            raise ValueError('certfile and keyfile must be configured together')
        if self.ca_certs is not None and self.client_cert_mode == 'none':
            raise ValueError(
                'ca_certs requires client_cert_mode to be optional or required'
            )
        if self.client_cert_mode != 'none' and self.ca_certs is None:
            raise ValueError('client_cert_mode optional/required requires ca_certs')
        if (
            self.ca_certs is not None or self.client_cert_mode != 'none'
        ) and not tls_enabled:
            raise ValueError(
                'client certificate verification requires certfile and keyfile'
            )
        if tls_enabled:
            for bind in self.bind:
                match parse_bind_spec(bind):
                    case UnixBindSpec():
                        raise ValueError('TLS is supported only on TCP listeners')
                    case TcpBindSpec() | FdBindSpec():
                        pass
        if self.max_requests_jitter > 0 and self.max_requests is None:
            raise ValueError('max_requests_jitter requires max_requests')
        # `proxy_headers` is the only spelling of "believe this peer's
        # forwarding headers". Turning it on while nothing can be believed, or
        # while no peer can ever be trusted, is the same state as leaving it
        # off, described by a configuration that claims the opposite.
        if self.proxy_headers:
            if not self.forwarded_fields:
                raise ValueError(
                    'proxy_headers requires at least one forwarded_fields entry '
                    '— use proxy_headers=False to process no forwarding headers'
                )
            if not self.trusted_peers:
                raise ValueError(
                    'proxy_headers requires at least one trusted_peers entry '
                    '— use proxy_headers=False to trust no peer'
                )
        if self.h2_initial_stream_window_size > self.h2_initial_connection_window_size:
            raise ValueError(
                'h2_initial_stream_window_size '
                f"'{self.h2_initial_stream_window_size}' exceeds "
                'h2_initial_connection_window_size '
                f"'{self.h2_initial_connection_window_size}': "
                'a stream window cannot exceed its connection window'
            )

    def __reduce__(self) -> tuple[object, tuple[Any, ...]]:
        values = {item.name: getattr(self, item.name) for item in fields(self)}
        args = (values,) if type(self) is Config else (values, type(self))
        return _restore_config_v1, args

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Self:
        """Build a [`Config`][h2corn.Config] from `H2CORN_*` environment variables.

        Each field maps to `H2CORN_<FIELD_NAME>` (unset variables use defaults;
        unknown `H2CORN_*` names raise `ValueError`; other names are ignored).
        `H2CORN_HOST` and `H2CORN_PORT` apply only when `H2CORN_BIND` is unset.

        Args:
            env: Environment mapping to read; defaults to `os.environ`.

        Raises:
            ValueError: An unknown `H2CORN_*` variable is present, a value
                cannot be parsed, or [`Config`][h2corn.Config] validation fails.

        Examples:
            >>> config = Config.from_env(
            ...     {'H2CORN_BIND': '127.0.0.1:9000', 'H2CORN_WORKERS': '2'}
            ... )
            >>> (config.bind, config.workers)
            (('127.0.0.1:9000',), 2)
        """
        return cls(**env_values(env))

    @classmethod
    def from_mapping(cls, data: Mapping[str, object]) -> Self:
        """Build a [`Config`][h2corn.Config] from a plain mapping (e.g. parsed JSON or TOML).

        Keys must be `Config` field names or `host`/`port`. String values use
        the same parsing rules as environment variables; non-strings are passed
        directly to [`Config`][h2corn.Config] validation.

        Args:
            data: Mapping of `Config` field names (or `host`/`port`) to values.

        Raises:
            ValueError: Unknown keys are present, a string value cannot be
                parsed, or [`Config`][h2corn.Config] validation fails.

        Examples:
            >>> config = Config.from_mapping(
            ...     {'workers': '2', 'access_log': 'false'}
            ... )
            >>> (config.workers, config.access_log)
            (2, False)
        """
        option_map = {option.name: option for option in config_options()}
        if unknown := sorted(data.keys() - option_map.keys() - CONVENIENCE_KEYS):
            raise _unknown_names('config keys', unknown)

        values: dict[str, Any] = {}
        for key, value in data.items():
            option = option_map.get(key)
            if option is None:
                continue
            if isinstance(value, str):
                values[option.name] = option.metadata.env_parse(value)
            elif option.name == 'request_policies':
                values[option.name] = _request_policies_from_mapping(value)
            else:
                values[option.name] = value
        values |= {
            key: CONVENIENCE_PARSERS[key](raw) if isinstance(raw, str) else raw
            for key in CONVENIENCE_KEYS & data.keys()
            for raw in (data[key],)
        }
        return cls(**values)

    @classmethod
    def from_toml(cls, path: str | os.PathLike[str]) -> Self:
        """Build a [`Config`][h2corn.Config] from a TOML file.

        Top-level keys map to `Config` fields (or `host`/`port`);
        `request_policies` uses an array of tables (`[[request_policies]]`).
        Validation delegates to [`from_mapping`][h2corn.Config.from_mapping].

        Args:
            path: Path to the TOML configuration file.

        Raises:
            OSError: The file cannot be opened or read.
            tomllib.TOMLDecodeError: The file is not valid TOML.
            ValueError: Unknown keys or invalid values are present.

        Examples:
            ```toml
            bind = ["127.0.0.1:8000"]
            workers = 4

            [[request_policies]]
            path = "/example.Chat/*"
            max_request_body_size = 0
            timeout_request_body_idle = 0
            ```

            ```python
            from h2corn import Config

            config = Config.from_toml('h2corn.toml')
            ```
        """
        import tomllib

        path = Path(path)
        with path.open('rb') as handle:
            data = tomllib.load(handle)
        return cls.from_mapping(data)


def _restore_config_v1(
    values: dict[str, Any], config_type: type[Config] = Config
) -> Config:
    restored = dict(values)
    for legacy, current in (
        ('h2_timeout_response_stall', 'timeout_h2_response_stall'),
        ('h2_timeout_write', 'timeout_h2_write'),
    ):
        if legacy in restored and current not in restored:
            restored[current] = restored.pop(legacy)
    return config_type(**restored)


def _restore_request_policy_v1(
    values: dict[str, Any], policy_type: type[RequestPolicy] = RequestPolicy
) -> RequestPolicy:
    restored = dict(values)
    if (
        'h2_timeout_response_stall' in restored
        and 'timeout_h2_response_stall' not in restored
    ):
        restored['timeout_h2_response_stall'] = restored.pop(
            'h2_timeout_response_stall'
        )
    return policy_type(**restored)
