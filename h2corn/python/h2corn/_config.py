from __future__ import annotations

import importlib.util
import ipaddress
import math
import os
import re
import socket
import string
import struct
import sys
import tomllib
from collections.abc import Callable, Iterable, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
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

from h2corn._log import Event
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
_PROXY_PROTOCOL_MODES = get_args(ProxyProtocolMode)
_LOG_FORMATS = get_args(LogFormat)
_LIFESPAN_MODES = get_args(LifespanMode)
_SERVER_HEADER_MODES = get_args(ServerHeaderMode)
_CLIENT_CERT_MODES = get_args(ClientCertMode)
_LOOP_IMPLS = get_args(LoopImpl)
CONFIG_PATH_ENV_VAR = 'H2CORN_CONFIG'
UNSET_ENV_VAR = 'H2CORN_UNSET'
_OPTION_METADATA_KEY = 'h2corn_option'
_H2_MIN_FRAME_SIZE = 16_384
_H2_MAX_FRAME_SIZE = 16_777_215
_H2_MIN_WINDOW_SIZE = 65_535
_H2_MAX_WINDOW_SIZE = 2_147_483_647
_C_INT_MAX = (1 << (struct.calcsize('i') * 8 - 1)) - 1
_USIZE_MAX = 2 * sys.maxsize + 1
_U32_MAX = (1 << 32) - 1
_U64_MAX = (1 << 64) - 1
DEFAULT_BIND = ('127.0.0.1:8000',)


class _DefaultBind(tuple[str, ...]):
    __slots__ = ()


# Distinct sentinel tuple so `Config(bind=DEFAULT_BIND, port=9000)` is detected
# as an explicit `bind` argument rather than conflated with the default.
_DEFAULT_BIND_SENTINEL: tuple[str, ...] = _DefaultBind(DEFAULT_BIND)
_Normalize = Callable[[Any], Any]
_Parse = Callable[[str], Any]
_T = TypeVar('_T')
_InputT = TypeVar('_InputT')
_ClassT = TypeVar('_ClassT')


def _identity(value: Any) -> Any:
    return value


# Source labels belong to one parse/validation call, never to the immutable
# effective configuration (which can be replaced, serialized, or reused).
_SOURCE_NAMES: ContextVar[Mapping[str, str] | None] = ContextVar(
    'h2corn_config_source_names', default=None
)


@contextmanager
def config_source_names(names: Mapping[str, str]):
    token = _SOURCE_NAMES.set(names)
    try:
        yield
    finally:
        _SOURCE_NAMES.reset(token)


def option_name(name: str) -> str:
    names = _SOURCE_NAMES.get()
    return name if names is None else names.get(name, name)


def _parse_integer(value: str) -> int:
    try:
        return int(value)
    except ValueError as exc:
        raise ValueError(f'expected a base-10 integer, got {value!r}') from exc


# `host` and `port` are not options in their own right -- they compose into
# `bind` -- so both ingresses have to convert them by hand. One table, so the
# environment and a parsed mapping cannot disagree about what `port` accepts.
CONVENIENCE_PARSERS: Mapping[str, Callable[[str], object]] = {
    'host': str,
    'port': _parse_integer,
}
CONVENIENCE_KEYS = frozenset(CONVENIENCE_PARSERS)


def _parse_bool(value: str) -> bool:
    normalized = value.strip().lower()
    if normalized in {'1', 'true', 'yes', 'on'}:
        return True
    if normalized in {'0', 'false', 'no', 'off'}:
        return False
    raise ValueError(
        f'expected true or false (also yes/no, on/off, or 1/0), got {value!r}'
    )


def _is_none(value: object) -> bool:
    return isinstance(value, str) and value.strip().lower() == 'none'


def _parse_optional_int(value: str) -> int | None:
    if _is_none(value):
        return None
    try:
        return int(value)
    except ValueError as exc:
        raise ValueError(
            f'expected a base-10 integer or "none" to disable, got {value!r}'
        ) from exc


def _parse_optional_float(value: str) -> float | None:
    if _is_none(value):
        return None
    try:
        return float(value)
    except ValueError as exc:
        raise ValueError(
            f'expected a positive number of seconds or "none" to disable, got {value!r}'
        ) from exc


def _parse_seconds(value: str) -> float:
    try:
        return float(value)
    except ValueError as exc:
        raise ValueError(
            f'expected a non-negative number of seconds, got {value!r}'
        ) from exc


def _parse_optional_octal(value: str) -> int | None:
    if _is_none(value):
        return None
    try:
        return int(value, 8)
    except ValueError as exc:
        raise ValueError(
            f'expected an octal integer from 0o000 to 0o777 or "none" to unset, got {value!r}'
        ) from exc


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
        raise ValueError(
            f'invalid {option_name("trusted_peers")} entry: {value!r}; '
            "expected an IP address, CIDR network, 'unix', or '*' on its own"
        ) from exc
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
    label = option_name('bind')
    target = f'{kind} bind target' if label == 'bind' else f'{label} {kind} target'
    return ValueError(
        f'invalid {target} {value!r}: {detail}; '
        'expected HOST:PORT, [IPv6]:PORT, unix:PATH, or fd://N'
    )


def _normalize_str_tuple(value: object, name: str) -> tuple[str, ...]:
    """Map None to (), split strings on commas, and stringify collection entries."""
    if value is None:
        return ()
    if isinstance(value, str):
        return _parse_csv_tuple(value)
    if not isinstance(value, Iterable):
        raise TypeError(
            f'{option_name(name)} must be a comma-separated string, iterable of strings, or None'
        )
    return tuple(str(item) for item in cast('Iterable[object]', value))


def _normalize_header_tuple(value: object) -> tuple[str, ...]:
    """Map None to (), split strings on newlines (preserving commas in values), and stringify collections."""
    if value is None:
        return ()
    label = option_name('response_headers')
    if isinstance(value, str):
        headers = _parse_header_lines(value)
    elif isinstance(value, Iterable):
        headers = tuple(str(item) for item in cast('Iterable[object]', value))
    else:
        raise TypeError(
            f'{label} must be a newline-separated string, iterable of strings, or None'
        )
    if headers:
        from h2corn._lib import validate_response_headers

        try:
            validate_response_headers(headers)
        except ValueError as exc:
            raise ValueError(f'{label}: {exc}') from exc
    return headers


def _normalize_trusted_peers(value: _StringTupleValue) -> tuple[str, ...]:
    """Normalize a string or collection, then validate each proxy peer."""
    peers = tuple(
        _validate_trusted_peer(entry)
        for entry in _normalize_str_tuple(value, 'trusted_peers')
    )
    if '*' in peers and len(peers) > 1:
        # '*' trusts every peer, so a narrower entry beside it restricts nothing.
        raise ValueError(
            f"{option_name('trusted_peers')} '*' trusts every peer and cannot be combined with other entries"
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
            for entry in _normalize_str_tuple(value, 'forwarded_fields')
            if entry.strip()
        )
    )
    unknown = tuple(field for field in fields if field not in _FORWARDED_FIELD_NAMES)
    if unknown:
        raise ValueError(
            f'invalid {option_name("forwarded_fields")} entry: {unknown[0]!r}; '
            f'accepted values are: {", ".join(_FORWARDED_FIELD_NAMES)}'
        )
    x_family = tuple(field for field in fields if field != 'forwarded')
    if 'forwarded' in fields and x_family:
        raise ValueError(
            f"{option_name('forwarded_fields')} cannot combine 'forwarded' with "
            f'X-family field(s): {", ".join(repr(field) for field in x_family)}'
        )
    return cast('tuple[ForwardedField, ...]', fields)


def nonempty_path_text(value: str) -> str:
    if not value:
        raise ValueError('path must not be empty; supply a filesystem path')
    return value


def parse_path(value: str | os.PathLike[str]) -> Path:
    return Path(nonempty_path_text(os.fspath(value)))


def _optional_path(name: str) -> Callable[[_PathValue], Path | None]:
    def normalize(value: _PathValue) -> Path | None:
        """Convert string and PathLike inputs to Path while preserving None."""
        if value is None or isinstance(value, Path):
            return value
        try:
            return parse_path(value)
        except ValueError as exc:
            raise ValueError(f'{option_name(name)}: {exc}') from exc
        except TypeError as exc:
            raise TypeError(
                f'{option_name(name)} must be a path string, os.PathLike[str], or None: {exc}'
            ) from exc

    return normalize


def _optional_principal(name: str) -> Callable[[_PrincipalValue], str | int | None]:
    def normalize(value: _PrincipalValue) -> str | int | None:
        """Accept None, an exact int, or a non-empty str; decimal strings become ints."""
        if value is None:
            return None
        # Exact int only: bool is a subclass of int and must not become a uid/gid.
        if type(value) is int:
            if value < 0:
                raise ValueError(f'{option_name(name)} must be non-negative')
            return value
        if type(value) is not str:
            raise TypeError(
                f'{option_name(name)} must be a non-empty name, non-negative integer ID, or None, got {type(value).__name__}'
            )
        if not value:
            raise ValueError(
                f'{option_name(name)} must not be empty; expected a name or non-negative integer ID'
            )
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
        raise _invalid_bind_target('listener', value, 'entries must not be empty')
    if value.startswith('unix:'):
        raw_path = value.removeprefix('unix:')
        if not raw_path:
            raise _invalid_bind_target('unix', value, 'path must not be empty')
        return UnixBindSpec(Path(raw_path))
    if value.startswith('fd://'):
        try:
            fd = int(value.removeprefix('fd://'))
        except ValueError as exc:
            raise _invalid_bind_target(
                'fd', value, 'expected a non-negative descriptor number'
            ) from exc
        if not 0 <= fd <= _C_INT_MAX:
            raise _invalid_bind_target(
                'fd', value, f'descriptor must be between 0 and {_C_INT_MAX}'
            )
        return FdBindSpec(fd)
    if value.startswith('['):
        host, sep, port = value[1:].rpartition(']:')
    else:
        host, sep, port = value.rpartition(':')
    if not sep:
        raise _invalid_bind_target('TCP', value, 'expected host:port')
    if not host:
        raise _invalid_bind_target('TCP', value, 'host must not be empty')
    try:
        tcp_port = int(port)
    except ValueError as exc:
        raise _invalid_bind_target(
            'TCP', value, 'port must be an integer from 0 to 65535'
        ) from exc
    if not 0 <= tcp_port <= 65_535:
        raise _invalid_bind_target('TCP', value, 'port must be between 0 and 65535')
    return TcpBindSpec(host, tcp_port)


def format_tcp_bind(host: str, port: int) -> str:
    if ':' in host and not host.startswith('['):
        return f'[{host}]:{port}'
    return f'{host}:{port}'


def _normalize_bind_specs(value: object) -> tuple[str, ...]:
    """Normalize bind strings or collections to validated listener strings."""
    if value is None or value is _DEFAULT_BIND_SENTINEL:
        return DEFAULT_BIND
    if isinstance(value, str):
        items = _parse_bind_env(value)
    elif isinstance(value, Iterable):
        items = tuple(
            item
            for item in (str(item).strip() for item in cast('Iterable[object]', value))
            if item
        )
    else:
        raise TypeError(
            f'{option_name("bind")} must be a listener string, iterable of listener strings, or None'
        )
    if not items:
        raise ValueError(
            f'{option_name("bind")} must contain at least one HOST:PORT, [IPv6]:PORT, unix:PATH, or fd://N entry'
        )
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
        raise ValueError(f'{option_name("bind")} cannot mix port 0 with explicit ports')
    return tuple(normalized)


def bind_from_convenience(
    host: str | None,
    port: int | None,
) -> tuple[str, ...] | None:
    if host is None and port is None:
        return None
    if host is not None:
        if not isinstance(host, str):  # pyright: ignore[reportUnnecessaryIsInstance] - Runtime guard for untyped callers.
            raise TypeError(
                f'{option_name("host")} must be a str or None, got {type(host).__name__}'
            )
        if not host.strip() or host == '[]':
            raise ValueError(
                f'{option_name("host")} must not be empty; expected a TCP host name or IP address'
            )
        if host.startswith('[') != host.endswith(']'):
            raise ValueError(
                f'{option_name("host")} must be a host name or IP address; IPv6 brackets must be paired'
            )
    if port is not None:
        if type(port) is not int:
            raise TypeError(
                f'{option_name("port")} must be an int from 0 to 65535 or None, got {type(port).__name__}'
            )
        if not 0 <= port <= 65_535:
            raise ValueError(f'{option_name("port")} must be between 0 and 65535')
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
    name: str,
    choices: tuple[_T, ...],
) -> Callable[[str], _T]:
    accepted = ', '.join(repr(choice) for choice in choices)

    def normalize(value: str) -> _T:
        if value not in choices:
            raise ValueError(
                f'invalid {option_name(name)}: {value!r}; accepted values are: {accepted}'
            )
        return cast('_T', value)

    return normalize


_normalize_proxy_protocol = _choice_normalizer('proxy_protocol', _PROXY_PROTOCOL_MODES)
_normalize_server_header = _choice_normalizer('server_header', _SERVER_HEADER_MODES)
_normalize_log_format = _choice_normalizer('log_format', _LOG_FORMATS)
_normalize_lifespan = _choice_normalizer('lifespan', _LIFESPAN_MODES)
_normalize_client_cert_mode = _choice_normalizer('client_cert_mode', _CLIENT_CERT_MODES)
_normalize_loop = _choice_normalizer('loop', _LOOP_IMPLS)


def _bounded_int(
    name: str,
    *,
    minimum: int,
    maximum: int | None = None,
    unit: str = '',
    octal: bool = False,
    none: str = '',
) -> Callable[[int], int]:
    min_text = oct(minimum) if octal else str(minimum)
    max_text = oct(maximum) if octal and maximum is not None else str(maximum)
    form = 'an octal integer' if octal else 'an integer'
    units = f' ({unit})' if unit else ''
    upper = f' and at most {max_text}' if maximum is not None else ''

    def normalize(value: int) -> int:
        # Exact built-in int only; bool and int subclasses do not coerce.
        if type(value) is not int:
            raise TypeError(
                f'{option_name(name)} must be {form} from {min_text}'
                f'{f" to {max_text}" if maximum is not None else " upward"}'
                f'{units}{none}, got {type(value).__name__}'
            )
        if value < minimum or (maximum is not None and value > maximum):
            raise ValueError(
                f'{option_name(name)} must be at least {min_text}{upper}{units}{none}'
            )
        return value

    return normalize


def _optional_bounded_int(
    name: str,
    *,
    minimum: int,
    maximum: int | None = None,
    unit: str = '',
    octal: bool = False,
    none: str = ' or None ("none" in CLI, env or TOML) to disable',
) -> Callable[[int | None], int | None]:
    normalize_int = _bounded_int(
        name,
        minimum=minimum,
        maximum=maximum,
        unit=unit,
        octal=octal,
        none=' or None ("none" in CLI, env or TOML) to unset' if octal else none,
    )

    def normalize(value: int | None) -> int | None:
        return None if value is None else normalize_int(value)

    return normalize


def _seconds(
    name: str, *, positive: bool, none: str = '', native: bool = True
) -> Callable[[float], float]:
    form = 'positive' if positive else 'non-negative'
    bounds = ' within the runtime monotonic-clock range' if native else ''
    expected = f'a {form} finite number of seconds{bounds}{none}'

    def normalize(value: float) -> float:
        if type(value) is not int and type(value) is not float:
            raise TypeError(
                f'{option_name(name)} must be {expected}, got {type(value).__name__}'
            )
        try:
            seconds = float(value)
        except OverflowError as exc:
            raise OverflowError(f'{option_name(name)} must be {expected}') from exc
        if not math.isfinite(seconds) or seconds < 0 or (positive and seconds == 0):
            raise ValueError(f'{option_name(name)} must be {expected}')
        if native:
            from h2corn._lib import duration_fits_monotonic_clock

            if not duration_fits_monotonic_clock(seconds):
                raise ValueError(f'{option_name(name)} must be {expected}')
        return seconds

    return normalize


def _optional_seconds(
    name: str, *, positive: bool, native: bool = True
) -> Callable[[float | None], float | None]:
    none = (
        ' or None ("none" in CLI, env or TOML) to disable'
        if positive
        else ' or None to inherit ("none" or 0 disables)'
    )
    normalize_float = _seconds(name, positive=positive, none=none, native=native)

    def normalize(value: float | None) -> float | None:
        return None if value is None else normalize_float(value)

    return normalize


def _root_path(value: object) -> str:
    if not isinstance(value, str):
        raise TypeError(
            f'{option_name("root_path")} must be a str, got {type(value).__name__}'
        )
    try:
        value.encode('utf-8')
    except UnicodeEncodeError as exc:
        raise ValueError(
            f'{option_name("root_path")} must contain valid Unicode text'
        ) from exc
    return value


def _exact_bool(name: str) -> Callable[[bool], bool]:
    def normalize(value: bool) -> bool:
        if type(value) is not bool:
            raise TypeError(
                f'{option_name(name)} must be a bool (True or False), got {type(value).__name__}'
            )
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
    'max_request_body_size',
    minimum=0,
    maximum=_U64_MAX,
    unit='bytes',
    none=' or None to inherit ("none" or 0 disables)',
)
_VALIDATE_POLICY_BODY_IDLE = _optional_seconds(
    'timeout_request_body_idle', positive=False
)
_VALIDATE_POLICY_RESPONSE_STALL = _optional_seconds(
    'timeout_h2_response_stall', positive=False
)


@dataclass(frozen=True, slots=True, kw_only=True)
class RequestPolicy:
    """Path-specific body and HTTP/2 response-stall policy overrides.

    A matching rule takes precedence over global [`Config`][h2corn.Config]
    settings and over native gRPC streaming defaults. Omitted (`None`) fields
    inherit the global `Config` setting. Use `"none"` (or `0`) to disable
    the limit or timer for matching paths. Values set to `"none"` are stored
    as numeric zero. Native gRPC admission remains controlled by
    `Config.grpc` (when disabled, native gRPC receives HTTP 415 even if a rule
    matches).

    Timeout fields accept exact integers or floats and normalize to `float`;
    booleans, non-finite numbers, negative values, and durations outside the
    runtime monotonic-clock range are rejected.

    Attributes:
        path: Exact ASCII request path or slash-delimited subtree ending in
            `/*`. Matched case-sensitively without query strings or
            percent-decoding; `/service/*` matches `/service/` and descendants,
            not `/service`.
        max_request_body_size: Maximum request body bytes (`0` through
            `2**64 - 1`), `"none"` or `0` to disable, or `None` to inherit.
        timeout_request_body_idle: Maximum idle seconds while reading a request
            body, `"none"` or `0` to disable, or `None` to inherit.
        timeout_h2_response_stall: Maximum seconds HTTP/2 response bytes may
            stay blocked by peer flow control, `"none"` or `0` to disable, or
            `None` to inherit.

    Raises:
        TypeError: A field has the wrong Python type.
        ValueError: The path or a numeric field is outside its accepted range.
    """

    path: str
    max_request_body_size: int | None = None
    timeout_request_body_idle: float | None = None
    timeout_h2_response_stall: float | None = None

    if TYPE_CHECKING:

        def __init__(
            self,
            *,
            path: str,
            max_request_body_size: int | Literal['none'] | None = None,
            timeout_request_body_idle: float | Literal['none'] | None = None,
            timeout_h2_response_stall: float | Literal['none'] | None = None,
        ) -> None: ...

    def __reduce__(self) -> tuple[object, tuple[Any, ...]]:
        values = {item.name: getattr(self, item.name) for item in fields(self)}
        args = (values,) if type(self) is RequestPolicy else (values, type(self))
        return _restore_request_policy_v1, args

    def __post_init__(self) -> None:
        object.__setattr__(self, 'path', _request_policy_path(self.path))
        object.__setattr__(
            self,
            'max_request_body_size',
            _VALIDATE_POLICY_BODY_SIZE(
                0
                if _is_none(self.max_request_body_size)
                else self.max_request_body_size
            ),
        )
        object.__setattr__(
            self,
            'timeout_request_body_idle',
            _VALIDATE_POLICY_BODY_IDLE(
                0
                if _is_none(self.timeout_request_body_idle)
                else self.timeout_request_body_idle
            ),
        )
        object.__setattr__(
            self,
            'timeout_h2_response_stall',
            _VALIDATE_POLICY_RESPONSE_STALL(
                0
                if _is_none(self.timeout_h2_response_stall)
                else self.timeout_h2_response_stall
            ),
        )


_REQUEST_POLICY_FIELDS = frozenset(item.name for item in fields(RequestPolicy))


def _request_policy_from_mapping(value: object) -> RequestPolicy:
    if not isinstance(value, Mapping):
        raise TypeError(f'{option_name("request_policies")} entries must be tables')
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
            f'{option_name("request_policies")} entries require path and accept only '
            'max_request_body_size, timeout_request_body_idle, and '
            'timeout_h2_response_stall (' + '; '.join(details) + ')'
        )
    return RequestPolicy(
        path=cast('str', mapping['path']),
        max_request_body_size=cast(
            'int | Literal["none"] | None', mapping.get('max_request_body_size')
        ),
        timeout_request_body_idle=cast(
            'float | Literal["none"] | None', mapping.get('timeout_request_body_idle')
        ),
        timeout_h2_response_stall=cast(
            'float | Literal["none"] | None', mapping.get('timeout_h2_response_stall')
        ),
    )


def _request_policies_from_mapping(value: object) -> tuple[RequestPolicy, ...]:
    if not isinstance(value, tuple | list):
        raise TypeError(f'{option_name("request_policies")} must be an array of tables')
    items = cast('tuple[object, ...] | list[object]', value)
    return tuple(
        item if type(item) is RequestPolicy else _request_policy_from_mapping(item)
        for item in items
    )


def _parse_toml_value(value: str, expected: str) -> object:
    prefix = 'value = '
    try:
        return tomllib.loads(prefix + value)['value']
    except tomllib.TOMLDecodeError as exc:
        if sys.version_info >= (3, 14):
            raise tomllib.TOMLDecodeError(
                f'expected {expected}: {exc.msg}', value, max(0, exc.pos - len(prefix))
            ) from exc
        detail = re.sub(
            r'\(at line 1, column (\d+)\)',
            lambda match: f'(at line 1, column {max(1, int(match[1]) - len(prefix))})',
            str(exc),
        )
        raise tomllib.TOMLDecodeError(f'expected {expected}: {detail}') from exc


def _parse_request_policies_toml(value: str) -> tuple[RequestPolicy, ...]:
    return _request_policies_from_mapping(
        _parse_toml_value(value, 'a TOML array of inline tables')
    )


def _parse_request_policy_cli(value: str) -> RequestPolicy:
    return _request_policy_from_mapping(
        _parse_toml_value(value, 'one TOML inline table')
    )


def _normalize_request_policies(
    value: tuple[RequestPolicy, ...],
) -> tuple[RequestPolicy, ...]:
    """Require an immutable tuple of validated RequestPolicy records."""
    if type(value) is not tuple:
        raise TypeError(
            f'{option_name("request_policies")} must be a tuple of RequestPolicy records, got {type(value).__name__}'
        )
    if any(type(policy) is not RequestPolicy for policy in value):
        raise TypeError(
            f'{option_name("request_policies")} must contain RequestPolicy records'
        )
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
    can_unset: bool = False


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

    def parse(self, raw: str, label: str) -> Any:
        return parse_option_text(self.metadata.env_parse, raw, label)

    @property
    def is_octal(self) -> bool:
        return self.metadata.env_parse is _parse_optional_octal

    def help_text(self) -> str:
        summary = self.metadata.cli_help or self.metadata.doc
        # ``None`` is a Python value; the shell spelling is "none".
        summary = summary.replace('`None` (or `"none"`)', '"none"')
        summary = summary.replace('None (or "none")', '"none"')
        summary = ' '.join(summary.replace('`', '').split())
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
    can_unset: bool = False,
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
    can_unset: bool = False,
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
    can_unset: bool = False,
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
    can_unset: bool = False,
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
    can_unset: bool = False,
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
            can_unset=can_unset,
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
def _declared_options(owner: type[Config | ImportSettings]) -> tuple[ConfigOption, ...]:
    options: list[ConfigOption] = []
    for config_field in fields(owner):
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


@_config_dataclass
class ImportSettings:
    """CLI application loading settings, separate from the server Config."""

    target: str
    factory: bool = _option(
        default=False,
        doc=(
            'Call the zero-argument target to construct an application on each request loop. '
            'The environment variable accepts true/false, yes/no, on/off, or 1/0 '
            '(case-insensitive). Use `--no-factory` to override a true environment value.'
        ),
        cli_help='Call the zero-argument target to construct an application on each request loop.',
        env_parse=_parse_bool,
        cli_action='bool',
    )
    app_dir: Path | None = _option(
        default=None,
        doc='Import the target from this directory instead of the current working directory. Relative paths are resolved from that working directory; empty paths are rejected.',
        env_parse=parse_path,
        cli_type=parse_path,
    )
    env_file: Path | None = _option(
        default=None,
        doc=(
            'Load application environment variables from this file before importing the target. '
            'Relative paths are resolved from the current working directory. Existing variables '
            'are not overwritten, and the file does not configure h2corn itself. Empty paths are rejected.'
        ),
        env_parse=parse_path,
        cli_type=parse_path,
    )


def import_options() -> tuple[ConfigOption, ...]:
    return _declared_options(ImportSettings)


def config_options() -> tuple[ConfigOption, ...]:
    return _declared_options(Config)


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


def parse_option_text(parse: _Parse, raw: str, label: str) -> Any:
    """Convert text without leaking a private parser's name to the operator."""
    try:
        return parse(raw)
    except tomllib.TOMLDecodeError as exc:
        if sys.version_info >= (3, 14):
            raise tomllib.TOMLDecodeError(
                f'{label}: {exc.msg}', exc.doc, exc.pos
            ) from exc
        raise tomllib.TOMLDecodeError(f'{label}: {exc}') from exc
    except (TypeError, ValueError, OverflowError) as exc:
        raise type(exc)(f'{label}: {exc}') from exc


def env_option_names(values: Mapping[str, object]) -> dict[str, str]:
    return {name: f'H2CORN_{name.upper()}' for name in values}


@cache
def unsettable_options() -> tuple[str, ...]:
    return tuple(
        option.name for option in config_options() if option.metadata.can_unset
    )


def unset_option_names(
    keys: Iterable[str], source: str, supplied: Mapping[str, str]
) -> dict[str, str]:
    # Use a separate control rather than reserving a filename or account name.
    allowed = unsettable_options()
    names: dict[str, str] = {}
    for key in keys:
        if key not in allowed:
            raise ValueError(
                f'{source}: cannot unset {key!r}; accepted options: {", ".join(allowed)}'
            )
        if key in supplied:
            raise ValueError(
                f'{source}: cannot unset {key!r} and set {supplied[key]} in the same source'
            )
        names[key] = f'{source} ({key})'
    return names


def env_values(
    env: Mapping[str, str],
) -> tuple[dict[str, Any], dict[str, str], tuple[str, ...]]:
    """Parse server values, their source names, and ignored listener overrides."""
    convenience = env_option_names(CONVENIENCE_PARSERS)
    known = {
        CONFIG_PATH_ENV_VAR,
        UNSET_ENV_VAR,
        *(option.env_var for option in config_options()),
        *(option.env_var for option in import_options()),
        *convenience.values(),
    }
    unknown = sorted(
        name for name in env if name.startswith('H2CORN_') and name not in known
    )
    if unknown:
        raise _unknown_names('environment variables', unknown, env_prefix='H2CORN_')
    values = {
        option.name: option.parse(raw, option.env_var)
        for option in config_options()
        if (raw := env.get(option.env_var)) is not None
    }
    names = env_option_names(values)
    if (raw := env.get(UNSET_ENV_VAR)) is not None:
        unset_names = unset_option_names(
            (key.strip() for key in raw.split(',')), UNSET_ENV_VAR, names
        )
        names.update(unset_names)
        values.update(dict.fromkeys(unset_names))
    if 'bind' in values:
        return values, names, tuple(var for var in convenience.values() if var in env)
    values |= {
        key: parse_option_text(parse, raw, convenience[key])
        for key, parse in CONVENIENCE_PARSERS.items()
        if (raw := env.get(convenience[key])) is not None
    }
    names.update(
        (key, variable) for key, variable in convenience.items() if key in values
    )
    return values, names, ()


def warn_ignored_bind_env(ignored: tuple[str, ...], log_format: LogFormat) -> None:
    if ignored:
        Event.ENV_BIND_OVERRIDE.log(
            'h2corn: warning: {detail}',
            log_format,
            detail=f'H2CORN_BIND is set; ignoring {", ".join(ignored)}',
        )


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
        converter=_root_path,
        cli_flags=('-r', '--root-path'),
    )
    lifespan: LifespanMode = _option(
        default='auto',
        doc='ASGI lifespan handling mode.',
        env_parse=str,
        converter=_normalize_lifespan,
        cli_choices=_LIFESPAN_MODES,
    )
    timeout_lifespan_startup: float | None = _option(
        default=60.0,
        doc='Maximum time to wait for ASGI lifespan startup in seconds. Use None (or "none") to disable.',
        env_parse=_parse_optional_float,
        converter=_optional_seconds(
            'timeout_lifespan_startup', positive=True, native=False
        ),
        cli_type=_parse_optional_float,
    )
    timeout_lifespan_shutdown: float | None = _option(
        default=30.0,
        doc='Maximum time to wait for ASGI lifespan shutdown in seconds. Use None (or "none") to disable.',
        env_parse=_parse_optional_float,
        converter=_optional_seconds(
            'timeout_lifespan_shutdown', positive=True, native=False
        ),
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
        doc='Octal mode from `0o000` to `0o777` for created Unix domain sockets; has no effect on TCP or inherited listeners. Use None (or "none") to use the mode assigned by the operating system.',
        env_parse=_parse_optional_octal,
        converter=_optional_bounded_int(
            'unix_permissions', minimum=0, maximum=0o777, octal=True
        ),
        cli_type=_parse_optional_octal,
    )
    backlog: int = _option(
        default=1024,
        doc='Maximum number of queued connections on the listening socket.',
        env_parse=_parse_integer,
        converter=_bounded_int(
            'backlog', minimum=1, maximum=_C_INT_MAX, unit='connections'
        ),
        cli_type=_parse_integer,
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
        env_parse=parse_path,
        converter=_optional_path('certfile'),
        cli_type=parse_path,
        can_unset=True,
    )
    keyfile: Path | None = _option(
        default=None,
        doc='PEM private key file for direct TLS. Encrypted keys are not supported.',
        env_parse=parse_path,
        converter=_optional_path('keyfile'),
        cli_type=parse_path,
        can_unset=True,
    )
    ca_certs: Path | None = _option(
        default=None,
        doc='PEM CA bundle used to verify client certificates for direct TLS.',
        env_parse=parse_path,
        converter=_optional_path('ca_certs'),
        cli_type=parse_path,
        can_unset=True,
    )
    client_cert_mode: ClientCertMode = _option(
        default='none',
        doc='Client certificate verification mode for direct TLS.',
        env_parse=str,
        converter=_normalize_client_cert_mode,
        cli_choices=_CLIENT_CERT_MODES,
    )
    pidfile: Path | None = _option(
        default=None,
        doc='Write the server process PID to this file. On POSIX, only its owner may write it; the process umask may further restrict access.',
        env_parse=parse_path,
        converter=_optional_path('pidfile'),
        cli_type=parse_path,
        can_unset=True,
    )
    user: str | int | None = _option(
        default=None,
        doc='User name or numeric UID for worker processes and created Unix sockets.',
        env_parse=str,
        converter=_optional_principal('user'),
        cli_flags=('-u', '--user'),
        cli_type=str,
        can_unset=True,
    )
    group: str | int | None = _option(
        default=None,
        doc='Group name or numeric GID for worker processes and created Unix sockets.',
        env_parse=str,
        converter=_optional_principal('group'),
        cli_flags=('-g', '--group'),
        cli_type=str,
        can_unset=True,
    )
    umask: int | None = _option(
        default=None,
        doc='Octal process umask to apply before creating files and sockets. Use None (or "none") to preserve the inherited umask.',
        env_parse=_parse_optional_octal,
        converter=_optional_bounded_int('umask', minimum=0, maximum=0o777, octal=True),
        cli_flags=('-m', '--umask'),
        cli_type=_parse_optional_octal,
    )
    workers: int = _option(
        default=1,
        doc='Number of worker processes to spawn.',
        env_parse=_parse_integer,
        converter=_bounded_int('workers', minimum=1, unit='processes'),
        cli_flags=('-w', '--workers'),
        cli_type=_parse_integer,
    )
    runtime_threads: int = _option(
        default=2,
        doc='Number of Tokio runtime worker threads per worker process.',
        env_parse=_parse_integer,
        converter=_bounded_int(
            'runtime_threads', minimum=1, maximum=_USIZE_MAX, unit='threads'
        ),
        cli_type=_parse_integer,
    )
    loop: LoopImpl = _option(
        default='auto',
        doc="Python event-loop implementation: 'auto' uses uvloop when installed (the 'h2corn[uvloop]' extra), otherwise the stdlib asyncio loop. h2corn runs its I/O in Rust, so this only affects how application callbacks are scheduled.",
        env_parse=str,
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
        env_parse=_parse_integer,
        converter=_bounded_int(
            'loop_threads', minimum=1, maximum=_USIZE_MAX, unit='threads'
        ),
        cli_type=_parse_integer,
    )
    max_requests: int | None = _option(
        default=None,
        doc='Maximum number of requests or WebSocket sessions a worker should complete before retiring. Use None (or "none") to disable.',
        env_parse=_parse_optional_int,
        converter=_optional_bounded_int(
            'max_requests', minimum=1, maximum=_U64_MAX, unit='requests'
        ),
        cli_type=_parse_optional_int,
    )
    max_requests_jitter: int = _option(
        default=0,
        doc='Maximum jitter added to max_requests to stagger worker retirements. Use 0 to add no jitter.',
        env_parse=_parse_integer,
        converter=_bounded_int('max_requests_jitter', minimum=0, unit='requests'),
        cli_type=_parse_integer,
    )
    timeout_worker_healthcheck: float | None = _option(
        default=30.0,
        doc='Maximum time in seconds between worker healthcheck heartbeats before the supervisor replaces the worker. Use None (or "none") to disable.',
        env_parse=_parse_optional_float,
        converter=_optional_seconds(
            'timeout_worker_healthcheck', positive=True, native=False
        ),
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
        env_parse=str,
        converter=_normalize_log_format,
        cli_choices=_LOG_FORMATS,
    )
    h2_max_concurrent_streams: int = _option(
        default=256,
        doc='Maximum active HTTP/2 streams per connection. At least 1.',
        env_parse=_parse_integer,
        converter=_bounded_int(
            'h2_max_concurrent_streams', minimum=1, maximum=_U32_MAX
        ),
        cli_type=_parse_integer,
    )
    limit_request_head_size: int | None = _option(
        default=1_048_576,
        doc='Maximum total HTTP/1.1 request head size in bytes. Use None (or "none") for no limit.',
        env_parse=_parse_optional_int,
        converter=_optional_bounded_int(
            'limit_request_head_size', minimum=1, maximum=_USIZE_MAX, unit='bytes'
        ),
        cli_type=_parse_optional_int,
    )
    limit_request_line: int | None = _option(
        default=16_384,
        doc='Maximum HTTP/1.1 request line size in bytes. Use None (or "none") for no limit.',
        env_parse=_parse_optional_int,
        converter=_optional_bounded_int(
            'limit_request_line', minimum=1, maximum=_USIZE_MAX, unit='bytes'
        ),
        cli_type=_parse_optional_int,
    )
    limit_request_fields: int | None = _option(
        default=100,
        doc='Maximum number of request header fields; HTTP/2 counts every decoded field, including duplicates. Use None (or "none") for no limit.',
        env_parse=_parse_optional_int,
        converter=_optional_bounded_int(
            'limit_request_fields', minimum=1, maximum=_USIZE_MAX, unit='fields'
        ),
        cli_type=_parse_optional_int,
    )
    limit_request_field_size: int | None = _option(
        default=32_768,
        doc='Maximum individual HTTP/1.1 header field size in bytes. Use None (or "none") for no limit.',
        env_parse=_parse_optional_int,
        converter=_optional_bounded_int(
            'limit_request_field_size', minimum=1, maximum=_USIZE_MAX, unit='bytes'
        ),
        cli_type=_parse_optional_int,
    )
    h2_max_header_list_size: int | None = _option(
        default=1_048_576,
        doc='Maximum decoded HTTP/2 header list size in bytes. Use None (or "none") for no limit.',
        env_parse=_parse_optional_int,
        converter=_optional_bounded_int(
            'h2_max_header_list_size', minimum=1, maximum=_U32_MAX, unit='bytes'
        ),
        cli_type=_parse_optional_int,
    )
    h2_max_header_block_size: int | None = _option(
        default=1_048_576,
        doc='Maximum compressed HTTP/2 header block size in bytes while collecting HEADERS and CONTINUATION frames. Use None (or "none") for no limit.',
        env_parse=_parse_optional_int,
        converter=_optional_bounded_int(
            'h2_max_header_block_size', minimum=1, maximum=_USIZE_MAX, unit='bytes'
        ),
        cli_type=_parse_optional_int,
    )
    h2_max_inbound_frame_size: int = _option(
        default=65_536,
        doc='Maximum inbound HTTP/2 frame payload size to accept and advertise via SETTINGS_MAX_FRAME_SIZE.',
        env_parse=_parse_integer,
        converter=_bounded_int(
            'h2_max_inbound_frame_size',
            minimum=_H2_MIN_FRAME_SIZE,
            maximum=_H2_MAX_FRAME_SIZE,
            unit='bytes',
        ),
        cli_type=_parse_integer,
    )
    h2_initial_stream_window_size: int = _option(
        default=8_388_608,
        doc='HTTP/2 per-stream receive flow-control window in bytes (SETTINGS_INITIAL_WINDOW_SIZE). Controls inbound upload throughput; response throughput uses the peer-advertised send window. The default is 8 MiB.',
        env_parse=_parse_integer,
        converter=_bounded_int(
            'h2_initial_stream_window_size',
            minimum=_H2_MIN_WINDOW_SIZE,
            maximum=_H2_MAX_WINDOW_SIZE,
            unit='bytes',
        ),
        cli_type=_parse_integer,
    )
    h2_initial_connection_window_size: int = _option(
        default=8_388_608,
        doc='HTTP/2 connection-wide receive flow-control window in bytes. Bounds total charged upload bytes per connection; the default matches the 8 MiB stream window so one upload can use the whole connection budget.',
        env_parse=_parse_integer,
        converter=_bounded_int(
            'h2_initial_connection_window_size',
            minimum=_H2_MIN_WINDOW_SIZE,
            maximum=_H2_MAX_WINDOW_SIZE,
            unit='bytes',
        ),
        cli_type=_parse_integer,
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
            'max_request_body_size', minimum=1, maximum=_U64_MAX, unit='bytes'
        ),
        cli_type=_parse_optional_int,
    )
    request_policies: tuple[RequestPolicy, ...] = _option(
        default_factory=tuple,
        doc=(
            'Ordered path-specific body and HTTP/2 response-stall policies. '
            'The first exact path or terminal `/*` subtree match applies; '
            'omitted (`None`) fields inherit the global `Config` setting. '
            'Use `"none"` (or `0`) to disable a limit or timer for matching paths.\n\n'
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
            '(repeatable; replaces inherited policies). Omit a limit to inherit it; '
            'use "none" (or 0) to disable it.'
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
        converter=_optional_bounded_int(
            'limit_concurrency', minimum=1, maximum=_USIZE_MAX, unit='tasks'
        ),
        cli_type=_parse_optional_int,
    )
    limit_connections: int | None = _option(
        default=None,
        doc='Maximum number of live client connections per worker. Use None (or "none") for no limit.',
        env_parse=_parse_optional_int,
        converter=_optional_bounded_int(
            'limit_connections', minimum=1, maximum=_USIZE_MAX, unit='connections'
        ),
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
        converter=_optional_seconds('timeout_handshake', positive=True),
        cli_type=_parse_optional_float,
    )
    timeout_graceful_shutdown: float = _option(
        default=30.0,
        doc=(
            'Seconds to drain active connections and requests on shutdown. Use 0 to skip the drain. '
            'Allow up to the same time again for cancellation cleanup. Set the service manager stop timeout '
            'to at least 2 * timeout_graceful_shutdown + timeout_lifespan_shutdown, plus time to deliver '
            'signals and reap workers. With timeout_lifespan_shutdown set to "none", there is no finite '
            'lifespan deadline.'
        ),
        env_parse=_parse_seconds,
        converter=_seconds('timeout_graceful_shutdown', positive=False),
        cli_type=_parse_seconds,
    )
    timeout_keep_alive: float | None = _option(
        default=120.0,
        doc='Idle keep-alive timeout in seconds. Use None (or "none") to disable.',
        env_parse=_parse_optional_float,
        converter=_optional_seconds('timeout_keep_alive', positive=True),
        cli_type=_parse_optional_float,
    )
    timeout_request_header: float | None = _option(
        default=10.0,
        doc='Idle timeout in seconds while reading an HTTP request head or an HTTP/2 header block. Use None (or "none") to disable.',
        env_parse=_parse_optional_float,
        converter=_optional_seconds('timeout_request_header', positive=True),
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
        converter=_optional_seconds('timeout_request_body_idle', positive=True),
        cli_type=_parse_optional_float,
    )
    timeout_h2_response_stall: float | None = _option(
        default=60.0,
        doc='Timeout in seconds for HTTP/2 response body bytes pinned behind peer flow control. Use None (or "none") to disable.',
        env_parse=_parse_optional_float,
        converter=_optional_seconds('timeout_h2_response_stall', positive=True),
        cli_type=_parse_optional_float,
    )
    timeout_h2_write: float | None = _option(
        default=60.0,
        doc='Maximum time in seconds to finish pending HTTP/2 frame output and transport flushing. Progress does not renew the deadline; expiry closes the connection and every stream. Use None (or "none") to disable.',
        env_parse=_parse_optional_float,
        converter=_optional_seconds('timeout_h2_write', positive=True),
        cli_type=_parse_optional_float,
    )
    websocket_max_message_size: int | None = _option(
        default=16_777_216,
        doc='Maximum WebSocket message size in bytes. Defaults to 16 MiB; use None (or "none") for no limit.',
        env_parse=_parse_optional_int,
        converter=_optional_bounded_int(
            'websocket_max_message_size', minimum=1, maximum=_USIZE_MAX, unit='bytes'
        ),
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
        converter=_optional_seconds('websocket_ping_interval', positive=True),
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
        converter=_optional_seconds('timeout_websocket_ping', positive=True),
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
        env_parse=str,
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
        env_parse=str,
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
            '(repeatable; appends to inherited headers, skipped if the app sets that name).'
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
                raise ValueError(
                    f'{option_name("bind")} cannot be combined with {option_name("host")} or {option_name("port")}'
                )
            object.__setattr__(self, 'bind', convenience_bind)
        # Port 0 is no exception: listeners that ask for it share the one port
        # the kernel assigns, so a repeated `host:0` is the same listener twice
        # and the second bind fails with EADDRINUSE.
        seen: set[BindSpec] = set()
        for bind in self.bind:
            spec = parse_bind_spec(bind)
            if spec in seen:
                raise ValueError(
                    f'duplicate {option_name("bind")} entry: {bind!r}; each listener must be unique'
                )
            seen.add(spec)
        if self.reuse_port:
            if not hasattr(socket, 'SO_REUSEPORT'):
                raise NotImplementedError(
                    f'{option_name("reuse_port")} is not supported on this platform'
                )
            for bind in self.bind:
                if bind.startswith(('unix:', 'fd://')):
                    raise ValueError(
                        f'{option_name("reuse_port")} supports TCP listeners only; check {option_name("bind")}'
                    )
        if self.loop == 'uvloop':
            if sys.platform == 'win32':
                raise NotImplementedError(
                    f"{option_name('loop')}='uvloop' is not supported on Windows; use 'asyncio' or 'auto'"
                )
            if importlib.util.find_spec('uvloop') is None:
                raise ModuleNotFoundError(
                    f"{option_name('loop')}='uvloop' requires the uvloop package — install it with "
                    "the 'h2corn[uvloop]' extra",
                    name='uvloop',
                )
        tls_enabled = self.certfile is not None or self.keyfile is not None
        if tls_enabled and (self.certfile is None or self.keyfile is None):
            raise ValueError(
                f'{option_name("certfile")} and {option_name("keyfile")} must be configured together'
            )
        if self.ca_certs is not None and self.client_cert_mode == 'none':
            raise ValueError(
                f'{option_name("ca_certs")} requires {option_name("client_cert_mode")} to be optional or required'
            )
        if self.client_cert_mode != 'none' and self.ca_certs is None:
            raise ValueError(
                f'{option_name("client_cert_mode")} optional/required requires {option_name("ca_certs")}'
            )
        if (
            self.ca_certs is not None or self.client_cert_mode != 'none'
        ) and not tls_enabled:
            raise ValueError(
                f'client certificate verification requires {option_name("certfile")} and {option_name("keyfile")} (check {option_name("client_cert_mode")} and {option_name("ca_certs")})'
            )
        if tls_enabled:
            for bind in self.bind:
                match parse_bind_spec(bind):
                    case UnixBindSpec():
                        raise ValueError(
                            f'TLS is supported only on TCP listeners: change {option_name("bind")} or unset {option_name("certfile")} and {option_name("keyfile")}'
                        )
                    case TcpBindSpec() | FdBindSpec():
                        pass
        if self.max_requests_jitter > 0 and self.max_requests is None:
            raise ValueError(
                f'{option_name("max_requests_jitter")} requires {option_name("max_requests")}; use 0 for no jitter'
            )
        # `proxy_headers` is the only spelling of "believe this peer's
        # forwarding headers". Turning it on while nothing can be believed, or
        # while no peer can ever be trusted, is the same state as leaving it
        # off, described by a configuration that claims the opposite.
        if self.proxy_headers:
            if not self.forwarded_fields:
                raise ValueError(
                    f'{option_name("proxy_headers")} requires at least one {option_name("forwarded_fields")} entry '
                    f'— turn off {option_name("proxy_headers")} to process no forwarding headers'
                )
            if not self.trusted_peers:
                raise ValueError(
                    f'{option_name("proxy_headers")} requires at least one {option_name("trusted_peers")} entry '
                    f'— turn off {option_name("proxy_headers")} to trust no peer'
                )
        if self.h2_initial_stream_window_size > self.h2_initial_connection_window_size:
            raise ValueError(
                f'{option_name("h2_initial_stream_window_size")} '
                f"'{self.h2_initial_stream_window_size}' exceeds "
                f'{option_name("h2_initial_connection_window_size")} '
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
        When shadowed, they are ignored without parsing and a warning is sent
        to stderr in the resulting Config's log format. Environment variables
        for CLI application loading and TOML selection are not applied here.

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
        values, names, ignored_bind_env = env_values(os.environ if env is None else env)
        with config_source_names(names):
            config = cls(**values)
        warn_ignored_bind_env(ignored_bind_env, config.log_format)
        return config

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
                values[option.name] = option.parse(value, key)
            elif option.name == 'request_policies':
                values[option.name] = _request_policies_from_mapping(value)
            else:
                values[option.name] = value
        values |= {
            key: parse_option_text(CONVENIENCE_PARSERS[key], raw, key)
            if isinstance(raw, str)
            else raw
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
            max_request_body_size = "none"
            timeout_request_body_idle = "none"
            ```

            ```python
            from h2corn import Config

            config = Config.from_toml('h2corn.toml')
            ```
        """
        try:
            path = parse_path(path)
        except ValueError as exc:
            raise ValueError(f'path: {exc}') from exc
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
