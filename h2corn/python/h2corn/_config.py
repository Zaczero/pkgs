"""Server options, validation and precedence across Python, TOML, environment and CLI."""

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
from collections.abc import Callable, Generator, Iterable, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, fields, replace
from functools import cache
from pathlib import Path
from typing import (
    Any,
    Literal,
    Self,
    TypeVar,
    cast,
    dataclass_transform,
    get_args,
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

_CliAction = Literal['bool', 'append']
_StringTupleValue = str | Iterable[str] | None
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
_Normalize = Callable[[Any], Any]
_Parse = Callable[[str], Any]
_T = TypeVar('_T')


def _identity(value: Any) -> Any:
    return value


# Source labels belong to one parse/validation call, never to the immutable
# effective configuration (which can be replaced, serialized, or reused).
_SOURCE_NAMES: ContextVar[Mapping[str, str] | None] = ContextVar(
    'h2corn_config_source_names', default=None
)


@contextmanager
def config_source_names(names: Mapping[str, str]) -> Generator[None, None, None]:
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


# External sources can override individual components of one TCP listener.
# Only `bind` survives into the resolved configuration.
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


def _parse_stream_window(value: str) -> int | None:
    return None if _is_none(value) else _parse_integer(value)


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
        # A scoped IPv6 address cannot be matched against the native IP-only
        # peer. Never discard a scope identifier during network normalization.
        if '%' in value:
            raise ValueError('scoped addresses are not supported')
        if '/' in value:
            return str(ipaddress.ip_network(value, strict=False))
        ipaddress.ip_address(value)
    except ValueError as exc:
        raise ValueError(
            f'invalid {option_name("trusted_peers")} entry: {value!r}; '
            "expected an IP address, CIDR network, 'unix', or '*' on its own"
        ) from exc
    return value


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
    if 'prefix' in fields and 'stripped-prefix' in fields:
        raise ValueError(
            f"{option_name('forwarded_fields')} cannot combine 'prefix' and "
            "'stripped-prefix': both select X-Forwarded-Prefix"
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


def _parse_tcp_host(host: str) -> str:
    """Remove one optional bracket pair, leaving a stable, bare TCP host."""
    if host.startswith('[') and host.endswith(']'):
        host = host[1:-1]
    if not host.strip():
        raise ValueError('must not be empty; expected a TCP host name or IP address')
    if '[' in host or ']' in host:
        raise ValueError('brackets must form a single pair around the host')
    if any(char.isspace() for char in host):
        raise ValueError('must not contain whitespace')
    return host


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
    host, sep, port = value.rpartition(':')
    if not sep:
        raise _invalid_bind_target('TCP', value, 'expected host:port')
    try:
        host = _parse_tcp_host(host)
    except ValueError as exc:
        raise _invalid_bind_target('TCP', value, f'host {exc}') from exc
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
    """Format a bare host without turning TCP host `unix` into a socket path."""
    if ':' in host or host == 'unix':
        return f'[{host}]:{port}'
    return f'{host}:{port}'


def _normalize_bind_specs(value: object) -> tuple[str, ...]:
    """Normalize bind strings or collections to validated listener strings."""
    if value is None or value is DEFAULT_BIND:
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
    seen: set[BindSpec] = set()
    for item in items:
        spec = parse_bind_spec(item)
        # Port 0 is no exception: these listeners share the assigned port.
        if spec in seen:
            raise ValueError(
                f'duplicate {option_name("bind")} entry: {item!r}; each listener must be unique'
            )
        seen.add(spec)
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


def _override_tcp(
    bind: tuple[str, ...],
    *,
    host: str | None,
    port: int | None,
    source: str,
    bind_label: str,
) -> tuple[str, ...]:
    """Change components of exactly one TCP listener, never replace a listener set."""
    if len(bind) != 1 or not isinstance(
        previous := parse_bind_spec(bind[0]), TcpBindSpec
    ):
        raise ValueError(
            f'{source} requires a single configured TCP listener; check {bind_label}'
        )
    if host is not None:
        if not isinstance(host, str):  # pyright: ignore[reportUnnecessaryIsInstance] - Runtime guard for untyped callers.
            raise TypeError(
                f'{option_name("host")} must be a str or None, got {type(host).__name__}'
            )
        try:
            host = _parse_tcp_host(host)
        except ValueError as exc:
            raise ValueError(f'{option_name("host")} {exc}') from exc
    if port is not None:
        if type(port) is not int:
            raise TypeError(
                f'{option_name("port")} must be an int from 0 to 65535 or None, got {type(port).__name__}'
            )
        if not 0 <= port <= 65_535:
            raise ValueError(f'{option_name("port")} must be between 0 and 65535')
    return (
        format_tcp_bind(
            previous.host if host is None else host,
            previous.port if port is None else port,
        ),
    )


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


def _mount_path(name: str) -> Callable[[str], str]:
    def normalize(value: object) -> str:
        if not isinstance(value, str):
            raise TypeError(
                f'{option_name(name)} must be a str, got {type(value).__name__}'
            )
        if value and not value.startswith('/'):
            raise ValueError(f'{option_name(name)} must start with / or be empty')
        try:
            value.encode('utf-8')
        except UnicodeEncodeError as exc:
            raise ValueError(
                f'{option_name(name)} must contain valid Unicode text'
            ) from exc
        return value.rstrip('/')

    return normalize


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
    'limit_request_body_size',
    minimum=0,
    maximum=_U64_MAX,
    unit='bytes',
    none=' or None to inherit ("none" or 0 disables)',
)
_VALIDATE_POLICY_BODY_IDLE = _optional_seconds(
    'timeout_request_body_idle', positive=False
)
_VALIDATE_POLICY_RESPONSE_STALL = _optional_seconds(
    'timeout_response_stall', positive=False
)


@dataclass(frozen=True, slots=True, kw_only=True)
class RequestPolicy:
    """Path-specific body and response-stall policy overrides.

    A matching rule overrides global [`Config`][h2corn.Config] settings and
    native gRPC streaming defaults. Omitted fields (`None`) inherit the
    global setting. Use `0` or
    `"none"` (stored as `0`) to disable a limit or timer for matching paths.
    Rules cannot enable gRPC: with `Config.grpc=False`, native gRPC requests
    receive HTTP 415 regardless of path.

    Timeout fields accept exact integers or floats and normalize to `float`;
    booleans, non-finite numbers, negative values, and durations outside the
    runtime monotonic-clock range are rejected.

    Attributes:
        path: Exact ASCII request path or slash-delimited subtree ending in
            `/*`. Matched case-sensitively without query strings or
            percent-decoding; `/service/*` matches `/service/` and descendants,
            not `/service`.
        limit_request_body_size: Maximum request body size in bytes (`0` through
            `2**64 - 1`).
        timeout_request_body_idle: Maximum idle seconds while reading a request body.
        timeout_response_stall: Maximum seconds a response may wait for
            HTTP/1 socket progress or HTTP/2 flow-control credit.

    Raises:
        TypeError: A field has the wrong Python type.
        ValueError: The path or a numeric field is outside its accepted range.
    """

    path: str
    limit_request_body_size: int | None = None
    timeout_request_body_idle: float | None = None
    timeout_response_stall: float | None = None

    def __init__(
        self,
        *,
        path: str,
        limit_request_body_size: int | Literal['none'] | None = None,
        timeout_request_body_idle: float | Literal['none'] | None = None,
        timeout_response_stall: float | Literal['none'] | None = None,
    ) -> None:
        object.__setattr__(self, 'path', path)
        object.__setattr__(self, 'limit_request_body_size', limit_request_body_size)
        object.__setattr__(self, 'timeout_request_body_idle', timeout_request_body_idle)
        object.__setattr__(self, 'timeout_response_stall', timeout_response_stall)
        self.__post_init__()

    def __post_init__(self) -> None:
        object.__setattr__(self, 'path', _request_policy_path(self.path))
        object.__setattr__(
            self,
            'limit_request_body_size',
            _VALIDATE_POLICY_BODY_SIZE(
                0
                if _is_none(self.limit_request_body_size)
                else self.limit_request_body_size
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
            'timeout_response_stall',
            _VALIDATE_POLICY_RESPONSE_STALL(
                0
                if _is_none(self.timeout_response_stall)
                else self.timeout_response_stall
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
            'limit_request_body_size, timeout_request_body_idle, and '
            'timeout_response_stall (' + '; '.join(details) + ')'
        )
    return RequestPolicy(
        path=cast('str', mapping['path']),
        limit_request_body_size=cast(
            'int | Literal["none"] | None', mapping.get('limit_request_body_size')
        ),
        timeout_request_body_idle=cast(
            'float | Literal["none"] | None', mapping.get('timeout_request_body_idle')
        ),
        timeout_response_stall=cast(
            'float | Literal["none"] | None', mapping.get('timeout_response_stall')
        ),
    )


def _request_policies_from_mapping(value: object) -> tuple[RequestPolicy, ...]:
    if not isinstance(value, tuple | list):
        raise TypeError(f'{option_name("request_policies")} must be an array of tables')
    items = cast('tuple[object, ...] | list[object]', value)
    return tuple(
        item if isinstance(item, RequestPolicy) else _request_policy_from_mapping(item)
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


def _normalize_request_policies(value: object) -> tuple[RequestPolicy, ...]:
    """Collect an iterable of RequestPolicy records once, preserving order."""
    if not isinstance(value, Iterable) or isinstance(value, str | bytes | Mapping):
        raise TypeError(
            f'{option_name("request_policies")} must be an iterable of RequestPolicy records'
        )
    policies = tuple(cast('Iterable[object]', value))
    if any(not isinstance(policy, RequestPolicy) for policy in policies):
        raise TypeError(
            f'{option_name("request_policies")} must contain RequestPolicy records'
        )
    return cast('tuple[RequestPolicy, ...]', policies)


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


def _option(
    *,
    default: _T,
    doc: str,
    env_parse: _Parse,
    normalize: _Normalize = _identity,
    cli_help: str | None = None,
    cli_flags: tuple[str, ...] = (),
    cli_type: _Parse | None = None,
    cli_action: _CliAction | None = None,
    cli_choices: tuple[str, ...] | None = None,
    cli_metavar: str | None = None,
    can_unset: bool = False,
) -> _T:
    metadata = {
        _OPTION_METADATA_KEY: OptionMetadata(
            doc=doc,
            env_parse=env_parse,
            normalize=normalize,
            cli_help=cli_help,
            cli_flags=cli_flags,
            cli_type=cli_type,
            cli_action=cli_action,
            cli_choices=cli_choices,
            cli_metavar=cli_metavar,
            can_unset=can_unset,
        )
    }
    return field(default=default, metadata=metadata)


@dataclass_transform(
    frozen_default=True, kw_only_default=True, field_specifiers=(_option,)
)
def _config_dataclass(cls: type[_T]) -> type[_T]:
    return dataclass(frozen=True, slots=True, kw_only=True)(cls)


@cache
def _declared_options(
    owner: 'type[Config | ImportSettings]',
) -> tuple[ConfigOption, ...]:
    options: list[ConfigOption] = []
    for config_field in fields(owner):
        if _OPTION_METADATA_KEY not in config_field.metadata:
            continue
        metadata = config_field.metadata[_OPTION_METADATA_KEY]
        options.append(
            ConfigOption(
                name=config_field.name,
                metadata=metadata,
                default=config_field.default,
            )
        )
    return tuple(options)


@_config_dataclass
class ImportSettings:
    """Worker import settings, separate from the server Config."""

    target: str | None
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

    def __post_init__(self) -> None:
        # Validate before binding or starting a reloader. Only a worker may
        # import the module. Config-only CLI actions can omit the target.
        if self.target is None:
            return
        module, _, attr = self.target.partition(':')
        if (
            not all(module.split('.'))
            or any(c.isspace() or c in '/\\()' for c in module)
            or not all(part.isidentifier() for part in attr.split('.'))
        ):
            raise ValueError(f'target must be in module:app form, got {self.target!r}')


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
            'stripped_prefix',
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
        ('certfile', 'keyfile', 'cafile', 'client_cert_mode'),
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
            'h2_extended_connect',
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
            'timeout_response_stall',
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


@dataclass(slots=True)
class ConfigLayer:
    """Only explicitly supplied server options and their diagnostic labels."""

    values: dict[str, Any] = field(default_factory=dict[str, Any])
    names: dict[str, str] = field(default_factory=dict[str, str])

    def unset(self, keys: Iterable[str], source: str) -> None:
        # A separate control avoids reserving a filename or account name.
        allowed = unsettable_options()
        for key in dict.fromkeys(keys):
            if key not in allowed:
                raise ValueError(
                    f'{source}: cannot unset {key!r}; '
                    f'accepted options: {", ".join(allowed)}'
                )
            if key in self.values:
                raise ValueError(
                    f'{source}: cannot unset {key!r} and set {self.names[key]} in the same source'
                )
            self.values[key] = None
            self.names[key] = f'{source} ({key})'

    def overlay(self, layer: 'ConfigLayer') -> None:
        """Apply one source. Only shadowed values miss final Config validation."""
        if not layer.values:
            return
        with config_source_names(self.names):
            for option in config_options():
                if option.name in self.values and option.name in layer.values:
                    option.metadata.normalize(self.values[option.name])
            shortcuts = [
                layer.names[key] for key in CONVENIENCE_PARSERS if key in layer.values
            ]
            if shortcuts:
                label = ', '.join(shortcuts)
                if 'bind' in layer.values:
                    raise ValueError(
                        f'{layer.names["bind"]} cannot be combined with {label}'
                    )
                bind = _normalize_bind_specs(self.values.get('bind'))
                with config_source_names(layer.names):
                    self.values['bind'] = _override_tcp(
                        bind,
                        host=layer.values.get('host'),
                        port=layer.values.get('port'),
                        source=label,
                        bind_label=self.names.get('bind', 'bind'),
                    )
                self.names['bind'] = label
        for key, value in layer.values.items():
            if key not in CONVENIENCE_KEYS:
                self.values[key] = value
                self.names[key] = layer.names[key]


def _read_toml(path: str | os.PathLike[str]) -> dict[str, Any]:
    try:
        path = parse_path(path)
    except ValueError as exc:
        raise ValueError(f'path: {exc}') from exc
    with path.open('rb') as handle:
        return tomllib.load(handle)


def _mapping_values(data: Mapping[str, object]) -> dict[str, Any]:
    option_map = {option.name: option for option in config_options()}
    if unknown := sorted(data.keys() - option_map.keys() - CONVENIENCE_KEYS):
        raise ValueError(f'unknown config keys: {", ".join(unknown)}')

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
    return values


def _env_values(env: Mapping[str, str]) -> ConfigLayer:
    """Parse server values and record the variables that set them."""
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
        raise ValueError(f'unknown environment variables: {", ".join(unknown)}')
    if 'H2CORN_BIND' in env:
        conflicts = [variable for variable in convenience.values() if variable in env]
        if conflicts:
            raise ValueError(
                f'H2CORN_BIND cannot be combined with {", ".join(conflicts)}'
            )
    values = {
        option.name: option.parse(raw, option.env_var)
        for option in config_options()
        if (raw := env.get(option.env_var)) is not None
    }
    values |= {
        key: parse_option_text(parse, raw, convenience[key])
        for key, parse in CONVENIENCE_PARSERS.items()
        if (raw := env.get(convenience[key])) is not None
    }
    layer = ConfigLayer(values, env_option_names(values))
    if (raw := env.get(UNSET_ENV_VAR)) is not None:
        layer.unset((key.strip() for key in raw.split(',')), UNSET_ENV_VAR)
    return layer


@_config_dataclass
class Config:
    """Immutable server configuration.

    All arguments are keyword-only. `Config()` validates and normalizes them
    without reading CLI flags, environment variables, or TOML files.
    For CLI-style TOML and environment precedence, use
    [`Config.load`][h2corn.Config.load]. To read
    a single source, use [`Config.from_env`][h2corn.Config.from_env],
    [`Config.from_mapping`][h2corn.Config.from_mapping], or
    [`Config.from_toml`][h2corn.Config.from_toml]. See the
    [Configuration reference](../configuration.md) for fields, defaults,
    and precedence.

    Unix listeners (`unix:PATH`) and `user`/`group`/`umask` are POSIX-only.

    Raises:
        TypeError: An option has the wrong Python type.
        ValueError: An option value or combination (for example, `certfile`
            without `keyfile` or TLS on a Unix listener) is invalid.
        NotImplementedError: An option is unsupported on this platform (for
            example, `reuse_port=True` without `SO_REUSEPORT` or
            `loop='uvloop'` on Windows).
        ModuleNotFoundError: `loop='uvloop'` is requested without `uvloop`
            installed.

    Examples:
        >>> config = Config(bind='127.0.0.1:0', access_log=False)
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
        doc=(
            'Mount path still present in the request, such as `/api`. For a mount removed '
            'by the proxy use `stripped_prefix` instead. Use decoded paths starting with `/`; '
            'trailing slashes are removed and `/` means no mount.'
        ),
        env_parse=str,
        normalize=_mount_path('root_path'),
        cli_flags=('-r', '--root-path'),
    )
    stripped_prefix: str = _option(
        default='',
        doc=(
            'Decoded mount prefix removed by the proxy, such as `/edge`. Prepended to '
            'both `path` and `root_path` for HTTP and WebSocket scopes. `raw_path` and '
            'the query are unchanged. The same path rules apply as for `root_path`.'
        ),
        env_parse=str,
        normalize=_mount_path('stripped_prefix'),
    )
    lifespan: LifespanMode = _option(
        default='auto',
        doc=(
            'Use `on` if ASGI lifespan startup must succeed. In `auto` mode, '
            'an exception before the first lifespan response can leave the '
            'worker serving without lifespan. An explicit `lifespan.startup.failed` '
            'stops startup in both modes. Use `off` to skip lifespan.'
        ),
        env_parse=str,
        normalize=_normalize_lifespan,
        cli_choices=_LIFESPAN_MODES,
    )
    timeout_lifespan_startup: float | None = _option(
        default=60.0,
        doc='ASGI lifespan startup timeout in seconds. Use None (or "none") to disable.',
        env_parse=_parse_optional_float,
        normalize=_optional_seconds(
            'timeout_lifespan_startup', positive=True, native=False
        ),
        cli_type=_parse_optional_float,
    )
    timeout_lifespan_shutdown: float | None = _option(
        default=30.0,
        doc='ASGI lifespan shutdown timeout in seconds. Use None (or "none") to disable.',
        env_parse=_parse_optional_float,
        normalize=_optional_seconds(
            'timeout_lifespan_shutdown', positive=True, native=False
        ),
        cli_type=_parse_optional_float,
    )
    bind: tuple[str, ...] = _option(
        default=DEFAULT_BIND,
        doc='Listener addresses to bind. Repeat the flag to add more listeners. Supports HOST:PORT, [IPv6]:PORT, unix:PATH, and fd://N.',
        env_parse=_parse_bind_env,
        normalize=_normalize_bind_specs,
        cli_flags=('-b', '--bind'),
        cli_action='append',
        cli_type=str,
        cli_metavar='ADDRESS',
    )
    unix_permissions: int | None = _option(
        default=None,
        doc='Octal mode from `0o000` to `0o777` for created Unix domain sockets; has no effect on TCP or inherited listeners. Use None (or "none") to use the mode assigned by the operating system.',
        env_parse=_parse_optional_octal,
        normalize=_optional_bounded_int(
            'unix_permissions', minimum=0, maximum=0o777, octal=True
        ),
        cli_type=_parse_optional_octal,
    )
    backlog: int = _option(
        default=1024,
        doc='Maximum number of queued connections on the listening socket.',
        env_parse=_parse_integer,
        normalize=_bounded_int(
            'backlog', minimum=1, maximum=_C_INT_MAX, unit='connections'
        ),
        cli_type=_parse_integer,
    )
    reuse_port: bool = _option(
        default=False,
        doc='Set SO_REUSEPORT on TCP listeners so independent processes can bind the same port during deployments or share traffic. Workers of one server already share the inherited listener.',
        env_parse=_parse_bool,
        normalize=_exact_bool('reuse_port'),
        cli_action='bool',
    )
    certfile: Path | None = _option(
        default=None,
        doc='PEM certificate chain file for direct TLS.',
        env_parse=parse_path,
        normalize=_optional_path('certfile'),
        cli_type=parse_path,
        can_unset=True,
    )
    keyfile: Path | None = _option(
        default=None,
        doc='PEM private key file for direct TLS. Encrypted keys are not supported.',
        env_parse=parse_path,
        normalize=_optional_path('keyfile'),
        cli_type=parse_path,
        can_unset=True,
    )
    cafile: Path | None = _option(
        default=None,
        doc='PEM CA bundle used to verify client certificates for direct TLS.',
        env_parse=parse_path,
        normalize=_optional_path('cafile'),
        cli_type=parse_path,
        can_unset=True,
    )
    client_cert_mode: ClientCertMode = _option(
        default='none',
        doc='Client certificate verification mode for direct TLS.',
        env_parse=str,
        normalize=_normalize_client_cert_mode,
        cli_choices=_CLIENT_CERT_MODES,
    )
    pidfile: Path | None = _option(
        default=None,
        doc='Write the server process PID to this file. On POSIX, only its owner may write it; the process umask may further restrict access.',
        env_parse=parse_path,
        normalize=_optional_path('pidfile'),
        cli_type=parse_path,
        can_unset=True,
    )
    user: str | int | None = _option(
        default=None,
        doc='User name or numeric UID for worker processes and created Unix sockets.',
        env_parse=str,
        normalize=_optional_principal('user'),
        cli_flags=('-u', '--user'),
        cli_type=str,
        can_unset=True,
    )
    group: str | int | None = _option(
        default=None,
        doc='Group name or numeric GID for worker processes and created Unix sockets.',
        env_parse=str,
        normalize=_optional_principal('group'),
        cli_flags=('-g', '--group'),
        cli_type=str,
        can_unset=True,
    )
    umask: int | None = _option(
        default=None,
        doc='Octal process umask to apply before creating files and sockets. Use None (or "none") to preserve the inherited umask.',
        env_parse=_parse_optional_octal,
        normalize=_optional_bounded_int('umask', minimum=0, maximum=0o777, octal=True),
        cli_flags=('-m', '--umask'),
        cli_type=_parse_optional_octal,
    )
    workers: int = _option(
        default=1,
        doc='Number of worker processes to spawn.',
        env_parse=_parse_integer,
        normalize=_bounded_int('workers', minimum=1, unit='processes'),
        cli_flags=('-w', '--workers'),
        cli_type=_parse_integer,
    )
    runtime_threads: int = _option(
        default=2,
        doc='Number of Tokio runtime worker threads per worker process.',
        env_parse=_parse_integer,
        normalize=_bounded_int(
            'runtime_threads', minimum=1, maximum=_USIZE_MAX, unit='threads'
        ),
        cli_type=_parse_integer,
    )
    loop: LoopImpl = _option(
        default='auto',
        doc="Python event-loop implementation: 'auto' uses uvloop when installed (the 'h2corn[uvloop]' extra), otherwise the stdlib asyncio loop. h2corn runs its I/O in Rust, so this only affects how application callbacks are scheduled.",
        env_parse=str,
        normalize=_normalize_loop,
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
            'Each loop runs its own ASGI lifespan and keeps separate state.'
        ),
        cli_help=(
            'Python event-loop threads per worker on free-threaded builds '
            '(ignored on GIL builds; each loop runs its own lifespan).'
        ),
        env_parse=_parse_integer,
        normalize=_bounded_int(
            'loop_threads', minimum=1, maximum=_USIZE_MAX, unit='threads'
        ),
        cli_type=_parse_integer,
    )
    max_requests: int | None = _option(
        default=None,
        doc='Maximum number of requests or WebSocket sessions a worker should complete before retiring. Use None (or "none") to disable.',
        env_parse=_parse_optional_int,
        normalize=_optional_bounded_int(
            'max_requests', minimum=1, maximum=_U64_MAX, unit='requests'
        ),
        cli_type=_parse_optional_int,
    )
    max_requests_jitter: int = _option(
        default=0,
        doc='Maximum jitter added to max_requests to stagger worker retirements. Use 0 to add no jitter.',
        env_parse=_parse_integer,
        normalize=_bounded_int('max_requests_jitter', minimum=0, unit='requests'),
        cli_type=_parse_integer,
    )
    timeout_worker_healthcheck: float | None = _option(
        default=30.0,
        doc='Maximum time in seconds between worker healthcheck heartbeats before the supervisor replaces the worker. Use None (or "none") to disable.',
        env_parse=_parse_optional_float,
        normalize=_optional_seconds(
            'timeout_worker_healthcheck', positive=True, native=False
        ),
        cli_type=_parse_optional_float,
    )
    http1: bool = _option(
        default=True,
        doc=(
            'Accept HTTP/1.1 connections, including WebSocket upgrades. '
            'Disable only when every route uses HTTP/2; WebSocket routes then '
            'require an RFC 8441 extended CONNECT path supported by the client '
            'and proxy.'
        ),
        env_parse=_parse_bool,
        normalize=_exact_bool('http1'),
        cli_action='bool',
    )
    grpc: bool = _option(
        default=False,
        doc=(
            'Admit native gRPC requests identified by the '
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
        normalize=_exact_bool('grpc'),
        cli_action='bool',
    )
    access_log: bool = _option(
        default=True,
        doc='Log requests to stderr.',
        env_parse=_parse_bool,
        normalize=_exact_bool('access_log'),
        cli_action='bool',
    )
    log_format: LogFormat = _option(
        default='text',
        doc=(
            'Encoding for h2corn logs on stderr: the startup '
            "banner, worker lifecycle, errors and access records. 'json' "
            'emits one object per line. Application logging and Python runtime '
            'exception hooks keep their own configuration.'
        ),
        env_parse=str,
        normalize=_normalize_log_format,
        cli_choices=_LOG_FORMATS,
    )
    h2_extended_connect: bool = _option(
        default=True,
        doc=(
            'Advertise `SETTINGS_ENABLE_CONNECT_PROTOCOL` and accept '
            'HTTP/2 extended `CONNECT` (RFC 8441). Disable to keep WebSockets '
            'on HTTP/1.1 Upgrade while serving ordinary HTTP/2 requests. '
            'This applies to every route on the connection. Disabling both '
            '`http1` and `h2_extended_connect` leaves no WebSocket transport.'
        ),
        env_parse=_parse_bool,
        normalize=_exact_bool('h2_extended_connect'),
        cli_action='bool',
    )
    h2_max_concurrent_streams: int = _option(
        default=256,
        doc='Maximum active HTTP/2 streams per connection. At least 1.',
        env_parse=_parse_integer,
        normalize=_bounded_int(
            'h2_max_concurrent_streams', minimum=1, maximum=_U32_MAX
        ),
        cli_type=_parse_integer,
    )
    limit_request_head_size: int | None = _option(
        default=1_048_576,
        doc='Maximum total HTTP/1.1 request head size in bytes. Use None (or "none") for no limit.',
        env_parse=_parse_optional_int,
        normalize=_optional_bounded_int(
            'limit_request_head_size', minimum=1, maximum=_USIZE_MAX, unit='bytes'
        ),
        cli_type=_parse_optional_int,
    )
    limit_request_line_size: int | None = _option(
        default=16_384,
        doc='Maximum HTTP/1.1 request line size in bytes. Use None (or "none") for no limit.',
        env_parse=_parse_optional_int,
        normalize=_optional_bounded_int(
            'limit_request_line_size', minimum=1, maximum=_USIZE_MAX, unit='bytes'
        ),
        cli_type=_parse_optional_int,
    )
    limit_request_fields: int | None = _option(
        default=100,
        doc='Maximum number of request header fields; HTTP/2 counts every decoded field, including duplicates. Use None (or "none") for no limit.',
        env_parse=_parse_optional_int,
        normalize=_optional_bounded_int(
            'limit_request_fields', minimum=1, maximum=_USIZE_MAX, unit='fields'
        ),
        cli_type=_parse_optional_int,
    )
    limit_request_field_size: int | None = _option(
        default=32_768,
        doc='Maximum individual HTTP/1.1 header field size in bytes. Use None (or "none") for no limit.',
        env_parse=_parse_optional_int,
        normalize=_optional_bounded_int(
            'limit_request_field_size', minimum=1, maximum=_USIZE_MAX, unit='bytes'
        ),
        cli_type=_parse_optional_int,
    )
    h2_max_header_list_size: int | None = _option(
        default=1_048_576,
        doc='Maximum decoded HTTP/2 header list size in bytes. Use None (or "none") for no limit.',
        env_parse=_parse_optional_int,
        normalize=_optional_bounded_int(
            'h2_max_header_list_size', minimum=1, maximum=_U32_MAX, unit='bytes'
        ),
        cli_type=_parse_optional_int,
    )
    h2_max_header_block_size: int | None = _option(
        default=1_048_576,
        doc='Maximum compressed HTTP/2 header block size in bytes while collecting HEADERS and CONTINUATION frames. Use None (or "none") for no limit.',
        env_parse=_parse_optional_int,
        normalize=_optional_bounded_int(
            'h2_max_header_block_size', minimum=1, maximum=_USIZE_MAX, unit='bytes'
        ),
        cli_type=_parse_optional_int,
    )
    h2_max_inbound_frame_size: int = _option(
        default=65_536,
        doc='Maximum inbound HTTP/2 frame payload size to accept and advertise via SETTINGS_MAX_FRAME_SIZE.',
        env_parse=_parse_integer,
        normalize=_bounded_int(
            'h2_max_inbound_frame_size',
            minimum=_H2_MIN_FRAME_SIZE,
            maximum=_H2_MAX_FRAME_SIZE,
            unit='bytes',
        ),
        cli_type=_parse_integer,
    )
    h2_initial_stream_window_size: int | None = _option(
        default=None,
        doc=(
            'HTTP/2 per-stream upload window in bytes (`SETTINGS_INITIAL_WINDOW_SIZE`). '
            'An integer keeps the window fixed. With `None` (or `"none"`), streams start at '
            '256 KiB and can grow to 8 MiB on the first body read or WebSocket acceptance. '
            'Both sizes are capped by the connection window. Larger uploads can take an '
            'extra round trip. Set `8388608` for the previous fixed 8 MiB window.'
        ),
        env_parse=_parse_stream_window,
        normalize=_optional_bounded_int(
            'h2_initial_stream_window_size',
            none=' or None ("none" in CLI, env or TOML) for automatic growth',
            minimum=_H2_MIN_WINDOW_SIZE,
            maximum=_H2_MAX_WINDOW_SIZE,
            unit='bytes',
        ),
        cli_type=_parse_stream_window,
    )
    h2_initial_connection_window_size: int = _option(
        default=8_388_608,
        doc='HTTP/2 connection-wide receive flow-control window in bytes. Bounds total charged upload bytes per connection; the default is 8 MiB.',
        env_parse=_parse_integer,
        normalize=_bounded_int(
            'h2_initial_connection_window_size',
            minimum=_H2_MIN_WINDOW_SIZE,
            maximum=_H2_MAX_WINDOW_SIZE,
            unit='bytes',
        ),
        cli_type=_parse_integer,
    )
    limit_request_body_size: int | None = _option(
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
        normalize=_optional_bounded_int(
            'limit_request_body_size', minimum=1, maximum=_U64_MAX, unit='bytes'
        ),
        cli_type=_parse_optional_int,
    )
    request_policies: tuple[RequestPolicy, ...] = _option(
        default=(),
        doc=(
            'Ordered path-specific body and response-stall policies. '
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
            'URI paths without query or fragment. Matching is case-sensitive, '
            'without percent-decoding or `root_path` changes. '
            '`/*` matches every normal HTTP path. Rules apply to HTTP/1 and '
            'HTTP/2; WebSockets keep their dedicated policy.\n\n'
            '**Input forms:**\n\n'
            '- Environment: `H2CORN_REQUEST_POLICIES` accepts a TOML array of inline tables.\n'
            '- CLI: repeat `--request-policy` with one TOML inline table per rule.\n'
            '- Python: pass an iterable of [`RequestPolicy`][h2corn.RequestPolicy] records.\n\n'
            'Config validation rejects timeout values outside the runtime '
            'monotonic-clock range.'
        ),
        cli_help=(
            'Path-specific body and HTTP/2 stall policy as a TOML inline table '
            '(repeatable). Omit a limit to inherit it; '
            'use "none" (or 0) to disable it.'
        ),
        env_parse=_parse_request_policies_toml,
        normalize=_normalize_request_policies,
        cli_flags=('--request-policy',),
        cli_type=_parse_request_policy_cli,
        cli_action='append',
        cli_metavar='TOML_TABLE',
    )
    limit_concurrency: int | None = _option(
        default=None,
        doc='Maximum number of concurrent ASGI request or session tasks per worker. Use None (or "none") for no limit.',
        env_parse=_parse_optional_int,
        normalize=_optional_bounded_int(
            'limit_concurrency', minimum=1, maximum=_USIZE_MAX, unit='tasks'
        ),
        cli_type=_parse_optional_int,
    )
    limit_connections: int | None = _option(
        default=None,
        doc='Maximum number of live client connections per worker. Use None (or "none") for no limit.',
        env_parse=_parse_optional_int,
        normalize=_optional_bounded_int(
            'limit_connections', minimum=1, maximum=_USIZE_MAX, unit='connections'
        ),
        cli_type=_parse_optional_int,
    )
    timeout_handshake: float | None = _option(
        default=5.0,
        doc=(
            'Maximum time from accepting a connection to a finished PROXY '
            'preamble, TLS handshake and protocol preface, in seconds. A separate '
            'timer of the same duration bounds the first application decision on '
            'each WebSocket handshake, not the subsequent denial body. Use None '
            '(or "none") to disable.'
        ),
        env_parse=_parse_optional_float,
        normalize=_optional_seconds('timeout_handshake', positive=True),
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
        normalize=_seconds('timeout_graceful_shutdown', positive=False),
        cli_type=_parse_seconds,
    )
    timeout_keep_alive: float | None = _option(
        default=120.0,
        doc='Idle keep-alive timeout in seconds. Use None (or "none") to disable.',
        env_parse=_parse_optional_float,
        normalize=_optional_seconds('timeout_keep_alive', positive=True),
        cli_type=_parse_optional_float,
    )
    timeout_request_header: float | None = _option(
        default=10.0,
        doc='Idle timeout in seconds while reading an HTTP request head or an HTTP/2 header block. Use None (or "none") to disable.',
        env_parse=_parse_optional_float,
        normalize=_optional_seconds('timeout_request_header', positive=True),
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
        normalize=_optional_seconds('timeout_request_body_idle', positive=True),
        cli_type=_parse_optional_float,
    )
    timeout_response_stall: float | None = _option(
        default=60.0,
        doc='Maximum seconds without progress on a pending HTTP/1 write or an HTTP/2 response blocked by flow control. Use None (or "none") to disable.',
        env_parse=_parse_optional_float,
        normalize=_optional_seconds('timeout_response_stall', positive=True),
        cli_type=_parse_optional_float,
    )
    timeout_h2_write: float | None = _option(
        default=60.0,
        doc='Maximum seconds without socket progress during HTTP/2 output or flushing; expiry closes the connection and every stream. Use None (or "none") to disable.',
        env_parse=_parse_optional_float,
        normalize=_optional_seconds('timeout_h2_write', positive=True),
        cli_type=_parse_optional_float,
    )
    websocket_max_message_size: int | None = _option(
        default=16_777_216,
        doc='Maximum WebSocket message size in bytes. Defaults to 16 MiB; use None (or "none") for no limit.',
        env_parse=_parse_optional_int,
        normalize=_optional_bounded_int(
            'websocket_max_message_size', minimum=1, maximum=_USIZE_MAX, unit='bytes'
        ),
        cli_type=_parse_optional_int,
    )
    websocket_per_message_deflate: bool = _option(
        default=True,
        doc='Negotiate permessage-deflate when the WebSocket client offers it.',
        env_parse=_parse_bool,
        normalize=_exact_bool('websocket_per_message_deflate'),
        cli_action='bool',
    )
    websocket_ping_interval: float | None = _option(
        default=60.0,
        doc='Interval in seconds between server WebSocket ping frames. Use None (or "none") to disable.',
        env_parse=_parse_optional_float,
        normalize=_optional_seconds('websocket_ping_interval', positive=True),
        cli_type=_parse_optional_float,
    )
    timeout_websocket_ping: float | None = _option(
        default=30.0,
        doc=(
            'Seconds to wait for a pong after a server WebSocket ping. '
            'On accepted HTTP/1.1 WebSockets, a blocked write or flush also times out '
            'after the ping interval plus this timeout without progress. '
            'Use None (or "none") to disable both limits. No effect while '
            '`websocket_ping_interval` is None.'
        ),
        cli_help=(
            'Seconds to wait for a WebSocket pong; added to the ping interval '
            'for the HTTP/1.1 WebSocket write idle limit '
            '(use "none" to disable; inactive when ping interval is none).'
        ),
        env_parse=_parse_optional_float,
        normalize=_optional_seconds('timeout_websocket_ping', positive=True),
        cli_type=_parse_optional_float,
    )
    proxy_headers: bool = _option(
        default=False,
        doc='Process forwarding headers from `trusted_peers`. `forwarded_fields` selects the fields and header format.',
        cli_help='Process forwarding headers from peers in trusted_peers.',
        env_parse=_parse_bool,
        normalize=_exact_bool('proxy_headers'),
        cli_action='bool',
    )
    trusted_peers: tuple[str, ...] = _option(
        default=('127.0.0.1', '::1', 'unix'),
        doc=(
            "Allowed IPs, CIDR networks, or 'unix' for proxy headers and the PROXY protocol. Use '*' to trust all. "
            'Pass a comma-separated list on the CLI or in the environment.'
        ),
        env_parse=_parse_csv_tuple,
        normalize=_normalize_trusted_peers,
        cli_type=_parse_csv_tuple,
        cli_action='append',
    )
    forwarded_fields: tuple[ForwardedField, ...] = _option(
        default=('for', 'proto'),
        doc=(
            'Requires `proxy_headers`. Replaces the default `for,proto`. '
            '`for`, `proto`, `host` and `port` select X-Forwarded-* fields. '
            'For X-Forwarded-Prefix, select `prefix` for a retained mount or '
            '`stripped-prefix` for one removed by the proxy. For RFC 7239 Forwarded, '
            'select `forwarded` alone. '
            'Pass a comma-separated list on the CLI or in the environment.'
        ),
        cli_help=(
            'Requires --proxy-headers. Replace for,proto with a comma-separated list: '
            'for, proto, host, port, prefix (retained) or stripped-prefix (removed) '
            'for X-Forwarded-*, or forwarded alone for RFC 7239.'
        ),
        env_parse=_parse_csv_tuple,
        normalize=_normalize_forwarded_fields,
        cli_type=_parse_csv_tuple,
        cli_action='append',
    )
    proxy_protocol: ProxyProtocolMode = _option(
        default='off',
        doc="Expect HAProxy's PROXY protocol on inbound connections.",
        env_parse=str,
        normalize=_normalize_proxy_protocol,
        cli_choices=_PROXY_PROTOCOL_MODES,
    )
    server_header: ServerHeaderMode = _option(
        default='off',
        doc=(
            'Identify the server in a Server header: `off` sends none, `on` '
            'sends the name, `full` adds the version. Any other value goes '
            'through `--response-header`, which also wins over this.'
        ),
        cli_help=(
            'Server response header mode: off (none), on (name), or full '
            '(name and version).'
        ),
        env_parse=str,
        normalize=_normalize_server_header,
        cli_choices=_SERVER_HEADER_MODES,
    )
    date_header: bool = _option(
        default=True,
        doc='Add a Date header unless the application sets one.',
        env_parse=_parse_bool,
        normalize=_exact_bool('date_header'),
        cli_action='bool',
    )
    response_headers: tuple[str, ...] = _option(
        default=(),
        doc=(
            'Default response headers in lowercase `name: value` form. '
            'Application headers take precedence by name. The first '
            '`--response-header` replaces headers from TOML or the environment; '
            'repeat the flag to add more headers.'
        ),
        cli_help=(
            'Default response header in lowercase "name: value" form '
            '(skipped if the app sets that name). The first flag replaces headers '
            'from TOML or the environment; repeat to add headers.'
        ),
        env_parse=_parse_header_lines,
        normalize=_normalize_header_tuple,
        cli_flags=('--response-header',),
        cli_action='append',
        cli_type=str,
        cli_metavar='HEADER',
    )

    def __init__(
        self,
        *,
        root_path: str = '',
        stripped_prefix: str = '',
        lifespan: LifespanMode = 'auto',
        timeout_lifespan_startup: float | None = 60.0,
        timeout_lifespan_shutdown: float | None = 30.0,
        bind: str | Iterable[str] | None = DEFAULT_BIND,
        unix_permissions: int | None = None,
        backlog: int = 1024,
        reuse_port: bool = False,
        certfile: str | os.PathLike[str] | None = None,
        keyfile: str | os.PathLike[str] | None = None,
        cafile: str | os.PathLike[str] | None = None,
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
        h2_extended_connect: bool = True,
        h2_max_concurrent_streams: int = 256,
        limit_request_head_size: int | None = 1_048_576,
        limit_request_line_size: int | None = 16_384,
        limit_request_fields: int | None = 100,
        limit_request_field_size: int | None = 32_768,
        h2_max_header_list_size: int | None = 1_048_576,
        h2_max_header_block_size: int | None = 1_048_576,
        h2_max_inbound_frame_size: int = 65_536,
        h2_initial_stream_window_size: int | None = None,
        h2_initial_connection_window_size: int = 8_388_608,
        limit_request_body_size: int | None = 1_073_741_824,
        request_policies: Iterable[RequestPolicy] = (),
        limit_concurrency: int | None = None,
        limit_connections: int | None = None,
        timeout_handshake: float | None = 5.0,
        timeout_graceful_shutdown: float = 30.0,
        timeout_keep_alive: float | None = 120.0,
        timeout_request_header: float | None = 10.0,
        timeout_request_body_idle: float | None = 60.0,
        timeout_response_stall: float | None = 60.0,
        timeout_h2_write: float | None = 60.0,
        websocket_max_message_size: int | None = 16_777_216,
        websocket_per_message_deflate: bool = True,
        websocket_ping_interval: float | None = 60.0,
        timeout_websocket_ping: float | None = 30.0,
        proxy_headers: bool = False,
        trusted_peers: str | Iterable[str] | None = ('127.0.0.1', '::1', 'unix'),
        forwarded_fields: str | Iterable[ForwardedField] | None = ('for', 'proto'),
        proxy_protocol: ProxyProtocolMode = 'off',
        server_header: ServerHeaderMode = 'off',
        date_header: bool = True,
        response_headers: str | Iterable[str] | None = (),
    ) -> None:
        # Accepted inputs differ from stored types. Keep an ordinary typed
        # signature for callers and introspection. Dataclass subclasses may
        # generate their own initializer, so normalization belongs in post-init.
        values = locals()
        for option in config_options():
            object.__setattr__(self, option.name, values[option.name])
        self.__post_init__()

    def __post_init__(self) -> None:
        for option in config_options():
            normalized = option.metadata.normalize(getattr(self, option.name))
            object.__setattr__(self, option.name, normalized)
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
        if self.cafile is not None and self.client_cert_mode == 'none':
            raise ValueError(
                f'{option_name("cafile")} requires {option_name("client_cert_mode")} to be optional or required'
            )
        if self.client_cert_mode != 'none' and self.cafile is None:
            raise ValueError(
                f'{option_name("client_cert_mode")} optional/required requires {option_name("cafile")}'
            )
        if (
            self.cafile is not None or self.client_cert_mode != 'none'
        ) and not tls_enabled:
            raise ValueError(
                f'client certificate verification requires {option_name("certfile")} and {option_name("keyfile")} (check {option_name("client_cert_mode")} and {option_name("cafile")})'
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
        if (
            self.max_requests is not None
            and self.max_requests + self.max_requests_jitter > _U64_MAX
        ):
            raise ValueError(
                f'{option_name("max_requests")} + {option_name("max_requests_jitter")} must be at most {_U64_MAX}'
            )
        # `proxy_headers` is the only spelling of "believe this peer's
        # forwarding headers". Turning it on while nothing can be believed, or
        # while no peer can ever be trusted, is the same state as leaving it
        # off, described by a configuration that claims the opposite.
        if self.proxy_headers and not self.forwarded_fields:
            raise ValueError(
                f'{option_name("proxy_headers")} requires at least one {option_name("forwarded_fields")} entry '
                f'— turn off {option_name("proxy_headers")} to process no forwarding headers'
            )
        if not self.trusted_peers and (
            self.proxy_headers or self.proxy_protocol != 'off'
        ):
            enabled = 'proxy_headers' if self.proxy_headers else 'proxy_protocol'
            raise ValueError(
                f'{option_name(enabled)} requires at least one {option_name("trusted_peers")} entry'
            )
        if (
            self.h2_initial_stream_window_size is not None
            and self.h2_initial_stream_window_size
            > self.h2_initial_connection_window_size
        ):
            raise ValueError(
                f'{option_name("h2_initial_stream_window_size")} '
                f"'{self.h2_initial_stream_window_size}' exceeds "
                f'{option_name("h2_initial_connection_window_size")} '
                f"'{self.h2_initial_connection_window_size}': "
                'a stream window cannot exceed its connection window'
            )

    def with_tcp(self, *, host: str | None = None, port: int | None = None) -> Self:
        """Return a copy with the host or port of a single TCP listener changed.

        Omitted or `None` components keep their configured values. A port of
        `0` asks the OS for an available port. Use `dataclasses.replace` with
        `bind` to replace the entire listener set instead.

        Args:
            host: Hostname or IP address. IPv6 brackets are optional.
            port: TCP port from 0 through 65535.

        Raises:
            TypeError: A component has the wrong type.
            ValueError: A component is invalid or `bind` does not specify
                exactly one TCP listener.

        Examples:
            >>> config = Config(bind='[::1]:8000')
            >>> config.with_tcp(port=0).bind
            ('[::1]:0',)
        """
        bind = _override_tcp(
            self.bind, host=host, port=port, source='with_tcp()', bind_label='bind'
        )
        return replace(self, bind=bind)

    @classmethod
    def load(
        cls,
        path: str | os.PathLike[str] | None = None,
        *,
        env: Mapping[str, str] | None = None,
    ) -> Self:
        """Resolve server settings as the CLI would without server flags.

        Start from defaults, apply one optional TOML file, then apply `H2CORN_*`
        overrides, including `H2CORN_UNSET`. Lists replace inherited lists.
        Options that require each other may come from different sources.
        This does not read command-line arguments, apply application-loading
        variables (`H2CORN_FACTORY`, `H2CORN_APP_DIR`, `H2CORN_ENV_FILE`), or
        load an application environment file.

        Args:
            path: TOML file to use instead of `H2CORN_CONFIG`. If neither is
                specified, no file is read.
            env: Environment to use instead of `os.environ`, including for
                file selection. Pass `{}` to ignore the process environment.

        Raises:
            OSError: The selected file cannot be opened or read.
            tomllib.TOMLDecodeError: The file is not valid TOML.
            ValueError: A key is unknown, a value cannot be parsed, or
                the resolved settings are invalid.

        Examples:
            >>> Config.load(env={'H2CORN_WORKERS': '2'}).workers
            2
        """
        config, _ = resolve_config(cls, path, os.environ if env is None else env)
        return config

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Self:
        """Build a [`Config`][h2corn.Config] from `H2CORN_*` environment variables.

        Set `H2CORN_<FIELD_NAME>` to override a default. Combining
        `H2CORN_BIND` with `H2CORN_HOST` or `H2CORN_PORT` raises `ValueError`.
        This method ignores variables outside `H2CORN_*` and those for CLI
        application loading and TOML selection.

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
        return _from_layer(cls, _env_values(os.environ if env is None else env))

    @classmethod
    def from_mapping(cls, data: Mapping[str, object]) -> Self:
        """Build a [`Config`][h2corn.Config] from a plain mapping (e.g. parsed JSON or TOML).

        Strings follow the environment variable parsing rules. Other values
        go directly to [`Config`][h2corn.Config] validation.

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
        values = _mapping_values(data)
        return _from_layer(cls, ConfigLayer(values, {key: key for key in values}))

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
            limit_request_body_size = "none"
            timeout_request_body_idle = "none"
            ```

            ```python
            from h2corn import Config

            config = Config.from_toml('h2corn.toml')
            ```
        """
        return cls.from_mapping(_read_toml(path))


_ConfigT = TypeVar('_ConfigT', bound=Config)


def _from_layer(cls: type[_ConfigT], layer: ConfigLayer) -> _ConfigT:
    effective = ConfigLayer()
    effective.overlay(layer)
    with config_source_names(effective.names):
        return cls(**effective.values)


def resolve_config(
    cls: type[_ConfigT],
    path: str | os.PathLike[str] | None,
    env: Mapping[str, str],
    *,
    flags: ConfigLayer | None = None,
    path_label: str = 'path',
) -> tuple[_ConfigT, dict[str, str]]:
    """Merge only supplied options; keep their labels for later native checks."""
    effective = ConfigLayer()
    if path is None and (raw := env.get(CONFIG_PATH_ENV_VAR)) is not None:
        path_label = CONFIG_PATH_ENV_VAR
        path = parse_option_text(parse_path, raw, path_label)
    if path is not None:
        try:
            values = _mapping_values(_read_toml(path))
        except (OSError, TypeError, ValueError, OverflowError) as exc:
            if flags is None:
                raise
            raise ValueError(
                f'{path_label}: could not load TOML configuration file {path}: {exc}'
            ) from exc
        names = {key: f'{path}: {key}' for key in values}
        effective.overlay(ConfigLayer(values, names))
    effective.overlay(_env_values(env))
    if flags is not None:
        effective.overlay(flags)
    with config_source_names(effective.names):
        return cls(**effective.values), effective.names
