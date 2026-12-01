"""Resolve PostgreSQL connection strings and service sections without logging credentials."""

from __future__ import annotations

import os
import re
import stat
from pathlib import Path
from typing import TypeVar
from urllib.parse import unquote

from gres._client_files import ClientFiles
from gres.errors import ConfigurationError

# A key with no environment equivalent can still appear in an explicit connection string.
_ENV = {
    'application_name': 'PGAPPNAME',
    'channel_binding': 'PGCHANNELBINDING',
    'client_encoding': 'PGCLIENTENCODING',
    'connect_timeout': 'PGCONNECT_TIMEOUT',
    'dbname': 'PGDATABASE',
    'fallback_application_name': None,
    'gsslib': 'PGGSSLIB',
    'gssdelegation': 'PGGSSDELEGATION',
    'gssencmode': 'PGGSSENCMODE',
    'host': 'PGHOST',
    'hostaddr': 'PGHOSTADDR',
    'keepalives': None,
    'keepalives_idle': None,
    'keepalives_interval': None,
    'keepalives_count': None,
    'krbsrvname': 'PGKRBSRVNAME',
    'load_balance_hosts': 'PGLOADBALANCEHOSTS',
    'max_protocol_version': 'PGMAXPROTOCOLVERSION',
    'min_protocol_version': 'PGMINPROTOCOLVERSION',
    'options': 'PGOPTIONS',
    'passfile': 'PGPASSFILE',
    'password': 'PGPASSWORD',
    'port': 'PGPORT',
    'require_auth': 'PGREQUIREAUTH',
    'service': 'PGSERVICE',
    'servicefile': 'PGSERVICEFILE',
    'ssl_min_protocol_version': 'PGSSLMINPROTOCOLVERSION',
    'ssl_max_protocol_version': 'PGSSLMAXPROTOCOLVERSION',
    'sslcert': 'PGSSLCERT',
    'sslcertmode': 'PGSSLCERTMODE',
    'sslcompression': 'PGSSLCOMPRESSION',
    'sslcrl': 'PGSSLCRL',
    'sslkey': 'PGSSLKEY',
    'sslmode': 'PGSSLMODE',
    'sslnegotiation': 'PGSSLNEGOTIATION',
    'sslpassword': None,
    'sslrootcert': 'PGSSLROOTCERT',
    'sslsni': 'PGSSLSNI',
    'target_session_attrs': 'PGTARGETSESSIONATTRS',
    'tcp_user_timeout': None,
    'user': 'PGUSER',
}
# libpq keywords that Gres does not implement. Errors name these fixed keywords; an
# unrecognized key stays unnamed because it can be a pasted secret.
_OAUTH_FLOW = frozenset((
    'oauth_ca_file',
    'oauth_client_id',
    'oauth_client_secret',
    'oauth_issuer',
    'oauth_scope',
))
_UNIMPLEMENTED = _OAUTH_FLOW | {
    'replication',
    'requirepeer',
    'requiressl',
    'scram_client_key',
    'scram_server_key',
    'sslcrldir',
    'sslkeylogfile',
}
# Environment variables of unimplemented security settings. Ignoring one would quietly
# drop a check its user expects, so it fails as the connection-string keyword does.
_UNIMPLEMENTED_ENV = {
    'PGREQUIREPEER': 'requirepeer',
    'PGREQUIRESSL': 'requiressl',
    'PGSSLCRLDIR': 'sslcrldir',
}
_T = TypeVar('_T')


def switch(value: bool | str | None, name: str) -> bool:
    """Read a default-enabled libpq 0/1 switch from typed or string settings."""
    if value is None or value is True or value == '1':
        return True
    if value is False or value == '0':
        return False
    raise ConfigurationError(f'{name} must be 0 or 1')


def protocol_minor(value: str | None, name: str, default: int) -> int:
    """Read a libpq protocol version setting as the minor version of protocol 3."""
    if value is None:
        return default
    try:
        return {'3.0': 0, '3.2': 2, 'latest': 2}[value]
    except (KeyError, TypeError):
        raise ConfigurationError(f'{name} must be 3.0, 3.2 or latest') from None


def nonnegative_int(value: object, name: str) -> int:
    """Normalize a socket integer option; zero leaves timing to the operating system."""
    if value is None:
        return 0
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise ConfigurationError(f'{name} must be a nonnegative integer')
    try:
        number = int(value)
    except ValueError:
        raise ConfigurationError(f'{name} must be a nonnegative integer') from None
    if not 0 <= number <= 2**31 - 1:
        raise ConfigurationError(f'{name} must fit a nonnegative signed 32-bit integer')
    return number


def _put(fields: dict[str, str], key: str, value: str) -> None:
    if key not in _ENV:
        if key in _OAUTH_FLOW:
            raise ConfigurationError(
                f'{key} configures the libpq OAuth flow; Gres makes no HTTP requests, '
                'so pass oauth_token or an OAuthProvider'
            )
        if key in _UNIMPLEMENTED:
            raise ConfigurationError(f'Gres does not support the libpq parameter {key}')
        # Even a malformed key can contain a pasted password or the rest of a URI.
        raise ConfigurationError('unknown PostgreSQL connection parameter')
    if '\0' in value:
        raise ConfigurationError('PostgreSQL connection parameter contains NUL')
    fields[key] = value


def _check_inert(fields: dict[str, str]) -> None:
    """Accept the settings Gres already satisfies, as a libpq built without the feature does.

    Gres implements neither GSSAPI encryption nor credential delegation, and PostgreSQL 14
    and newer never compress TLS, so these settings can only be confirmed or refused.
    """
    mode = fields.get('gssencmode')
    if mode == 'require':
        raise ConfigurationError(
            'gssencmode=require needs GSSAPI encryption, which Gres does not '
            'implement; use sslmode for an encrypted transport'
        )
    if mode not in (None, 'disable', 'prefer'):
        raise ConfigurationError('gssencmode must be disable, prefer or require')
    if fields.get('gssdelegation') not in (None, '0'):
        raise ConfigurationError(
            'Gres does not forward GSSAPI credentials; gssdelegation must be 0'
        )
    if fields.get('sslcompression') not in (None, '0', '1'):
        raise ConfigurationError('sslcompression must be 0 or 1')


def _keywords(text: str) -> dict[str, str]:
    fields: dict[str, str] = {}
    i, end = 0, len(text)
    while i < end:
        if text[i].isspace():
            i += 1
            continue
        start = i
        while i < end and not (text[i].isspace() or text[i] == '='):
            i += 1
        key = text[start:i]
        while i < end and text[i].isspace():
            i += 1
        if i == end or text[i] != '=':
            raise ConfigurationError(
                'expected key=value in PostgreSQL connection string'
            )
        i += 1
        while i < end and text[i].isspace():
            i += 1
        quoted = i < end and text[i] == "'"
        if quoted:
            i += 1
        value: list[str] = []
        while i < end:
            char = text[i]
            if quoted and char == "'":
                i += 1
                break
            if not quoted and char.isspace():
                break
            i += 1
            if char == '\\':
                if i == end:
                    raise ConfigurationError(
                        'incomplete escape in PostgreSQL connection string'
                    )
                char = text[i]
                i += 1
            value.append(char)
        else:
            if quoted:
                raise ConfigurationError(
                    'unterminated quoted PostgreSQL connection value'
                )
        _put(fields, key, ''.join(value))
    return fields


def _decode(text: str) -> str:
    text = text.strip(' ')
    if ' ' in text:
        raise ConfigurationError('encode spaces as %20 in PostgreSQL URIs')
    if re.search(r'%(?![0-9a-fA-F]{2})', text):
        raise ConfigurationError('invalid percent escape in PostgreSQL URI')
    try:
        return unquote(text, errors='strict')
    except UnicodeError:
        raise ConfigurationError('PostgreSQL URI must decode as UTF-8') from None


def _uri(text: str) -> dict[str, str]:
    fields: dict[str, str] = {}
    if '#' in text:
        raise ConfigurationError('PostgreSQL URI does not accept a fragment')
    path, _, query = text.partition('?')
    authority, _, database = path.partition('/')
    if database:
        _put(fields, 'dbname', _decode(database))
    userinfo, sep, servers = authority.rpartition('@')
    if sep:
        user, password_sep, password = userinfo.partition(':')
        if user:
            _put(fields, 'user', _decode(user))
        if password_sep:
            _put(fields, 'password', _decode(password))
    if servers:
        hosts: list[str] = []
        ports: list[str] = []
        for entry in servers.split(','):
            if entry.startswith('['):
                host, bracket, suffix = entry[1:].partition(']')
                if not bracket or (suffix and not suffix.startswith(':')):
                    raise ConfigurationError('invalid bracketed PostgreSQL URI host')
                port = suffix.removeprefix(':')
            else:
                host, _, port = entry.partition(':')
                if ':' in port:
                    raise ConfigurationError('bracket IPv6 hosts in PostgreSQL URIs')
            hosts.append(_decode(host))
            ports.append(_decode(port))
        _put(fields, 'host', ','.join(hosts))
        if any(ports):
            _put(fields, 'port', ','.join(ports))
    if query:
        for item in query.split('&'):
            key, eq, value = item.partition('=')
            if not eq:
                raise ConfigurationError('expected key=value in PostgreSQL URI query')
            _put(fields, _decode(key), _decode(value))
    return fields


def _service(path: Path, name: str, *, required: bool) -> dict[str, str] | None:
    def opener(filename: str, flags: int) -> int:
        return os.open(filename, flags | getattr(os, 'O_NONBLOCK', 0))

    try:
        with open(path, encoding='utf-8', opener=opener) as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                raise ConfigurationError(
                    'PostgreSQL service file must be a regular file'
                )
            selected: dict[str, str] | None = None
            for raw in stream:
                line = raw.strip()
                if not line or line.startswith('#'):
                    continue
                if line.startswith('['):
                    if selected is not None:
                        return selected
                    if line == f'[{name}]':
                        selected = {}
                elif selected is not None:
                    key, eq, value = line.partition('=')
                    if not eq or key in {'service', 'servicefile'}:
                        raise ConfigurationError('invalid PostgreSQL service entry')
                    if key not in selected:
                        _put(selected, key, value)
            return selected
    except FileNotFoundError:
        if not required:
            return None
        raise ConfigurationError(
            'selected PostgreSQL service file does not exist'
        ) from None
    except (OSError, UnicodeError):
        raise ConfigurationError('cannot read PostgreSQL service file') from None


class Conninfo:
    """String-valued settings for one opening. Typed constructor values always take precedence."""

    def __init__(
        self, dsn: str | None, service: str | None, servicefile: str | Path | None
    ) -> None:
        self.files = ClientFiles()
        for var, key in _UNIMPLEMENTED_ENV.items():
            if os.getenv(var):
                raise ConfigurationError(
                    f'Gres does not support the libpq parameter {key} ({var})'
                )
        fields = {
            key: value for key, var in _ENV.items() if var and (value := os.getenv(var))
        }
        text = dsn or ''
        explicit = (
            _uri(text.split('://', 1)[1])
            if text.startswith(('postgresql://', 'postgres://'))
            else _keywords(text)
        )
        name = (
            service
            if service is not None
            else explicit.get('service', fields.get('service'))
        )
        if name is not None:
            path = (
                servicefile
                if servicefile is not None
                else explicit.get('servicefile', fields.get('servicefile'))
            )
            if path is not None:
                section = _service(Path(path), name, required=True)
            else:
                default = self.files.service()
                section = (
                    _service(default, name, required=False)
                    if default is not None
                    else None
                )
            if section is None and (system := os.getenv('PGSYSCONFDIR')):
                section = _service(
                    Path(system) / 'pg_service.conf', name, required=False
                )
            if section is None:
                raise ConfigurationError('selected PostgreSQL service was not found')
            fields.update(section)
        fields.update(explicit)
        _check_inert(fields)
        self._fields = fields

    def get(self, key: str, explicit: _T | None) -> _T | str | None:
        return self._fields.get(key) if explicit is None else explicit
