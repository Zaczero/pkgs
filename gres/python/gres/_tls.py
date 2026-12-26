"""Resolve PostgreSQL TLS paths at resource opening; native sessions load their own key material."""

from pathlib import Path

from gres import errors
from gres._authentication import KeyPasswordProvider
from gres._client_files import ClientFiles
from gres._conninfo import switch
from gres._lib import Tls


def _selected(path: str | Path | None, files: ClientFiles, name: str) -> Path | None:
    if path is not None:
        return Path(path).absolute()
    default = files.tls(name)
    if default is None:
        return None
    try:
        default.lstat()
    except (FileNotFoundError, NotADirectoryError):
        return None
    except OSError as exc:
        raise errors.ConfigurationError(
            f'cannot inspect conventional TLS file {default}'
        ) from exc
    return default


def resolve_tls(
    *,
    files: ClientFiles,
    mode: str | None,
    roots: str | Path | None,
    cert: str | Path | None,
    key: str | Path | None,
    password: str
    | bytes
    | KeyPasswordProvider
    | KeyPasswordProvider[str | bytes]
    | None,
    certmode: str | None,
    negotiation: str | None,
    sni: bool | str | None,
    minimum: str | None,
    maximum: str | None,
    crl: str | Path | None,
    tcp: bool,
) -> Tls | None:
    mode = 'verify-full' if mode is None else mode
    certmode = 'allow' if certmode is None else certmode
    negotiation = 'postgres' if negotiation is None else negotiation
    send_name = switch(sni, 'sslsni')
    if minimum not in (None, 'TLSv1.2', 'TLSv1.3') or maximum not in (
        None,
        '',
        'TLSv1.2',
        'TLSv1.3',
    ):
        raise errors.ConfigurationError(
            'supported TLS protocol bounds are TLSv1.2 and TLSv1.3'
        )
    if minimum == 'TLSv1.3' and maximum == 'TLSv1.2':
        raise errors.ConfigurationError('TLS minimum version exceeds maximum version')
    if mode not in {
        'verify-full',
        'verify-ca',
        'require',
        'prefer',
        'allow',
        'disable',
    }:
        raise errors.ConfigurationError('invalid PostgreSQL sslmode')
    if certmode not in {'disable', 'allow', 'require'}:
        raise errors.ConfigurationError('sslcertmode must be disable, allow or require')
    if negotiation not in {'postgres', 'direct'}:
        raise errors.ConfigurationError('sslnegotiation must be postgres or direct')
    verifies = mode in {'verify-ca', 'verify-full'}
    if negotiation == 'direct' and mode in {'prefer', 'allow'}:
        raise errors.ConfigurationError('direct TLS cannot use sslmode=allow or prefer')
    if roots == 'system' and mode != 'verify-full':
        raise errors.ConfigurationError('system trust requires sslmode=verify-full')
    if crl is not None and not verifies:
        raise errors.ConfigurationError('sslcrl requires certificate verification')
    if mode == 'disable' or not tcp:
        if certmode == 'require' or negotiation == 'direct':
            raise errors.ConfigurationError(
                'direct TLS and required client certificates need a TLS connection'
            )
        return None
    root = (
        None
        if roots == 'system' or not verifies
        else _selected(roots, files, 'root.crt')
    )
    if not verifies and roots is not None:
        raise errors.ConfigurationError(
            'sslrootcert needs sslmode=verify-ca or verify-full on a TLS connection'
        )
    if mode == 'verify-ca' and root is None:
        raise errors.ConfigurationError('verify-ca needs a file CA')
    if crl is not None and root is None:
        raise errors.ConfigurationError('sslcrl requires a file CA, not system trust')
    identity = None
    if certmode != 'disable':
        cert_path = _selected(cert, files, 'postgresql.crt')
        if cert_path is not None:
            key_path = (
                Path(key).absolute() if key is not None else files.tls('postgresql.key')
            )
            if key_path is None:
                raise errors.ConfigurationError(
                    'set sslkey when no user profile is available'
                )
            identity = cert_path, key_path
        elif certmode == 'require' or key is not None:
            raise errors.ConfigurationError(
                'client authentication needs sslcert or a conventional client certificate'
            )
    return Tls(
        mode,
        root,
        identity,
        None
        if callable(password)
        else password.encode()
        if isinstance(password, str)
        else password,
        certmode == 'require',
        negotiation == 'direct',
        send_name,
        'TLSv1.2'
        if maximum == 'TLSv1.2'
        else 'TLSv1.3'
        if minimum == 'TLSv1.3'
        else None,
        None if crl is None else Path(crl).absolute(),
    )
