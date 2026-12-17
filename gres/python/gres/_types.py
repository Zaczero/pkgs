"""String literals shared by Gres settings, results and diagnostics."""

from typing import Literal, TypeAlias

TransactionOutcome: TypeAlias = Literal[
    'committed', 'rolled_back', 'released', 'unknown'
]
"""How a managed transaction or savepoint ended. Only a savepoint can be released."""
DispatchState: TypeAlias = Literal['not_sent', 'possibly_sent']
"""Whether the statement or batch may have reached PostgreSQL."""
ErrorPhase: TypeAlias = Literal[
    'pool_wait', 'connect', 'bind', 'describe', 'encode', 'decode'
]
"""Local step identified by `Error.phase`, separate from the server's SQLSTATE."""
IsolationLevel: TypeAlias = Literal[
    'read_uncommitted', 'read_committed', 'repeatable_read', 'serializable'
]
"""PostgreSQL isolation level for `transaction()`."""

TargetSessionAttrs: TypeAlias = Literal[
    'any', 'read-write', 'read-only', 'primary', 'standby', 'prefer-standby'
]
"""Session requirement or preference used to select a host (`target_session_attrs`)."""
LoadBalanceHosts: TypeAlias = Literal['disable', 'random']
"""Whether to try hosts in the given order or randomize them (`load_balance_hosts`)."""
PoolMode: TypeAlias = Literal['session', 'transaction']
"""How long an upstream pooler keeps the same PostgreSQL backend for a client."""
SessionMode: TypeAlias = Literal[PoolMode, 'tracked', 'sequential']
"""Internal worker mode after applying the preparation and scheduling options."""
ProtocolVersion: TypeAlias = Literal['3.0', '3.2', 'latest']
"""PostgreSQL wire protocol version. `latest` selects the newest version Gres supports."""
SSLMode: TypeAlias = Literal[
    'disable', 'allow', 'prefer', 'require', 'verify-ca', 'verify-full'
]
"""TLS and server verification policy (`sslmode`). Gres defaults to `verify-full`."""
SSLCertMode: TypeAlias = Literal['allow', 'disable', 'require']
"""Client certificate policy (`sslcertmode`), independent of server verification."""
SSLNegotiation: TypeAlias = Literal['postgres', 'direct']
"""Start TLS after a PostgreSQL SSL request or immediately (`sslnegotiation`)."""
TLSVersion: TypeAlias = Literal['TLSv1.2', 'TLSv1.3']
"""TLS version for `ssl_min_protocol_version` and `ssl_max_protocol_version`."""
ChannelBinding: TypeAlias = Literal['disable', 'prefer', 'require']
"""SCRAM channel binding policy (`channel_binding`)."""
GSSLib: TypeAlias = Literal['gssapi', 'sspi']
"""System authentication library (`gsslib`): SSPI on Windows, GSSAPI elsewhere."""
PasswordMechanism: TypeAlias = Literal[
    'password', 'md5', 'scram-sha-256', 'scram-sha-256-plus'
]
"""Authentication challenge reported to a password provider by `PasswordRequest`."""

RangeBounds: TypeAlias = Literal['()', '(]', '[)', '[]']
"""Range endpoints: brackets include the bound, parentheses exclude it."""
WireFormat: TypeAlias = Literal['text', 'binary']
"""PostgreSQL field format used by `Codec` and `PgValue`."""
TemporalMode: TypeAlias = Literal['standard', 'exact']
"""Use standard temporal values or preserve PostgreSQL representations in rows or Arrow."""
ArrowGeometryMode: TypeAlias = Literal['geoarrow', 'exact']
"""Return PostGIS fields as GeoArrow or exact EWKB in Arrow results."""

GeographyType: TypeAlias = Literal[
    'Point',
    'LineString',
    'Polygon',
    'MultiPoint',
    'MultiLineString',
    'MultiPolygon',
    'GeometryCollection',
]
"""Shape names returned by `EwkbGeography.geometry_type`."""
GeometryType: TypeAlias = Literal[
    GeographyType,
    'CircularString',
    'CompoundCurve',
    'CurvePolygon',
    'MultiCurve',
    'MultiSurface',
    'PolyhedralSurface',
    'TIN',
    'Triangle',
]
"""Shape names returned by `EwkbGeometry.geometry_type`, including curves and surfaces."""
