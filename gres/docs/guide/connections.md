---
description: Configure Gres connections with libpq precedence, TLS and authentication, multi-host routing, standbys, and session limits.
---

# Connections

Configure a dedicated PostgreSQL session with `Connection` or a group of shared sessions with `Pool`. For blocking calls, use [`SyncConnection` or `SyncPool`](#synchronous-api). All use standard libpq option names; see the [`Connection` reference](../api/connections.md#gres.Connection) for parameters and defaults.

## Configuration and precedence

Choose one of these connection forms and substitute your own host and credentials:

```{.python .partial}
from gres import Connection, Pool

db = Connection()  # PGHOST, PGDATABASE, PGUSER, ... from the environment
db = Connection(
    'postgresql://app@db.example.com:5432/inventory?application_name=api'
)
db = Connection('host=db.example.com dbname=inventory user=app')
db = Connection(
    host='db.example.com', dbname='inventory', user='app', password=secret
)
pool = Pool('service=inventory', max_size=20)
```

[`ConnectionSettings`][gres.ConnectionSettings] covers the keyword arguments shared by `Connection` and `Pool`. For individual options, use the corresponding type alias, such as [`SSLMode`][gres.SSLMode].

```python
from gres import Connection, ConnectionSettings, Pool, SSLMode


def settings(mode: SSLMode = 'verify-full') -> ConnectionSettings:
    return {'sslmode': mode, 'application_name': 'inventory'}


db = Connection(**settings())
pool = Pool(max_size=20, **settings())
```

Each setting resolves from the first source that provides it:

1. Keyword argument
2. Connection string ([PostgreSQL URI or keyword format](https://www.postgresql.org/docs/current/libpq-connect.html#LIBPQ-CONNSTRING))
3. Selected [service file](https://www.postgresql.org/docs/current/libpq-pgservice.html) section (`service` / `PGSERVICE`; per-user `.pg_service.conf`, `servicefile` / `PGSERVICEFILE`, or `PGSYSCONFDIR/pg_service.conf`)
4. [libpq environment variables](https://www.postgresql.org/docs/current/libpq-envars.html) (`PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD`, `PGSSLMODE`, etc.)
5. Default

Common deployment settings:

- **Local development:** omit `host` or specify a Unix socket directory. Unix sockets do not use TLS. For a container serving unencrypted TCP, use `sslmode='disable'` only on loopback or a private network.
- **Public CA:** keep the default `sslmode='verify-full'` with system trust.
- **Private CA** (e.g. Amazon RDS): pass the provider's CA bundle as `sslrootcert` and keep `sslmode='verify-full'`.
- **Transaction poolers** (such as PgBouncer): set `pool_mode='transaction'`; see [PgBouncer transaction pooling](pools.md#pgbouncer-transaction-pooling).

Keep passwords out of connection strings that may reach logs; use `PGPASSWORD`, a [password file](#passwords-and-channel-binding), or a credential provider. Unsupported libpq parameters in a connection string, service section, or environment variable raise `ConfigurationError` rather than being ignored.

A pool resolves settings once on successful `open()` and reuses them for new physical connections. Retrying a failed `open()` resolves settings again. In containers without a home directory, use a system service definition with explicit paths for `sslrootcert`, `sslcert`, `sslkey`, or `passfile`.

## Share settings between handles

[`ConnectionConfig`][gres.ConnectionConfig] is an immutable set of connection options. Pass it in place of the connection string to `Connection`, `Pool`, `SyncConnection`, or `SyncPool`:

```python
import asyncio
from gres import Connection, ConnectionConfig, SyncConnection, scalar

config = ConnectionConfig(application_name='inventory', operation_timeout=5)
reports = config.replace(operation_timeout=60)


async def main() -> None:
    async with Connection(config, application_name='api') as db:
        name = await db.fetch_one('SHOW application_name', row=scalar(str))
        print(name)  # api


asyncio.run(main())

with SyncConnection(reports) as db:
    name = db.fetch_one('SHOW application_name', row=scalar(str))
    print(name)  # inventory
```

- A keyword argument passed with a config overrides that field, including an explicit `None` or `False`.
- `config.replace(...)` returns a changed copy.
- Put a connection string in the `dsn` field. Pool options such as `max_size` and `configure` stay on the pool.
- `repr(config)` omits `dsn`, `password`, `oauth_token`, and `sslpassword` to avoid displaying those fields.
- Synchronous handles raise `TypeError` for a config that holds an async credential provider. `sequential=True` is accepted only by `Connection`.

For keyword dictionaries, use [`ConnectionSettings`][gres.ConnectionSettings] as shown above. That type permits async providers, so type checkers reject it on synchronous handles. Use `ConnectionConfig` to share options across both APIs.

## Lifecycle and timeouts

Constructing a `Connection` or `Pool` performs no I/O. Use `async with` to open and close it, or call `await db.open()` and then `await db.aclose()`. A closed handle cannot be reopened.

Run this in a coroutine with your PostgreSQL connection settings in the environment:

```{.python .partial}
from gres import Connection, scalar

db = Connection(operation_timeout=5)
await db.open()
try:
    user = await db.fetch_one('SELECT current_user', row=scalar(str))
finally:
    await db.aclose()
```

- Use a connection on the event loop that opened it, one operation at a time.
- Gres schedules connection cleanup and pool maintenance independently of the event loop's task factory. Keep the loop running until `aclose()` finishes. If you cancel the wait, call `aclose()` again to wait for the same cleanup.
- `open_timeout`, `operation_timeout`, and `cleanup_timeout` are in seconds. Per-call `timeout` defaults to `operation_timeout` (`INHERIT`); `None` disables the deadline, and `0` expires before dispatch.
- On timeout or task cancellation during execution, Gres tries to cancel the statement on the server. It waits up to `cleanup_timeout` to recover the session and closes it if recovery fails. A transaction can still require rollback. See [Retry safety](errors.md#retry-safety) before retrying a write.
- **Protocol negotiation:** Gres requests PostgreSQL protocol `3.2` by default (`max_protocol_version='latest'`), enabling 256-bit cancel keys on PostgreSQL 18+ while older servers negotiate down to `3.0`. Set `max_protocol_version='3.0'` (`PGMAXPROTOCOLVERSION`) behind a pooler or proxy that drops connections on a `3.2` startup packet; set `min_protocol_version='3.2'` to refuse downgrade.

## Connection status

`Connection` and `SyncConnection` report what Gres already knows about the session. Reading these sends nothing to the server:

| Member | Value |
| --- | --- |
| `is_open` | `True` while the connection holds a session and is not closed. |
| `closed` | `True` once the connection is closed or invalidated. |
| `in_transaction` | `True` while the server session is inside a transaction block. |
| `backend_pid` | Process ID sent by the server when the session opened, or `None` when not open. |
| `server_version` | Version as a tuple of integers such as `(18, 7)`, or `None` when not open. |
| `parameter_status(name)` | Latest value the server reported for a [run-time parameter](https://www.postgresql.org/docs/current/protocol-flow.html#PROTOCOL-ASYNC) such as `TimeZone`, or `None`. |

Behind PgBouncer or another pooler, `backend_pid` is the number the pooler sent, which need not be the PostgreSQL process that runs your query. This matters most with `pool_mode='transaction'`, where the backend can change between transactions. Run `SELECT pg_backend_pid()` inside the transaction when you need the real one.

`Pool` and `SyncPool` have `is_open`, `closed`, `min_size`, and `max_size`; for session counts see [Monitor the pool](pools.md#monitor-the-pool).

## Synchronous API

Use `with` and `for` in place of `async with` and `async for`, and omit `await`. The same SQL, parameters and row types work with either API. Import the blocking classes from `gres`:

- [`SyncConnection`][gres.SyncConnection] and [`SyncPool`][gres.SyncPool] (opened with `with` or `.open()` / `.close()`)
- [`SyncExecutor`][gres.SyncExecutor], [`SyncTransaction`][gres.SyncTransaction], [`SyncPreparedStatement`][gres.SyncPreparedStatement], and [`SyncArrowStream`][gres.SyncArrowStream]

```{.python data-min-python="3.14"}
from dataclasses import dataclass
from gres import SyncPool


@dataclass
class Station:
    id: int
    name: str


station_id = 1
with SyncPool() as db:
    station = db.fetch_one(
        t"""SELECT id, name
            FROM (VALUES (1, 'Harbour'), (2, 'Airport')) AS s(id, name)
            WHERE id = {station_id}""",
        row=Station,
    )
    print(station)  # Station(id=1, name='Harbour')
```

Use a `SyncConnection` for one operation at a time. `SyncPool` is [safe to share across threads](pools.md#share-sessions-across-threads), including on free-threaded CPython. On `KeyboardInterrupt` or timeout during a query, Gres tries to cancel the statement. If it cannot resynchronize the session, it closes it. See [retry safety](errors.md#retry-safety) before repeating a write.

## TLS and authentication

Over TCP, the default `sslmode='verify-full'` requires TLS and verifies both the certificate chain and host name. Of the six [libpq `sslmode` values](https://www.postgresql.org/docs/current/libpq-ssl.html#LIBPQ-SSL-PROTECTION) Gres supports (`verify-full`, `verify-ca`, `require`, `prefer`, `allow`, `disable`), only `verify-full` protects against server impersonation on untrusted networks.

- `sslnegotiation='direct'` starts TLS immediately with PostgreSQL ALPN and never falls back to plaintext.
- `hostaddr` selects the IP address to connect to while `host` remains the TLS certificate identity. `sslsni=False` omits SNI from the TLS ClientHello without disabling host-name verification.
- `ssl_min_protocol_version` and `ssl_max_protocol_version` select `TLSv1.2` or `TLSv1.3`. Use `ssl_max_protocol_version=''` to clear an inherited maximum. `None` leaves it in effect.

### Certificate authorities

- Pass `sslrootcert` for a private CA, optionally paired with a PEM `sslcrl` (system trust does not accept a separate CRL file).
- By default, `~/.postgresql/root.crt` (`%APPDATA%\postgresql\root.crt` on Windows) takes precedence over system trust. Set `sslrootcert='system'` to use system trust explicitly.
- The same directory supplies `postgresql.crt` and `postgresql.key` for client certificates unless `sslcertmode='disable'`.
- If a conventional certificate or key file exists but Gres cannot read it, opening fails.

### Credential providers

`Connection` and `Pool` accept async or synchronous credential providers. Providers run on the opening event loop in a copy of its context. Cancelling `open()` cancels an async provider, but the pool holds the slot until the provider finishes.

`SyncConnection` and `SyncPool` run providers on a worker thread and require synchronous functions. For type annotations, use `PasswordProvider[str]`, `KeyPasswordProvider[str | bytes]`, or `OAuthProvider[str | None]`.

### Passwords and channel binding

- `password` accepts a string or a [`PasswordProvider`][gres.PasswordProvider]. Gres calls the provider with a `PasswordRequest` only when the server requests password authentication.
- Without `password` or `PGPASSWORD`, Gres uses the first matching entry in `passfile`, `PGPASSFILE`, or the user's [`.pgpass`](https://www.postgresql.org/docs/current/libpq-pgpass.html). On Unix, deny group and other access. Each new physical connection re-reads the file. Gres never falls back to it after an explicit credential fails.
- `channel_binding='prefer'` (default) selects `SCRAM-SHA-256-PLUS` when available; `'require'` refuses any authentication not bound to the TLS endpoint; `'disable'` omits channel binding.
- `require_auth` (`PGREQUIREAUTH`) restricts allowed server methods as in [libpq](https://www.postgresql.org/docs/current/libpq-connect.html#LIBPQ-CONNECT-REQUIRE-AUTH): e.g. `require_auth='scram-sha-256'` or `require_auth='!password,!md5'`. Any disallowed method fails with `ConfigurationError` before credentials are sent.

### OAuth bearer tokens

PostgreSQL 18+ supports [OAuth bearer tokens](https://www.postgresql.org/docs/current/auth-oauth.html). Pass a token string or an [`OAuthProvider`][gres.OAuthProvider] accepting an `OAuthRequest`:

1. Return a cached token to authenticate immediately, or `None` to request discovery from PostgreSQL.
2. If PostgreSQL supplies valid discovery metadata, Gres calls the provider again. Validate `request.discovery` against your trusted identity provider, obtain a token, and return it. Returning `None` again raises `ConfigurationError`.

Your provider handles HTTP and trust configuration. Gres makes no HTTP requests and does not use libpq's `oauth_issuer` or `oauth_ca_file` device-flow options. Discovery reconnects to the same address within the original opening deadline. A rejected token does not trigger a refresh.

OAuth over TCP requires TLS with host name verification. `channel_binding='require'` rules out OAuth because it requires SCRAM-SHA-256-PLUS.

### Kerberos and SSPI

Install the `kerberos` extra for [GSSAPI authentication](https://www.postgresql.org/docs/current/gssapi-auth.html).

- The service principal uses `host` (even with `hostaddr`) and `krbsrvname` (default `'postgres'`).
- Gres requests mutual authentication but does not support GSSAPI encryption or credential delegation. Use `gssencmode=disable` or `prefer` and `gssdelegation=0`; use verified TLS for transport encryption.
- On Windows, SSPI uses the current logon and refuses NTLM (which cannot prove server identity).

### TLS client certificates

Set `sslcert` (PEM chain, leaf first) and `sslkey`.

- For encrypted PKCS#8 keys, `sslpassword` accepts a string, bytes, or a [`KeyPasswordProvider`][gres.KeyPasswordProvider] taking a `KeyPasswordRequest`. Gres calls the provider only for encrypted keys and never prompts.
- Server verification (`sslrootcert`) is independent. Each new physical connection re-reads the files so rotated certificates take effect without restarting a pool.
- `sslcertmode='allow'` sends the certificate if requested, `'require'` fails if the server does not request one, and `'disable'` withholds it.

## Multi-host and standbys

Pass `host` as a comma-separated string or a sequence, with a single `port` or a matching sequence.

- Hosts are tried in order; `load_balance_hosts='random'` shuffles hosts and resolved addresses per physical connection (never mid-transaction).
- Connection refusal advances to the next host; an authentication failure ends the attempt immediately.
- `target_session_attrs='read-write'` requires a writable primary (`primary` alone does not imply writable); `prefer-standby` prefers a standby before falling back.
- `connect_timeout` bounds each host attempt; `open_timeout` bounds the entire open.
- **TCP keepalives:** enabled by default with OS timings. Configure `keepalives`, `keepalives_idle`, `keepalives_interval`, `keepalives_count`, and Linux `tcp_user_timeout` (ms). These apply to TCP connections (including cancel sockets), not Unix sockets or query deadlines.

### Read your own writes from a standby

On PostgreSQL 19, [`WAIT FOR LSN`](https://www.postgresql.org/docs/19/sql-wait.html) holds a standby session until it has replayed a WAL position from the primary.

Use open connections `primary` and `standby` with an `orders` table replicated to the standby:

```{.python .partial data-min-python="3.14"}
from gres import Literal, scalar

order_id = 42
await primary.execute(t'INSERT INTO orders (id) VALUES ({order_id})')
lsn = await primary.fetch_one(
    'SELECT pg_current_wal_insert_lsn()::text', row=scalar(str)
)
await standby.execute(
    t"WAIT FOR LSN {Literal(lsn)} WITH (TIMEOUT '5s')"
)
order = await standby.fetch_optional(
    t'SELECT id FROM orders WHERE id = {order_id}'
)
```

Pass the LSN as a `Literal`. Timeout raises `ServerError` unless you add `NO_THROW` (which returns `'timeout'` as a row). Run `WAIT` outside a transaction or as its first statement before a snapshot or lock is acquired.

## Session defaults and limits

- **Session parameters:** `server_settings={'TimeZone': 'UTC'}` on `Connection` or `Pool` overrides `options`/`PGOPTIONS`. Pool resets restore these settings. `server_settings['application_name']` overrides all other sources of the application name.
- **Native decoding** requires `UTF8` client encoding, `ISO` `DateStyle`, `IntervalStyle=postgres`, and positive `extra_float_digits`. Gres checks these on open. Application SQL must preserve them.
- **Field size limit:** `max_value_bytes` (unlimited by default) caps each encoded parameter, result field, or typed `COPY` field, including array and record framing. It excludes raw `COPY` chunks and inline SQL literals. `0` permits empty payloads and `NULL`. Oversized parameters raise `EncodingError` before dispatch. Oversized results raise `DecodingError`, so use a transaction if a decoding failure must roll back a write.
- **Event-loop scheduling:** Keep the default for pools and services, even with one connection if the loop has other work. For a dedicated script doing short lookups one at a time, `Connection(sequential=True)` lets the calling loop drive lookups and managed transactions, including savepoints. Gres checks the actual socket after connecting: only a Unix socket without a transaction pooler can use this path. TCP stays on the worker. General commands and large transfers switch the session to background I/O for the rest of its lifetime. See the [`Connection` reference][gres.Connection].
