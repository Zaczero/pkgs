"""Runtime annotations for core types and shared connection options."""

from collections.abc import AsyncGenerator, Generator, Iterable, Mapping, Sequence
from inspect import signature
from pathlib import Path
from typing import TYPE_CHECKING, get_args, get_origin, get_type_hints

from gres import (
    Array,
    Codec,
    ColumnAdapters,
    Connection,
    ConnectionConfig,
    ConnectionSettings,
    DispatchState,
    Error,
    ErrorPhase,
    Executor,
    IsolationLevel,
    KeyPasswordRequest,
    PasswordMechanism,
    PasswordRequest,
    PgValue,
    Pool,
    Predicate,
    Query,
    QueryParams,
    Range,
    RangeBounds,
    SQLSource,
    SyncConnection,
    SyncExecutor,
    SyncPool,
    SyncTransaction,
    Transaction,
    TransactionOutcome,
    TypeBinding,
    WireFormat,
    and_,
    or_,
)

if TYPE_CHECKING:
    from gres import KeyPasswordProvider, OAuthProvider, OAuthRequest, PasswordProvider

    async def await_providers(
        password: PasswordProvider,
        key: KeyPasswordProvider,
        oauth: OAuthProvider,
        request: PasswordRequest,
        key_request: KeyPasswordRequest,
        oauth_request: OAuthRequest,
    ) -> tuple[str, str | bytes, str | None]:
        # Unparameterized provider annotations retain their async contract.
        return (
            await password(request),
            await key(key_request),
            await oauth(oauth_request),
        )


def test_array_type_hints() -> None:
    assert get_origin(get_type_hints(Array.__init__)['values']) is Iterable
    hints = get_type_hints(Array.to_list)
    assert get_origin(hints['return']) is list
    (element,) = get_args(hints['return'])
    assert get_args(element) == get_args(hints['self'])


def test_connection_type_hints() -> None:
    assert get_type_hints(KeyPasswordRequest.__init__)['keyfile'] is Path
    assert get_type_hints(PasswordRequest)['mechanism'] == PasswordMechanism
    assert get_type_hints(Pool.connection)['return'] == AsyncGenerator[Connection, None]
    assert (
        get_type_hints(SyncPool.connection)['return']
        == Generator[SyncConnection, None, None]
    )
    hints = get_type_hints(Executor.transaction)
    assert hints['return'] is Transaction
    assert hints['isolation'] == IsolationLevel | None


def test_query_input_types() -> None:
    assert QueryParams == Mapping[str, object] | Sequence[object]
    assert get_type_hints(Query.__init__)['sql'] == SQLSource
    assert get_type_hints(Query.bind)['params'] == QueryParams
    for combine in (and_, or_):
        assert get_type_hints(combine)['parts'] == Predicate
    for executor in (Executor, SyncExecutor):
        for fetch in (executor.fetch_one, executor.fetch_all, executor.fetch_optional):
            hints = get_type_hints(fetch)
            assert hints['sql'] == SQLSource | Query
            assert hints['params'] == QueryParams | None
            assert hints['adapters'] == Sequence[TypeBinding] | None
            assert hints['column_adapters'] == ColumnAdapters | None


def test_connection_settings_pickle() -> None:
    from pickle import loads

    # Protocol 0 class reference written by Gres 3.0.
    legacy = b'cgres._connection\nConnectionSettings\n.'
    assert loads(legacy) is ConnectionSettings  # ruff: ignore[suspicious-pickle-usage] - fixed fixture.


def test_shared_connection_settings() -> None:
    # Optional providers stay deferred so ordinary users need not install the SDK.
    from opentelemetry.metrics import MeterProvider
    from opentelemetry.trace import TracerProvider

    providers = {'TracerProvider': TracerProvider, 'MeterProvider': MeterProvider}
    options = get_type_hints(Connection.__init__, localns=providers)
    for key in ('return', 'dsn', 'sequential'):
        del options[key]
    assert vars(ConnectionSettings)['__closed__'] is True
    assert not ConnectionSettings.__required_keys__
    assert get_type_hints(ConnectionSettings, localns=providers) == options
    assert get_args(get_type_hints(Pool.__init__)['settings']) == (ConnectionSettings,)
    config = get_type_hints(ConnectionConfig, localns=providers)
    assert config == {'dsn': str | None, 'sequential': bool, **options}
    defaults = signature(ConnectionConfig).parameters
    sync = get_type_hints(SyncConnection.__init__, localns=providers)
    (sync_settings,) = get_args(get_type_hints(SyncPool.__init__)['settings'])
    assert vars(sync_settings)['__closed__'] is True
    for key in ('return', 'dsn'):
        del sync[key]
    assert get_type_hints(sync_settings, localns=providers) == sync
    for name in ('password', 'oauth_token', 'sslpassword'):
        assert sync.pop(name) != options.pop(name)
    assert sync == options
    for resource in (Connection, SyncConnection):
        for name, parameter in signature(resource).parameters.items():
            assert parameter.default == defaults[name].default


def test_diagnostic_types() -> None:
    assert set(get_args(TransactionOutcome)) == {
        'committed',
        'rolled_back',
        'released',
        'unknown',
    }
    for attr, expected in (
        (Transaction.outcome, TransactionOutcome | None),
        (SyncTransaction.outcome, TransactionOutcome | None),
        (Error.transaction_outcome, TransactionOutcome | None),
        (Error.dispatch_state, DispatchState | None),
        (Error.phase, ErrorPhase | None),
    ):
        assert get_type_hints(attr.fget)['return'] == expected


def test_value_formats() -> None:
    assert get_type_hints(Codec)['format'] == WireFormat
    assert get_type_hints(PgValue.format.fget)['return'] == WireFormat
    assert get_type_hints(Range)['bounds'] == RangeBounds
    assert get_type_hints(Range.__init__)['bounds'] == RangeBounds
