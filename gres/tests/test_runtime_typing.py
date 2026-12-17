"""Runtime annotations for core types and shared connection options."""

from collections.abc import AsyncGenerator, Iterable, Mapping, Sequence
from pathlib import Path
from typing import get_args, get_origin, get_type_hints

from gres import (
    Array,
    Codec,
    ColumnAdapters,
    Connection,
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
    Transaction,
    TransactionOutcome,
    TypeBinding,
    WireFormat,
    and_,
    or_,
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
    hints = get_type_hints(Executor.transaction)
    assert hints['return'] is Transaction
    assert hints['isolation'] == IsolationLevel | None


def test_query_input_types() -> None:
    assert QueryParams == Mapping[str, object] | Sequence[object]
    assert get_type_hints(Query.__init__)['sql'] == SQLSource
    assert get_type_hints(Query.bind)['params'] == QueryParams
    for combine in (and_, or_):
        assert get_type_hints(combine)['parts'] == Predicate
    for fetch in (Executor.fetch_one, Executor.fetch_all, Executor.fetch_optional):
        hints = get_type_hints(fetch)
        assert hints['sql'] == SQLSource | Query
        assert hints['params'] == QueryParams | None
        assert hints['adapters'] == Sequence[TypeBinding] | None
        assert hints['column_adapters'] == ColumnAdapters | None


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


def test_diagnostic_types() -> None:
    assert set(get_args(TransactionOutcome)) == {
        'committed',
        'rolled_back',
        'released',
        'unknown',
    }
    for attr, expected in (
        (Transaction.outcome, TransactionOutcome | None),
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
