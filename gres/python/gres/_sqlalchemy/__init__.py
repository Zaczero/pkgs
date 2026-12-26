"""PostgreSQL dialect discovered by SQLAlchemy for postgresql+gres engines."""

import uuid
from collections.abc import Callable, Mapping
from datetime import timedelta
from types import MappingProxyType
from typing import Any, ClassVar, cast

from sqlalchemy import JSON, Interval, String, Uuid, event, util
from sqlalchemy.dialects.postgresql import HSTORE, INTERVAL, JSONB, ranges
from sqlalchemy.dialects.postgresql import JSON as PGJSON
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.dialects.postgresql.base import (
    PGDeferrableConnectionCharacteristic,
    PGDialect,
    PGExecutionContext,
    PGReadOnlyConnectionCharacteristic,
)
from sqlalchemy.engine import URL, CursorResult, Engine
from sqlalchemy.pool import PoolResetState

import gres
from gres import Json, JsonDocument, MultiRange, Range, scalar


class BindString(String):
    """Give textual binds a SQL source type, including inside polymorphic functions."""

    render_bind_cast = True


class NativeJSON(PGJSON[Any]):
    """Keep SQLAlchemy's NULL policy; let Gres encode the value or transport custom JSON text."""

    def bind_processor(self, dialect: Any) -> Any:
        serializer = dialect._json_serializer

        def encode(value: object) -> object:
            return (
                Json(value) if serializer is None else JsonDocument(serializer(value))
            )

        # SQLAlchemy owns both the JSON.NULL sentinel and the SQL NULL policy.
        make_processor = cast(
            'Callable[[None, Callable[[object], object]], Callable[[object], object]]',
            self._make_bind_processor,  # pyright: ignore[reportUnknownMemberType] - upstream leaves this callback factory unannotated.
        )
        return make_processor(None, encode)


class NativeJSONB(JSONB[Any]):
    bind_processor = NativeJSON.bind_processor


def _uuid_from_text(value: Any) -> uuid.UUID | None:
    return None if value is None else uuid.UUID(value)


def _text_from_uuid(value: Any) -> str | None:
    return None if value is None else str(value)


class NativeUUID(PGUUID[Any]):
    """Gres transports uuid.UUID; as_uuid=False converts at the SQLAlchemy boundary."""

    def bind_processor(self, dialect: Any) -> Any:
        return None if self.as_uuid else _uuid_from_text

    def result_processor(self, dialect: Any, coltype: Any) -> Any:
        return None if self.as_uuid else _text_from_uuid


def _timedelta(value: object) -> object:
    if isinstance(value, gres.Interval):
        return timedelta(
            days=value.days + 30 * value.months, microseconds=value.microseconds
        )
    return value


class NativeInterval(INTERVAL):
    """Return datetime.timedelta as other PostgreSQL dialects do, counting a month as 30 days."""

    @classmethod
    def adapt_emulated_to_native(cls, interval: Any, **_kw: Any) -> 'NativeInterval':
        return cls(precision=interval.second_precision)

    def result_processor(self, dialect: Any, coltype: Any) -> Any:
        return _timedelta


class NativeHSTORE(HSTORE):
    """Gres binds and returns hstore as a mapping; no text round trip."""

    def bind_processor(self, dialect: Any) -> Any:
        return None

    def result_processor(self, dialect: Any, coltype: Any) -> Any:
        return None


def _to_range(value: Any) -> Any:
    """Convert SQLAlchemy's range value; text and Gres ranges pass through."""
    if not isinstance(value, ranges.Range):
        return value
    source = cast('Any', value)
    converted: Any = (
        Range[Any].empty()
        if source.empty
        else Range(source.lower, source.upper, bounds=source.bounds)
    )
    return converted


def _from_range(value: Any) -> Any:
    if value is None:
        return None
    return ranges.Range(
        value.lower, value.upper, bounds=value.bounds, empty=value.is_empty
    )


def _to_multirange(value: Any) -> Any:
    if value is None or isinstance(value, (str, MultiRange)):
        return cast('Any', value)
    return MultiRange([_to_range(item) for item in value])


def _from_multirange(value: Any) -> Any:
    if value is None:
        return None
    return ranges.MultiRange([_from_range(item) for item in value])


class NativeRange(ranges.AbstractSingleRangeImpl[Any]):
    def bind_processor(self, dialect: Any) -> Any:
        return _to_range

    def result_processor(self, dialect: Any, coltype: Any) -> Any:
        return _from_range


class NativeMultiRange(ranges.AbstractMultiRangeImpl[Any]):
    def bind_processor(self, dialect: Any) -> Any:
        return _to_multirange

    def result_processor(self, dialect: Any, coltype: Any) -> Any:
        return _from_multirange


class ExecutionContext(PGExecutionContext):
    def _setup_result_proxy(self) -> Any:
        result = cast('CursorResult[Any]', super()._setup_result_proxy())
        # SQLAlchemy applies yield_per to compiled SELECT results, but skips it
        # for text and DML. Keep explicit partitions bounded on those portals too.
        if (
            self._is_server_side
            and (self.is_text or self.is_crud)
            and result.returns_rows
        ):
            size = self.execution_options.get('yield_per')
            if size:
                result = result.yield_per(size)
        return result

    def create_server_side_cursor(self) -> Any:
        return self._dbapi_connection.stream_cursor(
            self.execution_options.get('yield_per')
        )


class ReadOnlySetting(PGReadOnlyConnectionCharacteristic):
    def reset_characteristic(self, dialect: Any, dbapi_conn: Any) -> None:
        dbapi_conn.readonly = None


class DeferrableSetting(PGDeferrableConnectionCharacteristic):
    def reset_characteristic(self, dialect: Any, dbapi_conn: Any) -> None:
        dbapi_conn.deferrable = None


class Dialect(PGDialect):
    driver = 'gres'
    connection_characteristics = PGDialect.connection_characteristics.union({  # pyright: ignore[reportArgumentType] - upstream infers only its default characteristic classes.
        'postgresql_readonly': ReadOnlySetting(),
        'postgresql_deferrable': DeferrableSetting(),
    })
    dbapi_exception_translation_map: Mapping[str, str] = MappingProxyType({
        'ServerError': 'DatabaseError',
        'ConnectionError': 'OperationalError',
        'TimeoutError': 'OperationalError',
        'EncodingError': 'DataError',
        'DecodingError': 'DataError',
        'UnsupportedTypeError': 'NotSupportedError',
        'QueryShapeError': 'ProgrammingError',
        'ConfigurationError': 'InterfaceError',
    })
    colspecs: ClassVar[dict[type[Any], type[Any]]] = {
        **PGDialect.colspecs,
        String: BindString,
        JSON: NativeJSON,
        JSONB: NativeJSONB,
        Uuid: NativeUUID,
        Interval: NativeInterval,
        INTERVAL: NativeInterval,
        HSTORE: NativeHSTORE,
        ranges.AbstractSingleRange: NativeRange,
        ranges.AbstractMultiRange: NativeMultiRange,
    }
    supports_native_decimal = True
    supports_native_json_deserialization = True
    dialect_injects_custom_json_deserializer = True
    execution_ctx_cls = ExecutionContext
    supports_server_side_cursors = True
    is_async = False
    default_paramstyle = 'numeric_dollar'
    supports_statement_cache = True

    @classmethod
    def import_dbapi(cls) -> Any:
        from gres._sqlalchemy import sync_dbapi

        return sync_dbapi

    @classmethod
    def get_async_dialect_cls(cls, url: URL) -> type['Dialect']:
        del url
        return AsyncDialect

    def create_connect_args(self, url: URL) -> tuple[list[Any], dict[str, Any]]:
        options = url.translate_connect_args(username='user', database='dbname')
        options.update(url.query)
        # libpq-named settings accept their string spellings; these are Gres's own.
        util.coerce_kw_type(options, 'auto_prepare', bool)
        util.coerce_kw_type(options, 'max_value_bytes', int)
        for name in ('open_timeout', 'operation_timeout', 'cleanup_timeout'):
            util.coerce_kw_type(options, name, float)
        if self._json_deserializer is not None:
            options['json_deserializer'] = self._json_deserializer
        return [], options

    @classmethod
    def engine_created(cls, engine: Engine) -> None:
        super().engine_created(engine)
        event.listen(engine, 'reset', cls._reset_session)

    @staticmethod
    def _reset_session(
        connection: Any, _record: Any, state: PoolResetState
    ) -> None:
        if not state.terminate_only:
            connection.reset()

    def get_isolation_level_values(self, dbapi_conn: Any) -> tuple[str, ...]:  # pyright: ignore[reportIncompatibleMethodOverride] - PGDialect infers a fixed-length tuple; drivers add AUTOCOMMIT.
        return (*super().get_isolation_level_values(dbapi_conn), 'AUTOCOMMIT')

    def detect_autocommit_setting(self, dbapi_conn: Any) -> bool:
        return dbapi_conn.isolation == 'AUTOCOMMIT'

    def set_isolation_level(self, dbapi_connection: Any, level: str) -> None:
        dbapi_connection.isolation = level

    def reset_isolation_level(self, dbapi_conn: Any) -> None:
        dbapi_conn.isolation = self._on_connect_isolation_level

    @staticmethod
    def _outside_transaction(connection: Any) -> bool:
        driver = connection.driver_connection
        return bool(driver.is_open and not driver.in_transaction)

    def get_isolation_level(self, dbapi_connection: Any) -> str:
        if dbapi_connection.isolation not in (
            None,
            'AUTOCOMMIT',
        ) and self._outside_transaction(dbapi_connection):
            return dbapi_connection.isolation
        return cast('str', super().get_isolation_level(dbapi_connection))

    def set_readonly(self, connection: Any, value: bool) -> None:
        connection.readonly = value

    def get_readonly(self, connection: Any) -> bool:
        if connection.readonly is not None and self._outside_transaction(connection):
            return connection.readonly
        return cast(
            'bool',
            connection.driver_connection.fetch_one(
                "SELECT current_setting('transaction_read_only')::boolean",
                row=scalar(bool),
            ),
        )

    def set_deferrable(self, connection: Any, value: bool) -> None:
        connection.deferrable = value

    def get_deferrable(self, connection: Any) -> bool:
        if connection.deferrable is not None and self._outside_transaction(connection):
            return connection.deferrable
        return cast(
            'bool',
            connection.driver_connection.fetch_one(
                "SELECT current_setting('transaction_deferrable')::boolean",
                row=scalar(bool),
            ),
        )

    def do_begin(self, dbapi_connection: Any) -> None:
        dbapi_connection.begin()

    def do_terminate(self, dbapi_connection: Any) -> None:
        dbapi_connection.terminate()

    def is_disconnect(self, e: BaseException, connection: Any, cursor: Any) -> bool:
        return bool(getattr(e, 'connection_invalidated', False))

    def get_driver_connection(self, connection: Any) -> Any:
        return connection.driver_connection


class AsyncDialect(Dialect):
    """Asyncio PostgreSQL dialect for `create_async_engine('postgresql+gres://')`."""

    is_async = True
    supports_statement_cache = True

    @classmethod
    def import_dbapi(cls) -> Any:
        from gres._sqlalchemy import dbapi

        return dbapi

    @staticmethod
    def _reset_session(
        connection: Any, _record: Any, state: PoolResetState
    ) -> None:
        # A discarded or garbage-collected async connection must not start network I/O.
        if not state.terminate_only and state.asyncio_safe:
            connection.reset()

    def get_readonly(self, connection: Any) -> bool:
        if connection.readonly is not None and self._outside_transaction(connection):
            return connection.readonly
        from sqlalchemy.util.concurrency import await_

        return await_(
            connection.driver_connection.fetch_one(
                "SELECT current_setting('transaction_read_only')::boolean",
                row=scalar(bool),
            )
        )

    def get_deferrable(self, connection: Any) -> bool:
        if connection.deferrable is not None and self._outside_transaction(connection):
            return connection.deferrable
        from sqlalchemy.util.concurrency import await_

        return await_(
            connection.driver_connection.fetch_one(
                "SELECT current_setting('transaction_deferrable')::boolean",
                row=scalar(bool),
            )
        )
