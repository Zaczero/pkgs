"""Bridge Gres's async catalog-planning modules onto synchronous sessions without duplicating logic."""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any, Generic, Self, TypeVar, cast

from gres import errors
from gres._lib import Resolved, SessionHandle, drive_sync

if TYPE_CHECKING:
    from collections.abc import Coroutine, Iterator, Sequence

    from gres._lib import (
        BatchSlots,
        Deferred,
        Description,
        Entry,
        LiteralChecks,
        LiteralTargets,
        Origins,
    )

_T = TypeVar('_T')


def run_sync(coro: Coroutine[Any, Any, _T]) -> _T:
    """Drive a zero-yield catalog/planning coroutine synchronously on the caller thread."""
    return cast('_T', drive_sync(coro))


class SyncCatalogAdapter:
    """Expose `SessionHandle`'s blocking catalog methods under the async interface shared planners expect."""

    __slots__ = ('_backend', '_expires')

    def __init__(self, backend: SessionHandle, expires: float | None = None) -> None:
        self._backend = backend
        self._expires = expires

    def _timeout(self) -> float | None:
        if self._expires is None:
            return None
        remaining = self._expires - time.monotonic()
        if remaining <= 0.0:
            raise errors.TimeoutError(
                'operation deadline expired',
                sent=self._backend.possibly_sent,
                invalidated=self._backend.retiring,
            )
        return remaining

    @property
    def metadata_generation(self) -> int:
        return self._backend.metadata_generation

    @property
    def transaction_writes(self) -> bool:
        return self._backend.transaction_writes

    @property
    def in_transaction(self) -> bool:
        return self._backend.in_transaction

    def plan_cache(self) -> dict[Any, Any]:
        return self._backend.plan_cache()

    def get_srid_cache(self) -> Any:
        return self._backend.get_srid_cache()

    def set_srid_cache(self, value: Any) -> None:
        self._backend.set_srid_cache(value)

    def bind_text(
        self,
        sql: str,
        params: object,
        query: type,
        identifier: type,
        literal_atom: type,
        template: type | None,
        captured: bool | tuple[str, ...],
        adapt_literals: bool,
        /,
    ) -> tuple[str | Deferred, list[object], Origins | None]:
        return self._backend.bind_text(
            sql,
            params,
            query,
            identifier,
            literal_atom,
            template,
            captured,
            adapt_literals,
        )

    def batch_text(
        self,
        sql: str,
        params: object,
        query: type,
        identifier: type,
        literal_atom: type,
        template: type | None,
        captured: bool | tuple[str, ...],
        adapt_literals: bool,
    ) -> tuple[str | Deferred, BatchSlots, Origins | None]:
        return self._backend.batch_text(
            sql,
            params,
            query,
            identifier,
            literal_atom,
            template,
            captured,
            adapt_literals,
        )

    def describe_types(self, oids: list[int]) -> Resolved[list[Entry]]:
        return Resolved(
            self._backend.describe_types_sync(oids, timeout=self._timeout())
        )

    def describe_records(
        self, oids: list[int]
    ) -> Resolved[dict[int, list[tuple[str, int, int]]]]:
        return Resolved(
            self._backend.describe_records_sync(oids, timeout=self._timeout())
        )

    def literal_types(self, literal: Deferred) -> Resolved[LiteralTargets]:
        return Resolved(
            self._backend.literal_types_sync(literal, timeout=self._timeout())
        )

    def catalog(
        self, sql: str, params: Sequence[str] | None = None
    ) -> Resolved[list[list[str | None]]]:
        return Resolved(
            self._backend.catalog_sync(sql, params, timeout=self._timeout())
        )

    def describe(
        self,
        sql: str,
        named: bool,
        collect: bool | None,
        checks: LiteralChecks | None = None,
        origins: Origins | None = None,
        auto: bool | None = None,
        *,
        batch: bool = False,
    ) -> Resolved[Description]:
        return Resolved(
            self._backend.describe_sync(
                sql,
                named,
                collect,
                checks,
                origins,
                auto,
                batch=batch,
                timeout=self._timeout(),
            )
        )


def as_backend(
    backend: SessionHandle, expires: float | None = None
) -> SessionHandle:
    """Wrap a `SessionHandle` for synchronous execution through shared async planners."""
    return cast('SessionHandle', SyncCatalogAdapter(backend, expires))


class SyncAsyncIter(Generic[_T]):
    """Adapt a synchronous iterator to the async iterator protocol for `run_sync`."""

    __slots__ = ('_iterator',)

    def __init__(self, iterator: Iterator[_T]) -> None:
        self._iterator = iterator

    def __aiter__(self) -> Self:
        return self

    def __anext__(self) -> Resolved[_T]:
        try:
            return Resolved(next(self._iterator))
        except StopIteration:
            raise StopAsyncIteration from None
