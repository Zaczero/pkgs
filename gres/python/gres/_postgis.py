"""Plan PostGIS scalar codecs against the current session's visible catalog, before execution."""

from collections.abc import Callable, Collection, Iterable, Sequence
from functools import cache
from importlib import import_module
from types import ModuleType
from typing import Any, TypeAlias, cast

from gres import errors
from gres._identifier import Identifier
from gres._lib import (
    ArrayCodec,
    EwkbGeography,
    EwkbGeometry,
    SessionHandle,
)
from gres._pgvalue import PgValue
from gres._spatial import SpatialParameter


def spatial_binding_hint(value: object, family: str) -> str | None:
    """Help unadapted WKB and Shapely inputs without inspecting successful binds."""
    carrier = 'EwkbGeography' if family == 'geography' else 'EwkbGeometry'
    if isinstance(value, (bytes, bytearray, memoryview)):
        return f'wrap WKB or EWKB bytes in gres.{carrier}(wkb) before binding'
    if any(
        cls.__module__ == 'shapely.geometry.base' and cls.__name__ == 'BaseGeometry'
        for cls in type(value).__mro__
    ):
        return f'pass gres.{carrier}(shapely.to_wkb(value, include_srid=True))'
    return None


def fixed_srid(modifier: int) -> int | None:
    """Return the positive database SRID in an admitted PostGIS type modifier, not an EPSG code."""
    # liblwgeom's TYPMOD_GET_SRID: a signed 21-bit field above the type and Z/M bits.
    # A negative typmod is PostgreSQL's unspecified modifier; zero SRID does not constrain it.
    if modifier < 0:
        return None
    packed = (modifier >> 8) & 0x1F_FFFF
    return packed if 0 < packed < 0x10_0000 else None


@cache
def _authorities(gm: ModuleType) -> frozenset[str]:
    """Authorities in the installed PROJ database; fixed for the life of the process."""
    return frozenset(gm.crs_authorities())


@cache
def _authority_codes(gm: ModuleType, authority: str) -> frozenset[str]:
    """Codes one authority defines, including deprecated ones. Enumerating EPSG costs about 10 ms."""
    return frozenset(gm.crs_codes(authority, allow_deprecated=True))


_Index: TypeAlias = tuple[
    dict[int, object], dict[tuple[str, str], list[int]], dict[int, tuple[str, str]]
]
"""Definitions by SRID, SRIDs by authority code, and WKT/PROJ text for the rest."""


class _SessionSrids:
    """spatial_ref_sys rows one session has read, for one table and metadata generation.

    Later operations on the session reuse them while its metadata generation is
    unchanged: explicit invalidate_types(), SET (including SET ROLE), reported
    privilege or search_path changes, DDL, GRANT/REVOKE and server errors change
    the generation. Gres does not detect role switches made through set_config();
    use SET ROLE or explicitly invalidate the cache after the switch.
    """

    __slots__ = ('complete', 'definitions', 'fallbacks', 'generation', 'table')

    def __init__(self, generation: int, table: str) -> None:
        self.generation = generation
        self.table = table
        self.complete: _Index | None = None
        self.definitions: dict[int, object] = {}
        self.fallbacks: dict[int, tuple[str, str]] = {}


# After the current transaction has written, reuse needs no edits to the table in it,
# which stay private to the transaction, and the current role to hold SELECT. A
# transaction without an assigned ID has written nothing. Otherwise the per-table
# write counters decide; they also include this backend's not yet flushed committed
# writes, which only makes the check refuse reuse more often than necessary.
_REUSE_CHECK = (
    "SELECT pg_catalog.has_table_privilege(r,'SELECT') AND ("
    'pg_catalog.pg_current_xact_id_if_assigned() IS NULL OR '
    'pg_catalog.pg_stat_get_xact_tuples_inserted(r)'
    '+pg_catalog.pg_stat_get_xact_tuples_updated(r)'
    '+pg_catalog.pg_stat_get_xact_tuples_deleted(r)=0) '
    'FROM pg_catalog.to_regclass($1) AS r'
)


class SpatialInputs:
    """CRS requirements collected from already-adapted values in this operation."""

    def __init__(self) -> None:
        self.explicit: set[int] = set()
        self.lookup_all: bool = False

    def require_modifier(self, modifier: int, *, lookup_unconstrained: bool) -> None:
        if (srid := fixed_srid(modifier)) is not None:
            self.explicit.add(srid)
        else:
            self.lookup_all |= lookup_unconstrained

    def capture(self, value: object, *, modifier: int = -1) -> object:
        if value is None or isinstance(value, (EwkbGeometry, EwkbGeography)):
            return value
        needs_reverse = not isinstance(value, SpatialParameter)
        if isinstance(value, SpatialParameter):
            self.explicit.add(value.srid)
        self.require_modifier(modifier, lookup_unconstrained=needs_reverse)
        return value

    def finish(
        self, family: str, modifier: int, plan: 'SpatialPlan', value: object
    ) -> bytes:
        return plan.encode_leaf(value, family=family, srid=fixed_srid(modifier))


class SpatialPlan:
    """Per-operation namespace; no definitions cross role or transaction boundaries."""

    def __init__(
        self,
        gm: ModuleType | None,
        families: dict[int, str],
        definitions: dict[int, object],
        aliases: dict[tuple[str, str], list[int]],
        fallbacks: dict[int, tuple[str, str]],
    ) -> None:
        self.gm = gm
        self.families = families
        self.definitions = definitions
        self.aliases = aliases
        self.fallbacks = fallbacks
        self._resolved: dict[int, object] = {}
        self._reverse: dict[object, int] = {}

    def keys(self) -> set[int]:
        return self.definitions.keys() | self.fallbacks.keys()

    def __getitem__(self, srid: int) -> object:
        if (val := self.definitions.get(srid)) is not None:
            if isinstance(val, str):
                assert self.gm is not None
                val = self.gm.CRS(val)
                self.definitions[srid] = val
            return val
        assert self.gm is not None
        if srid not in self._resolved:
            wkt, proj = self.fallbacks[srid]
            if not (wkt or proj):
                raise self.gm.CRSError(f'no usable database definition for SRID {srid}')
            try:
                crs = self.gm.CRS(wkt or proj)
            except self.gm.CRSError:
                if not (wkt and proj):
                    raise
                crs = self.gm.CRS(proj)
            self._resolved[srid] = crs
        return self._resolved[srid]

    @classmethod
    async def prepare(
        cls,
        backend: SessionHandle,
        families: dict[int, str],
        namespace: str,
        param_oids: Sequence[int],
        params: Sequence[object],
        columns: Iterable[tuple[int, int]],
        exact: bool,
        arrays: dict[int, ArrayCodec],
        wire_inputs: Collection[int],
        wire_outputs: Collection[int],
        *,
        nested_output: bool = False,
        geo_columns: set[int] | None = None,
        requirements: SpatialInputs,
    ) -> 'SpatialPlan':
        if not exact:
            requirements.lookup_all |= nested_output
            for i, (oid, modifier) in enumerate(columns):
                if (
                    oid in families
                    and i not in wire_outputs
                    and (geo_columns is None or i in geo_columns)
                ):
                    requirements.require_modifier(
                        -1 if oid in arrays else modifier, lookup_unconstrained=True
                    )
        for oid, value in zip(param_oids, params, strict=True):
            if (
                oid not in families
                or oid in wire_inputs
                or value is None
                # PostGIS parses a str (WKT, EWKT or hex EWKB) with its own CRS.
                or isinstance(value, (str, PgValue, EwkbGeometry, EwkbGeography))
            ):
                continue
            if (array := arrays.get(oid)) is not None:
                lookup, ids = array.spatial_inputs(value, SpatialParameter)
                requirements.lookup_all |= lookup
                requirements.explicit.update(ids)
                continue
            requirements.capture(value)
        lookup_all = requirements.lookup_all
        if not lookup_all and not requirements.explicit:
            return cls(None, families, {}, {}, {})
        gm = cls._model()
        table = Identifier(namespace, 'spatial_ref_sys')._sql()
        session = await cls._session(backend, table)
        if session is not None and session.complete is not None:
            definitions, aliases, fallbacks = session.complete
            if requirements.explicit and (
                missing_explicit := requirements.explicit
                - (definitions.keys() | fallbacks.keys())
            ):
                ids = ','.join(map(str, sorted(missing_explicit)))
                extra = await backend.catalog(
                    f'SELECT srid,auth_name,auth_srid FROM {table} WHERE srid IN ({ids})'
                )
                if extra:
                    extra_defs, extra_aliases, extra_missing = cls._index(gm, extra)
                    extra_fallbacks = await cls._fallbacks(backend, table, extra_missing)
                    definitions.update(extra_defs)
                    for key, srids in extra_aliases.items():
                        aliases.setdefault(key, []).extend(srids)
                    fallbacks.update(extra_fallbacks)
            return cls(gm, families, definitions, aliases, fallbacks)
        if lookup_all:
            catalog = await backend.catalog(
                f'SELECT srid,auth_name,auth_srid FROM {table}'
            )
            definitions, aliases, missing = cls._index(gm, catalog)
            index = (
                definitions,
                aliases,
                await cls._fallbacks(backend, table, missing),
            )
            if session is not None:
                session.complete = index
            return cls(gm, families, *index)
        # SRIDs fixed by type modifiers or SpatialParameter: read only those not yet known.
        known = (
            session.definitions.keys() | session.fallbacks.keys()
            if session is not None
            else set[int]()
        )
        if wanted := requirements.explicit - known:
            ids = ','.join(map(str, sorted(wanted)))
            catalog = await backend.catalog(
                f'SELECT srid,auth_name,auth_srid FROM {table} WHERE srid IN ({ids})'
            )
            definitions, _aliases, missing = cls._index(gm, catalog)
            fallbacks = await cls._fallbacks(backend, table, missing)
            if session is None:
                return cls(gm, families, definitions, {}, fallbacks)
            session.definitions.update(definitions)
            session.fallbacks.update(fallbacks)
        assert session is not None
        return cls(gm, families, session.definitions, {}, session.fallbacks)

    @staticmethod
    async def _session(backend: SessionHandle, table: str) -> _SessionSrids | None:
        """This session's rows, unless the current transaction's writes forbid reuse."""
        # Record the generation observed before loading: an invalidation that
        # overlapped the load forces the next operation to load again.
        generation = backend.metadata_generation
        session = cast('_SessionSrids | None', backend.get_srid_cache())
        if session is None or (session.generation, session.table) != (
            generation,
            table,
        ):
            session = _SessionSrids(generation, table)
            backend.set_srid_cache(session)
        if backend.transaction_writes:
            ((reusable,),) = await backend.catalog(_REUSE_CHECK, [table])
            if reusable != 't':
                return None
        return session

    @staticmethod
    async def _fallbacks(
        backend: SessionHandle, table: str, missing: list[int]
    ) -> dict[int, tuple[str, str]]:
        """Read WKT and PROJ text for SRIDs that Gometry cannot resolve by authority code."""
        if not missing:
            return {}
        # Decimal spellings come from admitted integer catalog identifiers.
        ids = ','.join(map(str, missing))
        return {
            int(identifier): (wkt or '', proj or '')
            for identifier, wkt, proj in await backend.catalog(
                f'SELECT srid,srtext,proj4text FROM {table} WHERE srid IN ({ids})'
            )
            if identifier is not None
        }

    @staticmethod
    def _model() -> ModuleType:
        try:
            gm = import_module('gometry')
        except ModuleNotFoundError as exc:
            if exc.name != 'gometry':
                raise
            raise errors.UnsupportedTypeError(
                "Gometry values and GeoArrow require gres[postgis]; pass geometry='exact' for EWKB without Gometry"
            ) from exc
        if not hasattr(gm, 'Space') or not hasattr(gm.GeometryArray, 'to_wkb_column'):
            raise errors.UnsupportedTypeError(
                'installed Gometry lacks the required PostGIS codec; install gres[postgis]'
            )
        return gm

    @staticmethod
    def _index(
        gm: ModuleType, catalog: Sequence[Sequence[str | None]]
    ) -> tuple[dict[int, object], dict[tuple[str, str], list[int]], list[int]]:
        available = _authorities(gm)
        definitions: dict[int, object] = {}
        aliases: dict[tuple[str, str], list[int]] = {}
        missing: list[int] = []
        # One or a few typmod-fixed IDs need no copy of the authority's entire
        # code list. Keep bulk membership for full spatial_ref_sys snapshots.
        direct = len(catalog) <= 4
        for row in catalog:
            identifier, authority, code = row[0], row[1], row[2]
            if identifier is None:
                raise errors.ProtocolError('null catalog SRID')
            srid = int(identifier)
            if authority is not None and authority in available and code is not None:
                definition = f'{authority}:{code}'
                if direct:
                    try:
                        # Reuse the admitted CRS across batches of this operation.
                        definitions[srid] = gm.CRS(definition)
                    except gm.CRSError:
                        missing.append(srid)
                        continue
                else:
                    if code not in _authority_codes(gm, authority):
                        missing.append(srid)
                        continue
                    definitions[srid] = definition
                aliases.setdefault((authority, code), []).append(srid)
                continue
            missing.append(srid)
        return definitions, aliases, missing

    @classmethod
    def from_snapshot(cls, rows: Sequence[Sequence[str | None]]) -> 'SpatialPlan':
        """Resolve a COPY snapshot only if its producer supplies computational spatial columns."""
        gm = cls._model()
        definitions, aliases, missing = cls._index(gm, rows)
        unresolved = set(missing)
        fallbacks = {
            int(srid): (wkt or '', proj or '')
            for srid, _, _, wkt, proj in rows
            if srid is not None and int(srid) in unresolved
        }
        return cls(gm, {}, definitions, aliases, fallbacks)

    def destination_srid(self, crs: Any) -> int:
        """Select a unique identifier in the transaction namespace, never an inferred EPSG number."""
        assert self.gm is not None
        if crs in self._reverse:
            return self._reverse[crs]
        # Catalogue identification can match a rounded but non-equivalent CRS.
        candidates = {
            srid
            for srid in self.aliases.get(crs.to_authority(), ())
            if crs.same_as(self[srid], mode='ignore_axis_order')
        }
        if not candidates:
            # Unrestricted identify() may return only the source authority. Ask
            # each namespace actually represented here and verify, never guess.
            for authority in {key[0] for key in self.aliases}:
                for match in crs.identify(authority=authority):
                    for srid in self.aliases.get((authority, match['code']), ()):
                        if crs.same_as(self[srid], mode='ignore_axis_order'):
                            candidates.add(srid)
        for key in self.fallbacks:
            try:
                resolved = self[key]
            except self.gm.CRSError:
                continue
            if crs.same_as(resolved, mode='ignore_axis_order'):
                candidates.add(key)
        if len(candidates) != 1:
            raise errors.EncodingError(
                'no unique database SRID for this coordinate reference system; select a destination with a declared SRID, or bind a SpatialParameter for a scalar value'
            )
        (srid,) = candidates
        self._reverse[crs] = srid
        return srid

    def encode_leaf(
        self, value: object, *, family: str, srid: int | None = None
    ) -> bytes:
        if isinstance(value, (EwkbGeometry, EwkbGeography)):
            return self.exact_bytes(value, family)
        if self.gm is None:
            raise errors.EncodingError(
                'spatial input no longer matches the admitted CRS requirements'
            )
        return self.encode_value(value, family, srid)

    @staticmethod
    def exact_bytes(value: EwkbGeometry | EwkbGeography, family: str) -> bytes:
        expected = EwkbGeography if family == 'geography' else EwkbGeometry
        if type(value) is not expected:
            raise errors.EncodingError(
                'exact carrier belongs to a different PostGIS family'
            )
        return value.ewkb

    def encode_value(
        self, value: object, family: str, srid: int | None = None
    ) -> bytes:
        assert self.gm is not None
        if isinstance(value, SpatialParameter):
            if srid is not None and value.srid != srid:
                raise errors.EncodingError(
                    f'explicit SRID {value.srid} conflicts with destination SRID {srid}'
                )
            srid = value.srid
            value = value.value
        if not isinstance(value, self.gm.Geometry):
            message = f'expected a Gometry {family} value'
            if hint := spatial_binding_hint(value, family):
                message += f'; {hint}'
            raise errors.EncodingError(message)
        model_value = cast('Any', value)
        geography = family == 'geography'
        if model_value.space.model != ('spherical' if geography else 'planar'):
            raise errors.EncodingError(
                f'geometry model does not match PostgreSQL {family}'
            )
        if srid is not None and model_value.crs is None:
            raise errors.EncodingError(
                f'a declared coordinate frame is required for destination SRID {srid}'
            )
        if srid is None and (crs := model_value.crs) is not None:
            srid = self.destination_srid(crs)
        try:
            return model_value.to_wkb(
                srid=srid,
                srids=self,
                convention='postgis_geography' if geography else None,
            )
        except (self.gm.GeometryError, self.gm.GeometryTypeError) as exc:
            raise errors.EncodingError(
                f'cannot encode PostGIS {family}: {exc}'
            ) from exc

    def decoder(
        self, family: str, location: str, exact: bool
    ) -> Callable[[object], object]:
        """Decode one non-NULL EWKB field in its declared SQL family, at any nesting depth."""

        def decode(payload: object) -> object:
            if not isinstance(payload, bytes):
                raise errors.ProtocolError('spatial field was not received as binary')
            if exact:
                try:
                    return (EwkbGeography if family == 'geography' else EwkbGeometry)(
                        payload
                    )
                except ValueError as exc:
                    raise errors.DecodingError(
                        f'invalid PostGIS {family} in {location}: {exc}'
                    ) from exc
            assert self.gm is not None
            try:
                return self.gm.from_wkb(
                    payload,
                    srids=self,
                    convention='postgis_geography' if family == 'geography' else None,
                )
            except (self.gm.GeometryError, self.gm.GeometryTypeError) as exc:
                raise errors.DecodingError(
                    f'cannot decode PostGIS {family} in {location}: {exc}; '
                    "Decoding(geometry='exact') keeps the database's EWKB unchanged"
                ) from exc

        return decode
