"""Interpret spatial extension schemas with the same Gometry reader used for the actual values."""

from __future__ import annotations

import struct
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from types import ModuleType

    from arro3.core import Field

    from gres import errors
    from gres._postgis import SpatialPlan

EXTENSION = b'ARROW:extension:name'
FAMILY = b'gres.postgis'
WKB = b'geoarrow.wkb'
# PostGIS geometry type codes that have a native GeoArrow layout.
_NATIVE_KINDS = frozenset(range(1, 7))
# PostGIS geography without an explicit SRID is WGS 84 (EPSG:4326).
_GEOGRAPHY_SRID = 4326


def spatial_field(field: Field) -> bool:
    return field.metadata.get(EXTENSION, b'').startswith(b'geoarrow.')


def column_field(
    gm: ModuleType,
    srids: SpatialPlan,
    name: str,
    family: str,
    modifier: int,
    srid: int,
    *,
    nullable: bool,
) -> Field:
    """The GeoArrow field a PostGIS column exports by default.

    The PostGIS type modifier fixes the geometry kind and dimensions: a single kind such as
    `geometry(Point,4326)` uses its native GeoArrow layout, any other column `geoarrow.wkb`.
    Read Gometry's schema capsule without materializing an Arrow array, so the layout,
    CRS and edges match the values Gometry exports.
    """
    from arro3.core import Array, DataType, Field

    kind, z, m = typmod_shape(modifier)
    native = kind in _NATIVE_KINDS
    if family == 'geography' and not srid:
        srid = _GEOGRAPHY_SRID
    # An empty GeometryCollection selects WKB under automatic schema export.
    template = _empty_ewkb(kind if native else 7, z and native, m and native, srid)
    values = gm.from_wkb(
        Array([template], type=DataType.binary()),
        srids=srids,
        convention='postgis_geography' if family == 'geography' else None,
    )
    exported = Field.from_arrow(values)
    metadata = exported.metadata
    # Keep the empty marker previously supplied by PyArrow for an unframed field.
    metadata.setdefault(b'ARROW:extension:metadata', b'')
    return Field(name, exported.type, nullable=nullable, metadata=metadata)


def typmod_shape(modifier: int) -> tuple[int, bool, bool]:
    """PostGIS TYPMOD_GET_TYPE, TYPMOD_GET_Z and TYPMOD_GET_M; kind 0 is any geometry."""
    if modifier < 0:
        return 0, False, False
    return (modifier >> 2) & 0x3F, bool(modifier & 2), bool(modifier & 1)


def ewkb_srid(value: bytes) -> int:
    """The SRID in an EWKB header, or 0 when the value carries none."""
    order = '<' if value[0] == 1 else '>'
    (code,) = struct.unpack_from(f'{order}I', value, 1)
    return struct.unpack_from(f'{order}i', value, 5)[0] if code & 0x2000_0000 else 0


def _empty_ewkb(kind: int, z: bool, m: bool, srid: int) -> bytes:
    code = kind | (0x8000_0000 if z else 0) | (0x4000_0000 if m else 0)
    header = struct.pack('<BI', 1, code | (0x2000_0000 if srid else 0))
    if srid:
        header += struct.pack('<i', srid)
    # An empty point stores NaN coordinates; every other kind stores zero parts.
    if kind == 1:
        dimensions = 2 + z + m
        return header + struct.pack(f'<{dimensions}d', *[float('nan')] * dimensions)
    return header + struct.pack('<I', 0)


def declared(gm: ModuleType, field: Field, family: str, failure: type[errors.Error]):
    from arro3.core import Schema

    if FAMILY in field.metadata:
        raise failure(
            f'GeoArrow field {field.name!r} also declares a PostGIS transport family'
        )
    try:
        empty = gm.from_arrow(Schema([field]).empty_table().column(0))
    except (gm.GeometryError, ValueError, TypeError) as exc:
        raise failure(f'invalid GeoArrow field {field.name!r}: {exc}') from exc
    model = 'spherical' if family == 'geography' else 'planar'
    if empty.space.model != model:
        raise failure(f'PostGIS {family} requires {model} GeoArrow edges')
    return empty
