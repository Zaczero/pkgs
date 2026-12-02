"""Polars binary-Series conversion backed by batched (E)WKB."""

from __future__ import annotations

from collections.abc import Mapping  # ruff: ignore[typing-only-standard-library-import] - required by annotations
from typing import TYPE_CHECKING, Any, Literal, overload

from gometry._lib import Geometry, GeometryArray, Space, from_wkb
from gometry._optional import missing_optional_dependency
from gometry._types import (  # ruff: ignore[typing-only-first-party-import] - required by annotations
    CrsInput,
    _EpochInput,
)

_POLARS_INSTALL = "install the 'gometry[polars]' extra"


def _polars() -> Any:
    try:
        import polars as pl
    except ModuleNotFoundError as error:
        raise missing_optional_dependency(
            error, 'polars', f'polars interop requires polars; {_POLARS_INSTALL}'
        ) from error
    return pl


if TYPE_CHECKING:
    import polars as pl


def to_polars(
    values: GeometryArray[Geometry | None],
    *,
    name: str = 'geometry',
    srids: Mapping[int, CrsInput] | None = None,
) -> pl.Series:
    """Encode a ``GeometryArray`` as a polars binary (EWKB) Series.

    Encodable EPSG and PostGIS wire-alias identifiers are embedded; other CRSs,
    coordinate epochs and curve models are not stored. Supply a complete Space
    to ``from_polars`` to restore omitted interpretation.

    Parameters
    ----------
    values : GeometryArray
        Geometries to encode.
    name : str, default 'geometry'
        Series name.
    srids : Mapping[int, CRS-like], optional
        Validate any emitted nonzero SRID in this destination namespace.
        A supplied mapping is exclusive; a missing identifier or CRS mismatch
        fails rather than falling back to EPSG or dropping the identifier.

    Returns
    -------
    polars.Series
        Binary WKB/EWKB storage.

    Raises
    ------
    ModuleNotFoundError
        If polars is not installed.
    GeometryError
        If a selected region has no WKB representation.
    CRSError
        If ``srids`` does not resolve the emitted SRID or cannot be checked
        against a CRS-free array.
    CRSMismatchError
        If the mapped destination CRS differs from the array CRS.
    TypeError
        If ``srids`` is not a mapping from integer identifiers to CRS values.
    ValueError
        If ``srids`` contains the unspecified identifier zero.
    OverflowError
        If an ``srids`` key is outside the unsigned 32-bit wire range.
    """
    pl = _polars()
    storage = values.to_wkb(srid=values._wire_srid(), srids=srids)
    return pl.Series(name, storage, dtype=pl.Binary)


@overload
def from_polars(
    series: pl.Series,
    *,
    crs: CrsInput | None = None,
    srids: Mapping[int, CrsInput] | None = None,
    epoch: _EpochInput | None = None,
    model: Literal['planar', 'chart', 'spherical'] | None = None,
    space: None = None,
    convention: Literal['left', 'smaller', 'postgis_geography'] | None = None,
) -> GeometryArray[Geometry | None]: ...


@overload
def from_polars(
    series: pl.Series,
    *,
    space: Space,
    crs: None = None,
    srids: Mapping[int, CrsInput] | None = None,
    epoch: None = None,
    model: None = None,
    convention: Literal['left', 'smaller', 'postgis_geography'] | None = None,
) -> GeometryArray[Geometry | None]: ...


def from_polars(
    series: pl.Series,
    *,
    crs: CrsInput | None = None,
    srids: Mapping[int, CrsInput] | None = None,
    epoch: _EpochInput | None = None,
    model: Literal['planar', 'chart', 'spherical'] | None = None,
    space: Space | None = None,
    convention: Literal['left', 'smaller', 'postgis_geography'] | None = None,
) -> GeometryArray[Geometry | None]:
    """Decode a WKB/EWKB polars Series into a ``GeometryArray``.

    Parameters
    ----------
    series : polars.Series
        Binary WKB/EWKB storage (see `to_polars`).
    crs : str, int, or CRS input, optional
        Restore CRS metadata when the binary values do not embed an EPSG SRID.
        If EWKB does carry an SRID, this value must agree with it.
    srids : Mapping[int, CRS-like], optional
        Resolve nonzero EWKB SRIDs through this source-local namespace. A
        supplied mapping disables EPSG fallback.
    epoch : numeric scalar or 0-D numeric array, optional
        Restore coordinate epoch metadata. The CRS must admit geometry epochs
        under gometry's frame policy.
    model : {"planar", "chart", "spherical"}, optional
        Curve model for the decoded coordinates. Omission uses a declared
        model, an applicable ``convention``, or Planar.
    space : Space, optional
        Complete interpretation. It cannot be combined with separate non-None
        ``crs``, ``epoch``, or ``model`` values.
    convention : {"left", "smaller", "postgis_geography"}, optional
        Interpret geographic WKB polygon rings using the selected source
        convention.

    Returns
    -------
    GeometryArray
        Decoded geometries with the embedded or explicitly supplied frame.

    Raises
    ------
    ModuleNotFoundError
        If polars is not installed.
    TypeError
        If ``series`` is not a Polars binary Series.
    ParseError
        If any WKB/EWKB payload is malformed.
    CRSError
        If the CRS or source SRID cannot be resolved, metadata conflicts, or the
        CRS does not admit coordinate epochs.
    GeometryError
        If the epoch or geometry is invalid, or the selected ring convention
        cannot represent the shape.
    """
    _polars()
    if space is None:
        result = from_wkb(
            series,
            crs=crs,
            srids=srids,
            epoch=epoch,
            model=model,
            space=None,
            convention=convention,
        )
    else:
        if crs is not None or epoch is not None or model is not None:
            raise TypeError(
                'space cannot be combined with non-None crs, epoch, or model arguments'
            )
        result = from_wkb(
            series,
            srids=srids,
            space=space,
            convention=convention,
        )
    if not isinstance(result, GeometryArray):
        raise TypeError('expected a Polars binary Series, got scalar WKB')
    return result
