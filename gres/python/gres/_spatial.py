"""Explicit database SRID selection for a computational spatial parameter."""

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from gometry import Geometry


@dataclass(frozen=True, slots=True)
class SpatialParameter:
    """Bind a gometry value with an explicit SRID from the destination database.

    Use this to disambiguate multiple SRIDs for the same CRS. Gres checks
    the CRS against `spatial_ref_sys` and the model against the SQL parameter
    type (`geometry` or `geography`). It never transforms coordinates.
    A destination column with a different declared SRID rejects the value.

    Args:
        value: A gometry geometry with a declared CRS.
        srid: A positive SRID from the destination database's
            `spatial_ref_sys`. Not necessarily an EPSG code.

    Raises:
        ValueError: `srid` is not a positive PostgreSQL `int4`.
    """

    value: 'Geometry'
    srid: int

    def __post_init__(self) -> None:
        if type(self.srid) is not int or not 0 < self.srid <= 2**31 - 1:
            raise ValueError(
                'srid must be a positive PostgreSQL int4 catalog identifier'
            )
