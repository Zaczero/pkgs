"""Explicit database SRID selection for a computational spatial parameter."""

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from gometry import Geometry


@dataclass(frozen=True, slots=True)
class SpatialParameter:
    """Bind a gometry value with an explicit SRID from the destination database.

    Use it when more than one SRID in the database's `spatial_ref_sys`
    defines the value's CRS, or to state the destination SRID explicitly. The
    SQL parameter type selects `geometry` or `geography`. Gres checks that
    the value's CRS matches that SRID's definition and that its model matches
    the family; it never transforms coordinates. A typed destination column
    with a different SRID rejects the value.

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
