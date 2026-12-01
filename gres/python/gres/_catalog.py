"""Resolve the identities and input capabilities needed by one PostgreSQL description."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from gres._lib import Entry, SessionHandle


async def describe_types(backend: SessionHandle, oids: list[int]) -> dict[int, Entry]:
    """Read the qualified identities and I/O capabilities for selected type OIDs."""
    return {e.oid: e for e in await backend.describe_types(oids)}


def spatial_types(catalog: dict[int, Entry]) -> tuple[dict[int, str], str | None]:
    """An installed PostGIS extension has one namespace, even for a mixed projection."""
    families: dict[int, str] = {}
    namespace = None
    for oid, entry in catalog.items():
        if (spatial := entry.spatial_type) is not None:
            namespace, family = spatial
            families[oid] = family
    return families, namespace
