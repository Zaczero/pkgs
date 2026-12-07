"""Encode a GeoJSON document for binary destinations."""

from collections.abc import Iterable, Iterator
from io import BytesIO
from typing import Literal, overload

from gometry._lib import (
    Geometry,
    GeometryArray,
    _feature_collection_geojson_frame,
    _feature_collection_geojson_page,
    _geojson_document_bytes,
)
from gometry._types import Feature, Features

# Bound row staging for a resident collection, not the size of one feature.
_RESIDENT_PAGE_ROWS = 256


@overload
def to_geojson(
    values: Geometry | Feature | Features | Iterable[Features],
    *,
    stream: Literal[False] = False,
) -> bytes: ...
@overload
def to_geojson(
    values: Geometry | Feature | Features | Iterable[Features], *, stream: Literal[True]
) -> Iterator[bytes]: ...
@overload
def to_geojson(
    values: Geometry | Feature | Features | Iterable[Features], *, stream: bool
) -> bytes | Iterator[bytes]: ...


def to_geojson(
    values: Geometry | Feature | Features | Iterable[Features], *, stream: bool = False
) -> bytes | Iterator[bytes]:
    """Encode one RFC 7946 document as UTF-8 bytes.

    Parameters
    ----------
    values : Geometry, Feature, Features or iterable of Features
        A single document or ordered pages of one FeatureCollection. Supply
        WGS 84 longitude and latitude with Planar edges; unreferenced input
        is assumed to already use those coordinates. No reprojection occurs.
        Z is preserved where representable, M is rejected and epochs are omitted.
    stream : bool, optional
        Return the complete document by default. When True, yield UTF-8 bytes
        on demand. A geometry or single Feature stays whole. A large Features
        collection is encoded in groups of rows; supplying pages yourself
        gives one data chunk per nonempty page, between the header and footer.
        Chunk boundaries for a single collection are not part of the format.
        The caller owns the source and destination.

    Returns
    -------
    bytes or iterator of bytes
        The same document, delivered all at once or in order. Discard partial
        output if the source or encoder fails before the iterator is exhausted.

    Raises
    ------
    TypeError
        If a page is not a ``Features`` object.
    CRSError
        If a tagged geometry cannot be written in the required WGS 84 frame.
    InvalidGeometryError
        If a geometry contains M ordinates or invalid coordinates.
    GeometryError
        If a feature property or ID cannot be represented in GeoJSON.

    Examples
    --------
    >>> import gometry as gm
    >>> pages = (gm.Features([gm.Point(x, 0)]) for x in (1, 2))
    >>> doc = b''.join(gm.to_geojson(pages, stream=True))
    >>> len(gm.from_geojson(doc, as_features=True))
    2
    """
    if isinstance(values, Geometry | Feature | Features):
        if stream:
            if isinstance(values, Features) and len(values) > _RESIDENT_PAGE_ROWS:
                return _page_chunks(
                    values[start : start + _RESIDENT_PAGE_ROWS]
                    for start in range(0, len(values), _RESIDENT_PAGE_ROWS)
                )
            return _single_chunk(values)
        return _geojson_document_bytes(values)
    if isinstance(values, (GeometryArray, bytes, bytearray, memoryview, str, dict)):
        raise TypeError('expected a geometry, feature, or iterable of Features pages')
    chunks = _page_chunks(values)
    if stream:
        return chunks
    with BytesIO() as output:
        output.writelines(chunks)
        return output.getvalue()


def _single_chunk(value: Geometry | Feature | Features) -> Iterator[bytes]:
    yield _geojson_document_bytes(value)


def _page_chunks(batches: Iterable[Features]) -> Iterator[bytes]:
    prefix, suffix = _feature_collection_geojson_frame()
    yield prefix
    row = 0
    for batch in batches:
        if not isinstance(batch, Features):
            raise TypeError('GeoJSON pages must be Features')
        chunk = _feature_collection_geojson_page(batch, row)
        row += len(batch.geometries)
        # Do not keep a page alive while the upstream iterator fetches the next.
        del batch
        if chunk:
            yield chunk
        del chunk
    yield suffix
