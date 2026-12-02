//! Decode one fully-owned Arrow batch without Python-shaped array objects.
//!
//! Admission in `native.rs` owns every selected buffer before this module is
//! entered. The decoder works only with `NativeNode` accessors; no producer
//! pointers or Python values enter its native operation.

use std::num::NonZeroU32;
use std::sync::Arc;

use super::layout::ArrowFormat;
use super::{NativeArrowBatch, NativeArrowImportError, NativeNode};
use crate::geometry::storage::areal::PolygonRegions;
use crate::geometry::storage::builder::PackedColumnBuilder;
use crate::geometry::storage::{GeometryArrayStorage, PackedStorage, RowSelection};
use crate::geometry::{
    CoordSeq, CoordSeqBuilder, CoordWindow, CoordinateAxes, CsrOffsetBuilder, GeometryKind,
    LineSeq, MColumn, MultiLineString, MultiMember, MultiPolygon, Point, Polygon, Ring, Shape,
    SharedSlice, column_all_finite, storage,
};
use crate::io;
use crate::py::arrow::WkbOffsetWidth;
use crate::py::geoarrow::GeometryEncoding;

/// Native batch payload after Arrow admission. Packed payloads already use
/// canonical columnar storage; mixed payloads are retained only for geometry
/// encodings that the array storage cannot represent without changing their
/// semantics (multipart and WKB rows, or primitive rows that are not packable).
pub(crate) enum NativeDecodedStorage {
    Packed(GeometryArrayStorage),
    Mixed(Vec<Shape>),
}

impl NativeDecodedStorage {
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Packed(storage) => storage.len(),
            Self::Mixed(shapes) => shapes.len(),
        }
    }

    /// Materialize a packed payload only when an explicit mixed fallback is
    /// required. Packed rows are already canonical and normally never take
    /// this route.
    pub(crate) fn into_shapes(self) -> crate::error::Result<Vec<Shape>> {
        match self {
            Self::Mixed(shapes) => Ok(shapes),
            Self::Packed(storage) => {
                let mut shapes = Vec::with_capacity(storage.len());
                for shape in storage.iter_shapes() {
                    shapes.push(shape?.into_owned());
                }
                Ok(shapes)
            },
        }
    }
}

pub(crate) struct NativeDecodedBatch {
    pub(crate) length: usize,
    pub(crate) storage: NativeDecodedStorage,
    /// One entry per present shape, in logical row order.
    pub(crate) srids: Vec<Option<NonZeroU32>>,
    /// Per-present-row nested SRID identifiers when namespace collection was
    /// requested. Empty for ordinary EPSG-only admission.
    pub(crate) namespace_srids: Vec<Option<io::WkbNamespaceSrids>>,
    /// Local logical row indexes whose outer geometry value is null.
    pub(crate) missing: Vec<usize>,
}

type DecodeResult<T> = Result<T, NativeArrowImportError>;

pub(crate) fn decode_batch(
    batch: NativeArrowBatch,
    collect_namespace_srids: bool,
) -> DecodeResult<NativeDecodedBatch> {
    let NativeArrowBatch { node, layout } = batch;
    let decoded = match layout.encoding {
        GeometryEncoding::Point => decode_points(&node)?,
        GeometryEncoding::MultiPoint => decode_multipoints(&node)?,
        GeometryEncoding::LineString => decode_linestrings(&node)?,
        GeometryEncoding::MultiLineString => decode_multilinestrings(&node)?,
        GeometryEncoding::Polygon => decode_polygons(&node)?,
        GeometryEncoding::MultiPolygon => decode_multipolygons(&node)?,
        GeometryEncoding::Wkb => match layout.wkb_offset_width {
            WkbOffsetWidth::View => decode_binary_view_wkb(&node, collect_namespace_srids)?,
            WkbOffsetWidth::Int32 | WkbOffsetWidth::Int64 => {
                decode_offset_wkb(&node, collect_namespace_srids)?
            },
        },
    };
    Ok(decoded)
}

const fn mixed_batch(length: usize, shapes: Vec<Shape>, missing: Vec<usize>) -> NativeDecodedBatch {
    NativeDecodedBatch {
        length,
        storage: NativeDecodedStorage::Mixed(shapes),
        srids: Vec::new(),
        namespace_srids: Vec::new(),
        missing,
    }
}

fn missing_rows(node: &NativeNode) -> Vec<usize> {
    let missing_count = node.missing_count();
    if missing_count == 0 {
        return Vec::new();
    }
    let mut missing = Vec::with_capacity(missing_count);
    for row in 0..node.length {
        if node.missing_at(row) {
            missing.push(row);
        }
    }
    missing
}

fn decode_points(node: &NativeNode) -> DecodeResult<NativeDecodedBatch> {
    let coordinates = NativeCoordinates::new(node)?;
    for row in 0..node.length {
        if node.missing_at(row) {
            continue;
        }
        if !coordinates.point_packable(row, row)? {
            return decode_points_mixed(node, &coordinates);
        }
    }
    let missing = missing_rows(node);
    let coords = if missing.is_empty() {
        Arc::new(coordinates.coords().clone())
    } else {
        let mut builder = CoordSeqBuilder::with_capacity(coordinates.axes(), node.present_count());
        for row in 0..node.length {
            if !node.missing_at(row) {
                builder.push_at(coordinates.coords(), row);
            }
        }
        Arc::new(builder.finish()?)
    };
    Ok(NativeDecodedBatch {
        length: node.length,
        storage: NativeDecodedStorage::Packed(GeometryArrayStorage::Packed(
            PackedStorage::Points {
                coords,
                row_map: RowSelection::Identity,
            },
        )),
        srids: Vec::new(),
        namespace_srids: Vec::new(),
        missing,
    })
}

fn decode_points_mixed(
    node: &NativeNode,
    coordinates: &NativeCoordinates,
) -> DecodeResult<NativeDecodedBatch> {
    let mut shapes = Vec::with_capacity(node.present_count());
    let mut missing = Vec::with_capacity(node.missing_count());
    for row in 0..node.length {
        if node.missing_at(row) {
            missing.push(row);
            continue;
        }
        shapes.push(coordinates.point_shape(row, row)?);
    }
    Ok(mixed_batch(node.length, shapes, missing))
}

fn decode_multipoints(node: &NativeNode) -> DecodeResult<NativeDecodedBatch> {
    decode_coordseq_rows(node, GeometryEncoding::MultiPoint)
}

fn decode_linestrings(node: &NativeNode) -> DecodeResult<NativeDecodedBatch> {
    let values = node
        .child(0)
        .ok_or_else(|| NativeArrowImportError::geoarrow("Arrow geometry list child is missing"))?;
    let coordinates = NativeCoordinates::new(values)?;
    let missing = missing_rows(node);
    let mut total_vertices = 0_usize;
    for row in 0..node.length {
        if node.missing_at(row) {
            continue;
        }
        let range = list_range(node, row)?;
        if range.is_empty() {
            return decode_coordseq_rows(node, GeometryEncoding::LineString);
        }
        if range.len() < 2 {
            // Let the established shape decoder retain the public geometry
            // error for a one-coordinate line rather than turning a
            // structural non-packability decision into a different error.
            return decode_coordseq_rows(node, GeometryEncoding::LineString);
        }
        let _validated_window = coordinates.validated_coord_window(range.start, range.end, row)?;
        total_vertices = total_vertices
            .checked_add(range.len())
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
    }
    if total_vertices > i32::MAX as usize {
        return decode_coordseq_rows(node, GeometryEncoding::LineString);
    }
    let storage = packed_lines_storage(node, &coordinates, &missing, total_vertices)?;
    Ok(NativeDecodedBatch {
        length: node.length,
        storage: NativeDecodedStorage::Packed(storage),
        srids: Vec::new(),
        namespace_srids: Vec::new(),
        missing,
    })
}

fn decode_coordseq_rows(
    node: &NativeNode,
    encoding: GeometryEncoding,
) -> DecodeResult<NativeDecodedBatch> {
    let values = node
        .child(0)
        .ok_or_else(|| NativeArrowImportError::geoarrow("Arrow geometry list child is missing"))?;
    let coordinates = NativeCoordinates::new(values)?;
    let mut shapes = Vec::with_capacity(node.present_count());
    let mut missing = Vec::with_capacity(node.missing_count());
    for row in 0..node.length {
        if node.missing_at(row) {
            missing.push(row);
            continue;
        }
        let range = list_range(node, row)?;
        let coords = coordinates.coordseq(range.start, range.end, row)?;
        let shape = if coords.is_empty() {
            Shape::typed_empty(
                match encoding {
                    GeometryEncoding::MultiPoint => GeometryKind::MultiPoint,
                    GeometryEncoding::LineString => GeometryKind::LineString,
                    GeometryEncoding::Point
                    | GeometryEncoding::MultiLineString
                    | GeometryEncoding::Polygon
                    | GeometryEncoding::MultiPolygon
                    | GeometryEncoding::Wkb => {
                        unreachable!("coordinate sequence decoder only handles two encodings")
                    },
                },
                coordinates.axes(),
            )
        } else {
            match encoding {
                GeometryEncoding::MultiPoint => Shape::multi_point(coords.axes(), coords),
                GeometryEncoding::LineString => Shape::LineString(
                    LineSeq::try_new(coords).map_err(NativeArrowImportError::from)?,
                ),
                GeometryEncoding::Point
                | GeometryEncoding::MultiLineString
                | GeometryEncoding::Polygon
                | GeometryEncoding::MultiPolygon
                | GeometryEncoding::Wkb => {
                    unreachable!("coordinate sequence decoder only handles two encodings")
                },
            }
        };
        shapes.push(shape);
    }
    Ok(NativeDecodedBatch {
        length: node.length,
        storage: NativeDecodedStorage::Mixed(shapes),
        srids: Vec::new(),
        namespace_srids: Vec::new(),
        missing,
    })
}

fn decode_multilinestrings(node: &NativeNode) -> DecodeResult<NativeDecodedBatch> {
    let lines = node.child(0).ok_or_else(|| {
        NativeArrowImportError::geoarrow("Arrow multilinestring child is missing")
    })?;
    let values = lines.child(0).ok_or_else(|| {
        NativeArrowImportError::geoarrow("Arrow line coordinate child is missing")
    })?;
    let coordinates = NativeCoordinates::new(values)?;
    let mut shapes = Vec::with_capacity(node.present_count());
    let mut missing = Vec::with_capacity(node.missing_count());
    for row in 0..node.length {
        if node.missing_at(row) {
            missing.push(row);
            continue;
        }
        let line_range = list_range(node, row)?;
        let mut members = Vec::with_capacity(line_range.len());
        for line_index in line_range {
            if lines.missing_at(line_index) {
                return Err(NativeArrowImportError::geoarrow(format!(
                    "Arrow GeoArrow nested geometry values must not contain nulls; found null at index {line_index}"
                )));
            }
            let vertex_range = list_range(lines, line_index)?;
            if vertex_range.is_empty() {
                members.push(MultiMember::Empty);
            } else {
                let coords = coordinates.coordseq(vertex_range.start, vertex_range.end, row)?;
                members.push(MultiMember::Value(
                    LineSeq::try_new(coords).map_err(NativeArrowImportError::from)?,
                ));
            }
        }
        let shape = if members.is_empty() {
            Shape::typed_empty(GeometryKind::MultiLineString, coordinates.axes())
        } else {
            Shape::MultiLineString(
                MultiLineString::try_new(coordinates.axes(), members)
                    .map_err(NativeArrowImportError::from)?,
            )
        };
        shapes.push(shape);
    }
    Ok(NativeDecodedBatch {
        length: node.length,
        storage: NativeDecodedStorage::Mixed(shapes),
        srids: Vec::new(),
        namespace_srids: Vec::new(),
        missing,
    })
}

fn decode_polygons(node: &NativeNode) -> DecodeResult<NativeDecodedBatch> {
    let rings = node
        .child(0)
        .ok_or_else(|| NativeArrowImportError::geoarrow("Arrow polygon ring child is missing"))?;
    let values = rings.child(0).ok_or_else(|| {
        NativeArrowImportError::geoarrow("Arrow ring coordinate child is missing")
    })?;
    let coordinates = NativeCoordinates::new(values)?;
    let missing = missing_rows(node);
    let mut needs_rebuild = !missing.is_empty();
    let mut total_vertices = 0_usize;
    let mut ring_count = 0_usize;
    for row in 0..node.length {
        if node.missing_at(row) {
            continue;
        }
        let range = list_range(node, row)?;
        if range.is_empty() {
            return decode_polygons_mixed(node);
        }
        for ring_index in range {
            if rings.missing_at(ring_index) {
                return Err(NativeArrowImportError::geoarrow(format!(
                    "Arrow GeoArrow nested geometry values must not contain nulls; found null at index {ring_index}"
                )));
            }
            let vertex_range = list_range(rings, ring_index)?;
            let open = coordinates.ring_admission(vertex_range.clone(), row)?;
            total_vertices = total_vertices
                .checked_add(vertex_range.len())
                .and_then(|total| total.checked_add(usize::from(open)))
                .ok_or(crate::error::ResourceError::SizeOverflow)?;
            ring_count = ring_count
                .checked_add(1)
                .ok_or(crate::error::ResourceError::SizeOverflow)?;
            needs_rebuild |= open;
        }
    }
    // Packed CSR stores both vertex and ring ends as i32.  This is a
    // structural packed-layout limit; preserve the established mixed fallback
    // instead of treating it as an allocation failure.
    if total_vertices > i32::MAX as usize || ring_count > i32::MAX as usize {
        return decode_polygons_mixed(node);
    }
    let storage = packed_polygon_storage(
        node,
        &coordinates,
        &missing,
        needs_rebuild,
        total_vertices,
        ring_count,
    )?;
    Ok(NativeDecodedBatch {
        length: node.length,
        storage: NativeDecodedStorage::Packed(storage),
        srids: Vec::new(),
        namespace_srids: Vec::new(),
        missing,
    })
}

fn decode_polygons_mixed(node: &NativeNode) -> DecodeResult<NativeDecodedBatch> {
    let rings = node
        .child(0)
        .ok_or_else(|| NativeArrowImportError::geoarrow("Arrow polygon ring child is missing"))?;
    let values = rings.child(0).ok_or_else(|| {
        NativeArrowImportError::geoarrow("Arrow ring coordinate child is missing")
    })?;
    let coordinates = NativeCoordinates::new(values)?;
    let mut shapes = Vec::with_capacity(node.present_count());
    let mut missing = Vec::with_capacity(node.missing_count());
    for row in 0..node.length {
        if node.missing_at(row) {
            missing.push(row);
            continue;
        }
        let range = list_range(node, row)?;
        let shape = polygon_shape(&coordinates, rings, range, row)?;
        shapes.push(shape);
    }
    Ok(mixed_batch(node.length, shapes, missing))
}

fn packed_lines_storage(
    node: &NativeNode,
    coordinates: &NativeCoordinates,
    missing: &[usize],
    total_vertices: usize,
) -> DecodeResult<GeometryArrayStorage> {
    if missing.is_empty() {
        let mut offsets = CsrOffsetBuilder::with_capacity(node.length);
        for row in 0..node.length {
            let range = list_range(node, row)?;
            offsets.push_end(range.end, i32::MAX as usize)?;
        }
        return Ok(GeometryArrayStorage::Packed(PackedStorage::Lines {
            coords: Arc::new(coordinates.coords().clone()),
            offsets: offsets.finish(coordinates.coords().len())?,
            row_map: RowSelection::Identity,
        }));
    }

    let mut builder =
        PackedColumnBuilder::like(coordinates.coords(), total_vertices, node.present_count());
    for row in 0..node.length {
        if node.missing_at(row) {
            continue;
        }
        let range = list_range(node, row)?;
        builder.push_window(coordinates.coords(), range)?;
    }
    let (coords, offsets) = builder.finish(total_vertices)?;
    Ok(GeometryArrayStorage::Packed(PackedStorage::Lines {
        coords: Arc::new(coords),
        offsets,
        row_map: RowSelection::Identity,
    }))
}

fn packed_polygon_storage(
    node: &NativeNode,
    coordinates: &NativeCoordinates,
    missing: &[usize],
    needs_rebuild: bool,
    total_vertices: usize,
    ring_count: usize,
) -> DecodeResult<GeometryArrayStorage> {
    let present_rows = node.present_count();
    if missing.is_empty() && !needs_rebuild {
        let mut ring_offsets = CsrOffsetBuilder::with_capacity(ring_count);
        let mut polygon_offsets = CsrOffsetBuilder::with_capacity(present_rows);
        let mut rings = 0_usize;
        for row in 0..node.length {
            let range = list_range(node, row)?;
            for ring_index in range {
                let vertex_range = list_range(
                    node.child(0).expect("polygon ring child was checked"),
                    ring_index,
                )?;
                ring_offsets.push_end(vertex_range.end, i32::MAX as usize)?;
                rings = rings.wrapping_add(1);
            }
            polygon_offsets.push_end(rings, i32::MAX as usize)?;
        }
        return Ok(GeometryArrayStorage::Packed(PackedStorage::Polygons {
            coords: Arc::new(coordinates.coords().clone()),
            ring_offsets: ring_offsets
                .finish(coordinates.coords().len())?
                .cast_level(),
            polygon_offsets: polygon_offsets.finish(rings)?.cast_level(),
            regions: PolygonRegions::Planar,
            row_map: RowSelection::Identity,
        }));
    }

    let rings_node = node
        .child(0)
        .ok_or_else(|| NativeArrowImportError::geoarrow("Arrow polygon ring child is missing"))?;
    let mut builder = CoordSeqBuilder::with_capacity(coordinates.axes(), total_vertices);
    let mut ring_offsets = CsrOffsetBuilder::with_capacity(ring_count);
    let mut polygon_offsets = CsrOffsetBuilder::with_capacity(present_rows);
    let mut rings = 0_usize;
    for row in 0..node.length {
        if node.missing_at(row) {
            continue;
        }
        let range = list_range(node, row)?;
        for ring_index in range {
            let vertex_range = list_range(rings_node, ring_index)?;
            let open = coordinates.ring_admission(vertex_range.clone(), row)?;
            builder.extend_window(coordinates.coords(), vertex_range.clone());
            if open {
                builder.push_at(coordinates.coords(), vertex_range.start);
            }
            ring_offsets.push_end(builder.len(), i32::MAX as usize)?;
            rings = rings.wrapping_add(1);
        }
        polygon_offsets.push_end(rings, i32::MAX as usize)?;
    }
    let coords = builder.finish()?;
    let coord_len = coords.len();
    Ok(GeometryArrayStorage::Packed(PackedStorage::Polygons {
        coords: Arc::new(coords),
        ring_offsets: ring_offsets.finish(coord_len)?.cast_level(),
        polygon_offsets: polygon_offsets.finish(rings)?.cast_level(),
        regions: PolygonRegions::Planar,
        row_map: RowSelection::Identity,
    }))
}

fn decode_multipolygons(node: &NativeNode) -> DecodeResult<NativeDecodedBatch> {
    let polygons = node
        .child(0)
        .ok_or_else(|| NativeArrowImportError::geoarrow("Arrow multipolygon child is missing"))?;
    let rings = polygons
        .child(0)
        .ok_or_else(|| NativeArrowImportError::geoarrow("Arrow polygon ring child is missing"))?;
    let values = rings.child(0).ok_or_else(|| {
        NativeArrowImportError::geoarrow("Arrow ring coordinate child is missing")
    })?;
    let coordinates = NativeCoordinates::new(values)?;
    let mut shapes = Vec::with_capacity(node.present_count());
    let mut missing = Vec::with_capacity(node.missing_count());
    for row in 0..node.length {
        if node.missing_at(row) {
            missing.push(row);
            continue;
        }
        let polygon_range = list_range(node, row)?;
        let mut items = Vec::with_capacity(polygon_range.len());
        for polygon_index in polygon_range {
            if polygons.missing_at(polygon_index) {
                return Err(NativeArrowImportError::geoarrow(format!(
                    "Arrow GeoArrow nested geometry values must not contain nulls; found null at index {polygon_index}"
                )));
            }
            let ring_range = list_range(polygons, polygon_index)?;
            if ring_range.is_empty() {
                items.push(MultiMember::Empty);
                continue;
            }
            for ring_index in ring_range.clone() {
                if rings.missing_at(ring_index) {
                    return Err(NativeArrowImportError::geoarrow(format!(
                        "Arrow GeoArrow nested geometry values must not contain nulls; found null at index {ring_index}"
                    )));
                }
            }
            match polygon_shape(&coordinates, rings, ring_range, row)? {
                Shape::Polygon(polygon) => items.push(MultiMember::Value(polygon)),
                Shape::Empty(GeometryKind::Polygon, _) => items.push(MultiMember::Empty),
                Shape::Point(_)
                | Shape::MultiPoint(_)
                | Shape::LineString(_)
                | Shape::MultiLineString(_)
                | Shape::MultiPolygon(_)
                | Shape::GeometryCollection(_)
                | Shape::Empty(..) => {
                    return Err(NativeArrowImportError::geoarrow(
                        "Arrow multipolygon member decoded as an unexpected shape",
                    ));
                },
                crate::geometry::Shape::Extended(extended) => {
                    return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                        "this operation",
                        extended.kind(),
                    )
                    .into());
                },
            }
        }
        let shape = if items.is_empty() {
            Shape::typed_empty(GeometryKind::MultiPolygon, coordinates.axes())
        } else {
            Shape::MultiPolygon(
                MultiPolygon::try_new(coordinates.axes(), items)
                    .map_err(NativeArrowImportError::from)?,
            )
        };
        shapes.push(shape);
    }
    Ok(NativeDecodedBatch {
        length: node.length,
        storage: NativeDecodedStorage::Mixed(shapes),
        srids: Vec::new(),
        namespace_srids: Vec::new(),
        missing,
    })
}

fn polygon_shape(
    coordinates: &NativeCoordinates,
    rings: &NativeNode,
    range: std::ops::Range<usize>,
    row: usize,
) -> DecodeResult<Shape> {
    if range.is_empty() {
        return Ok(Shape::typed_empty(
            GeometryKind::Polygon,
            coordinates.axes(),
        ));
    }
    let mut shell_and_holes = Vec::with_capacity(range.len());
    for ring_index in range {
        if rings.missing_at(ring_index) {
            return Err(NativeArrowImportError::geoarrow(format!(
                "Arrow GeoArrow nested geometry values must not contain nulls; found null at index {ring_index}"
            )));
        }
        let vertex_range = list_range(rings, ring_index)?;
        let coords = coordinates.coordseq(vertex_range.start, vertex_range.end, row)?;
        let ring = io::admit_closed_ring(coords).map_err(|error| arrow_ring_error(&error))?;
        shell_and_holes.push(ring);
    }
    let mut rings = shell_and_holes.into_iter();
    let shell = rings.next().expect("non-empty polygon range has a shell");
    let mut holes = Vec::with_capacity(rings.len());
    for ring in rings {
        holes.push(ring);
    }
    Ok(Shape::Polygon(Polygon::new(shell, holes)))
}

fn decode_offset_wkb(
    node: &NativeNode,
    collect_namespace_srids: bool,
) -> DecodeResult<NativeDecodedBatch> {
    let data = node
        .bytes_at(2)
        .ok_or_else(|| NativeArrowImportError::geoarrow("Arrow WKB data buffer is missing"))?;
    let mut shapes = Vec::with_capacity(node.present_count());
    let mut srids = Vec::with_capacity(node.present_count());
    let mut namespace_srids = Vec::with_capacity(if collect_namespace_srids {
        node.present_count()
    } else {
        0
    });
    let mut missing = Vec::with_capacity(node.missing_count());
    for row in 0..node.length {
        if node.missing_at(row) {
            missing.push(row);
            continue;
        }
        let start = offset(node, row)?;
        let end = offset(node, row.wrapping_add(1))?;
        let bytes = data.get(start..end).ok_or_else(|| {
            NativeArrowImportError::geoarrow("Arrow WKB offsets are out of bounds")
        })?;
        let parsed = if collect_namespace_srids {
            io::parse_wkb_with_namespace(bytes)
        } else {
            io::parse_wkb(bytes)
        }
        .map_err(NativeArrowImportError::from)?;
        shapes.push(parsed.shape);
        srids.push(parsed.srid);
        if collect_namespace_srids {
            namespace_srids.push(parsed.namespace_srids);
        }
    }
    Ok(NativeDecodedBatch {
        length: node.length,
        storage: NativeDecodedStorage::Mixed(shapes),
        srids,
        namespace_srids,
        missing,
    })
}

fn decode_binary_view_wkb(
    node: &NativeNode,
    collect_namespace_srids: bool,
) -> DecodeResult<NativeDecodedBatch> {
    let views = node
        .bytes_at(1)
        .ok_or_else(|| NativeArrowImportError::geoarrow("Arrow binary-view buffer is missing"))?;
    let mut shapes = Vec::with_capacity(node.present_count());
    let mut srids = Vec::with_capacity(node.present_count());
    let mut namespace_srids = Vec::with_capacity(if collect_namespace_srids {
        node.present_count()
    } else {
        0
    });
    let mut missing = Vec::with_capacity(node.missing_count());
    for row in 0..node.length {
        if node.missing_at(row) {
            missing.push(row);
            continue;
        }
        let start = row.wrapping_mul(16);
        // The Arrow binary-view descriptor is a fixed 16-byte record; taking it
        // as an array lets every field below be a constant read of a known size.
        let view = views
            .get(start..)
            .and_then(<[u8]>::first_chunk::<16>)
            .ok_or_else(|| {
                NativeArrowImportError::geoarrow(
                    "Arrow binary-view buffer is shorter than declared",
                )
            })?;
        let length = i32::from_le_bytes([view[0], view[1], view[2], view[3]]);
        let length = usize::try_from(length).map_err(|_| {
            NativeArrowImportError::geoarrow("Arrow binary-view length is negative")
        })?;
        let bytes = if length <= 12 {
            view.get(4..4_usize.wrapping_add(length)).ok_or_else(|| {
                NativeArrowImportError::geoarrow("Arrow binary-view inline value is truncated")
            })?
        } else {
            let buffer_index = i32::from_le_bytes([view[8], view[9], view[10], view[11]]);
            let buffer_index = usize::try_from(buffer_index).map_err(|_| {
                NativeArrowImportError::geoarrow("Arrow binary-view buffer index is negative")
            })?;
            let byte_offset = i32::from_le_bytes([view[12], view[13], view[14], view[15]]);
            let byte_offset = usize::try_from(byte_offset).map_err(|_| {
                NativeArrowImportError::geoarrow("Arrow binary-view byte offset is negative")
            })?;
            let buffer_slot = buffer_index.checked_add(2).ok_or_else(|| {
                NativeArrowImportError::geoarrow("Arrow binary-view buffer index overflows")
            })?;
            let data = node.bytes_at(buffer_slot).ok_or_else(|| {
                NativeArrowImportError::geoarrow("Arrow binary-view data buffer is missing")
            })?;
            let end = byte_offset.checked_add(length).ok_or_else(|| {
                NativeArrowImportError::geoarrow("Arrow binary-view byte range overflows")
            })?;
            data.get(byte_offset..end).ok_or_else(|| {
                NativeArrowImportError::geoarrow("Arrow binary-view byte range is out of bounds")
            })?
        };
        let parsed = if collect_namespace_srids {
            io::parse_wkb_with_namespace(bytes)
        } else {
            io::parse_wkb(bytes)
        }
        .map_err(NativeArrowImportError::from)?;
        shapes.push(parsed.shape);
        srids.push(parsed.srid);
        if collect_namespace_srids {
            namespace_srids.push(parsed.namespace_srids);
        }
    }
    Ok(NativeDecodedBatch {
        length: node.length,
        storage: NativeDecodedStorage::Mixed(shapes),
        srids,
        namespace_srids,
        missing,
    })
}

fn offset(node: &NativeNode, index: usize) -> DecodeResult<usize> {
    node.offset_at(index).ok_or_else(|| {
        NativeArrowImportError::geoarrow("Arrow offsets buffer is shorter than declared")
    })
}

fn list_range(node: &NativeNode, index: usize) -> DecodeResult<std::ops::Range<usize>> {
    node.list_range(index).ok_or_else(|| {
        NativeArrowImportError::geoarrow("Arrow offsets are malformed or exceed the selected child")
    })
}

type InterleavedColumns = (Vec<f64>, Vec<f64>, Option<Vec<f64>>, Option<Vec<f64>>);

struct NativeCoordinates {
    coords: CoordSeq,
    validity: Option<storage::ValidityMask>,
}

impl NativeCoordinates {
    fn new(node: &NativeNode) -> DecodeResult<Self> {
        match node.format {
            ArrowFormat::Struct => Self::separated(node),
            ArrowFormat::FixedSizeList(size) => Self::interleaved(node, size),
            ArrowFormat::Float64
            | ArrowFormat::Binary
            | ArrowFormat::LargeBinary
            | ArrowFormat::BinaryView
            | ArrowFormat::List
            | ArrowFormat::LargeList => Err(NativeArrowImportError::geoarrow(
                "Arrow geometry coordinates must be a struct or fixed-size list",
            )),
        }
    }

    fn separated(node: &NativeNode) -> DecodeResult<Self> {
        let x_index = node
            .field_names
            .iter()
            .position(|name| name == "x")
            .ok_or_else(|| NativeArrowImportError::geoarrow("Arrow point coordinates require x"))?;
        let y_index = node
            .field_names
            .iter()
            .position(|name| name == "y")
            .ok_or_else(|| NativeArrowImportError::geoarrow("Arrow point coordinates require y"))?;
        let x_node = node.child(x_index).ok_or_else(|| {
            NativeArrowImportError::geoarrow("Arrow x coordinate child is missing")
        })?;
        let y_node = node.child(y_index).ok_or_else(|| {
            NativeArrowImportError::geoarrow("Arrow y coordinate child is missing")
        })?;
        let x = x_node
            .f64_values()
            .ok_or_else(|| NativeArrowImportError::geoarrow("Arrow x values buffer is missing"))?;
        let y = y_node
            .f64_values()
            .ok_or_else(|| NativeArrowImportError::geoarrow("Arrow y values buffer is missing"))?;
        if x.len() != node.length || y.len() != node.length {
            return Err(NativeArrowImportError::geoarrow(
                "Arrow coordinate columns have mismatched lengths",
            ));
        }
        let z_index = node.field_names.iter().position(|name| name == "z");
        let m_index = node.field_names.iter().position(|name| name == "m");
        let z = z_index
            .map(|index| {
                node.child(index)
                    .and_then(NativeNode::f64_values)
                    .ok_or_else(|| {
                        NativeArrowImportError::geoarrow("Arrow z values buffer is missing")
                    })
            })
            .transpose()?;
        let m = m_index
            .map(|index| {
                node.child(index)
                    .and_then(NativeNode::f64_values)
                    .ok_or_else(|| {
                        NativeArrowImportError::geoarrow("Arrow m values buffer is missing")
                    })
            })
            .transpose()?;
        if z.as_ref().is_some_and(|values| values.len() != node.length)
            || m.as_ref().is_some_and(|values| values.len() != node.length)
        {
            return Err(NativeArrowImportError::geoarrow(
                "Arrow coordinate columns have mismatched lengths",
            ));
        }
        let coords = CoordSeq::from_shared_columns(
            SharedSlice::from_arc_vec(Arc::clone(x_node.f64_values().expect("checked above"))),
            SharedSlice::from_arc_vec(Arc::clone(y_node.f64_values().expect("checked above"))),
            z.as_ref()
                .map(|values| SharedSlice::from_arc_vec(Arc::clone(values))),
            m.as_ref()
                .map(|values| MColumn::Shared(SharedSlice::from_arc_vec(Arc::clone(values)))),
        )
        .map_err(NativeArrowImportError::from)?;
        let validity = combined_validity(node.length, |row| {
            node.missing_at(row)
                || x_node.missing_at(row)
                || y_node.missing_at(row)
                || z_index.is_some_and(|index| {
                    node.child(index).is_none_or(|child| child.missing_at(row))
                })
                || m_index.is_some_and(|index| {
                    node.child(index).is_none_or(|child| child.missing_at(row))
                })
        });
        Ok(Self { coords, validity })
    }

    fn deinterleave_interleaved_values<const HAS_Z: bool, const HAS_M: bool>(
        values: &[f64],
        count: usize,
    ) -> InterleavedColumns {
        let mut xs = Vec::with_capacity(count);
        let mut ys = Vec::with_capacity(count);
        let mut zs = HAS_Z.then(|| Vec::with_capacity(count));
        let mut ms = HAS_M.then(|| Vec::with_capacity(count));
        if HAS_Z && HAS_M {
            let (coordinates, _) = values.as_chunks::<4>();
            let (Some(zs), Some(ms)) = (zs.as_mut(), ms.as_mut()) else {
                unreachable!("XYZM coordinates have Z and M columns")
            };
            for [x, y, z, m] in coordinates {
                xs.push(*x);
                ys.push(*y);
                zs.push(*z);
                ms.push(*m);
            }
        } else if HAS_Z {
            let zs = zs.as_mut().expect("XYZ coordinates have a Z column");
            let (coordinates, _) = values.as_chunks::<3>();
            for [x, y, z] in coordinates {
                xs.push(*x);
                ys.push(*y);
                zs.push(*z);
            }
        } else if HAS_M {
            let ms = ms.as_mut().expect("XYM coordinates have an M column");
            let (coordinates, _) = values.as_chunks::<3>();
            for [x, y, m] in coordinates {
                xs.push(*x);
                ys.push(*y);
                ms.push(*m);
            }
        } else {
            let (coordinates, _) = values.as_chunks::<2>();
            for [x, y] in coordinates {
                xs.push(*x);
                ys.push(*y);
            }
        }
        (xs, ys, zs, ms)
    }

    fn interleaved(node: &NativeNode, size: usize) -> DecodeResult<Self> {
        if !(2..=4).contains(&size) {
            return Err(NativeArrowImportError::geoarrow(
                "geoarrow interleaved coordinates require fixed_size_list of length 2, 3, or 4",
            ));
        }
        let values_node = node.child(0).ok_or_else(|| {
            NativeArrowImportError::geoarrow("Arrow interleaved values child is missing")
        })?;
        let values = values_node.f64_values().ok_or_else(|| {
            NativeArrowImportError::geoarrow("Arrow interleaved values buffer is missing")
        })?;
        let expected = node.length.checked_mul(size).ok_or_else(|| {
            NativeArrowImportError::geoarrow("Arrow interleaved coordinate span overflows")
        })?;
        if values.len() != expected {
            return Err(NativeArrowImportError::geoarrow(
                "Arrow interleaved coordinate buffer is shorter than declared",
            ));
        }
        let name = values_node.schema_name.as_str();
        let (has_z, has_m) = match (size, name) {
            (2, _) => (false, false),
            (3, "xym") => (false, true),
            (3, _) => (true, false),
            (4, _) => (true, true),
            _ => unreachable!("size is checked above"),
        };
        let (xs, ys, zs, ms) = crate::geometry::dispatch_axes!((has_z, has_m), HAS_Z, HAS_M, {
            Self::deinterleave_interleaved_values::<HAS_Z, HAS_M>(values, node.length)
        });
        let validity = combined_validity(node.length, |row| {
            node.missing_at(row)
                || (0..size).any(|offset| {
                    values_node.missing_at(row.wrapping_mul(size).wrapping_add(offset))
                })
        });
        let coords = CoordSeq::from_shared_columns(
            SharedSlice::from_vec(xs),
            SharedSlice::from_vec(ys),
            zs.map(SharedSlice::from_vec),
            ms.map(|values| MColumn::Shared(SharedSlice::from_vec(values))),
        )
        .map_err(NativeArrowImportError::from)?;
        Ok(Self { coords, validity })
    }

    const fn axes(&self) -> CoordinateAxes {
        self.coords.axes()
    }

    const fn coords(&self) -> &CoordSeq {
        &self.coords
    }

    fn is_valid(&self, index: usize) -> bool {
        self.validity
            .as_ref()
            .is_none_or(|validity| validity.is_valid(index))
    }

    fn point_shape(&self, index: usize, row: usize) -> DecodeResult<Shape> {
        // This runs once per fallback row; keep admission inline instead of
        // bouncing each Point through the error-bearing `admitted_point` result.
        if index >= self.coords.len() {
            return Err(NativeArrowImportError::geoarrow(
                "Arrow coordinate buffer is shorter than declared array length",
            ));
        }
        if !self.is_valid(index) {
            return Err(NativeArrowImportError::geoarrow(format!(
                "Arrow geometry arrays require non-null geometry values; found null at index {row}"
            )));
        }
        let point = self.coords.point_at(index);
        if Self::empty_point_sentinel(&point) {
            return Ok(Shape::typed_empty(GeometryKind::Point, self.axes()));
        }
        Self::ensure_point_finite(&point)?;
        Ok(Shape::Point(point))
    }

    fn point_packable(&self, index: usize, row: usize) -> DecodeResult<bool> {
        let point = self.admitted_point(index, row)?;
        if Self::empty_point_sentinel(&point) {
            return Ok(false);
        }
        Self::ensure_point_finite(&point)?;
        Ok(true)
    }

    fn admitted_point(&self, index: usize, row: usize) -> DecodeResult<Point> {
        if index >= self.coords.len() {
            return Err(NativeArrowImportError::geoarrow(
                "Arrow coordinate buffer is shorter than declared array length",
            ));
        }
        if !self.is_valid(index) {
            return Err(NativeArrowImportError::geoarrow(format!(
                "Arrow geometry arrays require non-null geometry values; found null at index {row}"
            )));
        }
        Ok(self.coords.point_at(index))
    }

    fn empty_point_sentinel(point: &Point) -> bool {
        point.x.is_nan()
            && point.y.is_nan()
            && point.z().is_none_or(f64::is_nan)
            && point.m().is_none_or(f64::is_nan)
    }

    fn ensure_point_finite(point: &Point) -> DecodeResult<()> {
        let finite = point.x.is_finite()
            && point.y.is_finite()
            && point.z().is_none_or(f64::is_finite)
            && point.m().is_none_or(f64::is_finite);
        if finite {
            Ok(())
        } else {
            Err(NativeArrowImportError::geoarrow(
                "Arrow coordinates must be finite",
            ))
        }
    }

    fn coordseq(&self, start: usize, end: usize, row: usize) -> DecodeResult<CoordSeq> {
        let window = self.validated_coord_window(start, end, row)?;
        Ok(self.coords.view(window))
    }

    fn validated_coord_window(
        &self,
        start: usize,
        end: usize,
        row: usize,
    ) -> DecodeResult<CoordWindow> {
        let window = CoordWindow::checked(start..end, self.coords.len()).map_err(|_| {
            NativeArrowImportError::geoarrow(
                "Arrow coordinate buffer is shorter than declared array length",
            )
        })?;
        for index in window.start()..window.end() {
            if !self.is_valid(index) {
                return Err(NativeArrowImportError::geoarrow(format!(
                    "Arrow geometry arrays require non-null geometry values; found null at index {row}"
                )));
            }
        }
        ensure_range_finite(&self.coords, window)?;
        Ok(window)
    }

    /// Validate one untrusted GeoArrow ring and report whether it needs the
    /// boundary vertex appended by the shared ring-admission policy.
    fn ring_admission(&self, range: std::ops::Range<usize>, row: usize) -> DecodeResult<bool> {
        let coords = self.coordseq(range.start, range.end, row)?;
        Ring::closure_requires_append(&coords).map_err(|error| arrow_ring_error(&error))
    }
}

fn ensure_range_finite(coords: &CoordSeq, window: CoordWindow) -> DecodeResult<()> {
    let start = window.start();
    let end = window.end();
    if column_all_finite(admitted_column_window(coords.xs(), start, end))
        && column_all_finite(admitted_column_window(coords.ys(), start, end))
        && coords
            .zs()
            .is_none_or(|values| column_all_finite(admitted_column_window(values, start, end)))
        && coords
            .ms()
            .is_none_or(|values| column_all_finite(admitted_column_window(values, start, end)))
    {
        Ok(())
    } else {
        Err(NativeArrowImportError::geoarrow(
            "Arrow coordinates must be finite",
        ))
    }
}

fn admitted_column_window(values: &[f64], start: usize, end: usize) -> &[f64] {
    values
        .get(start..end)
        .expect("CoordSeq ordinate columns share their admitted row range")
}

fn arrow_ring_error(error: &crate::error::Error) -> NativeArrowImportError {
    let message = error.to_string();
    if let crate::error::ErrorKind::Geometry(crate::geometry::GeometryErrorKind::RingTooShort(n)) =
        error.kind()
    {
        NativeArrowImportError::geoarrow(format!(
            "Arrow polygon rings require at least three coordinates, got {n}"
        ))
    } else if message.contains("closed on all active ordinates") {
        NativeArrowImportError::geoarrow(
            "Arrow polygon ring must be closed on all active ordinates",
        )
    } else {
        NativeArrowImportError::geoarrow(format!("Arrow polygon ring: {message}"))
    }
}

fn combined_validity(
    length: usize,
    missing: impl Fn(usize) -> bool,
) -> Option<storage::ValidityMask> {
    storage::ValidityMask::from_missing_iter(length, (0..length).map(missing))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::super::buffers::{OwnedBuffer, OwnedBufferSlots};
    use super::super::{NativeArrowBatch, NativeArrowLayout};
    use super::{ArrowFormat, NativeDecodedStorage, NativeNode};
    use crate::geometry::storage;
    use crate::py::arrow::WkbOffsetWidth;
    use crate::py::geoarrow::GeometryEncoding;

    fn f64_leaf(name: &str, values: Vec<f64>) -> NativeNode {
        let length = values.len();
        NativeNode {
            length,
            validity_offset: 0,
            n_buffers: 2,
            format: ArrowFormat::Float64,
            buffers: OwnedBufferSlots::Dense(Arc::new(vec![
                Some(OwnedBuffer::Bytes(Arc::new(Vec::new()))),
                Some(OwnedBuffer::F64(Arc::new(values))),
            ])),
            children: Arc::new(Vec::new()),
            schema_name: Arc::new(name.to_owned()),
            field_names: Arc::new(Vec::new()),
            effective_missing: None,
        }
    }

    fn coordinate_struct(xs: Vec<f64>, ys: Vec<f64>) -> NativeNode {
        assert_eq!(xs.len(), ys.len());
        NativeNode {
            length: xs.len(),
            validity_offset: 0,
            n_buffers: 1,
            format: ArrowFormat::Struct,
            buffers: OwnedBufferSlots::Dense(Arc::new(vec![Some(OwnedBuffer::Bytes(Arc::new(
                Vec::new(),
            )))])),
            children: Arc::new(vec![f64_leaf("x", xs), f64_leaf("y", ys)]),
            schema_name: Arc::new(String::new()),
            field_names: Arc::new(vec![String::from("x"), String::from("y")]),
            effective_missing: None,
        }
    }

    fn list_node(offsets: &[i32], child: NativeNode, missing: Option<Vec<bool>>) -> NativeNode {
        let mut bytes = Vec::new();
        for offset in offsets {
            bytes.extend_from_slice(&offset.to_le_bytes());
        }
        let length = offsets
            .len()
            .checked_sub(1)
            .expect("list offsets include the initial zero");
        NativeNode {
            length,
            validity_offset: 0,
            n_buffers: 2,
            format: ArrowFormat::List,
            buffers: OwnedBufferSlots::Dense(Arc::new(vec![
                Some(OwnedBuffer::Bytes(Arc::new(Vec::new()))),
                Some(OwnedBuffer::Bytes(Arc::new(bytes))),
            ])),
            children: Arc::new(vec![child]),
            schema_name: Arc::new(String::new()),
            field_names: Arc::new(Vec::new()),
            effective_missing: missing
                .and_then(|missing| storage::ValidityMask::from_vec(missing.len(), missing)),
        }
    }

    fn layout(encoding: GeometryEncoding) -> NativeArrowLayout {
        NativeArrowLayout {
            encoding,
            wkb_offset_width: WkbOffsetWidth::Int32,
        }
    }

    #[test]
    fn direct_line_decode_builds_present_only_csr_for_hidden_parent_rows() {
        let coordinates = coordinate_struct(vec![f64::NAN, f64::NAN, 2.0, 3.0, 4.0, 5.0], vec![
            f64::NAN,
            f64::NAN,
            2.0,
            3.0,
            4.0,
            5.0,
        ]);
        let node = list_node(&[0, 2, 4, 6], coordinates, Some(vec![true, false, false]));
        let decoded = NativeArrowBatch {
            node,
            layout: layout(GeometryEncoding::LineString),
        }
        .decode(false)
        .expect("direct linestring decode");
        let NativeDecodedStorage::Packed(storage::GeometryArrayStorage::Packed(
            storage::PackedStorage::Lines {
                coords, offsets, ..
            },
        )) = decoded.storage
        else {
            panic!("uniform linestring input must decode directly to packed storage")
        };
        assert_eq!(decoded.missing, vec![0]);
        assert_eq!(coords.xs(), &[2.0, 3.0, 4.0, 5.0]);
        assert_eq!(offsets.as_slice(), &[0, 2, 4]);
    }

    #[test]
    fn direct_polygon_decode_builds_csr_columns_without_shape_rows() {
        let coordinates =
            coordinate_struct(vec![0.0, 1.0, 1.0, 0.0, 0.0], vec![0.0, 0.0, 1.0, 1.0, 0.0]);
        let rings = list_node(&[0, 5], coordinates, None);
        let node = list_node(&[0, 1], rings, None);
        let decoded = NativeArrowBatch {
            node,
            layout: layout(GeometryEncoding::Polygon),
        }
        .decode(false)
        .expect("direct polygon decode");
        let NativeDecodedStorage::Packed(storage::GeometryArrayStorage::Packed(
            storage::PackedStorage::Polygons {
                coords,
                ring_offsets,
                polygon_offsets,
                ..
            },
        )) = decoded.storage
        else {
            panic!("uniform polygon input must decode directly to packed storage")
        };
        assert!(decoded.missing.is_empty());
        assert_eq!(coords.xs(), &[0.0, 1.0, 1.0, 0.0, 0.0]);
        assert_eq!(ring_offsets.as_slice(), &[0, 5]);
        assert_eq!(polygon_offsets.as_slice(), &[0, 1]);
    }
}
