//! One-pass native row publication for bulk geometry construction.

use std::sync::Arc;

use crate::array::{
    ComputedCaches, CoordSeq, CoordinateAxes, GeometryKind, PolygonLevel, PyGeometryArray,
    RingLevel, Shape, Space, StorageLayout,
};
use crate::geometry::storage::admission::{CheckedRingWindow, polygon_pack_axes};
use crate::geometry::storage::areal::{PolygonRegionRow, PolygonRegions, PolygonRegionsBuilder};
use crate::geometry::storage::{
    GeometryArrayStorage, PackedRow, PackedStorage, RowSelectionRef, ShapeRow, ValidityBuilder,
    ValidityMask, admit_packed_total, csr_value_window,
};
use crate::geometry::{
    CoordWindow, CsrOffsetBuilder, CsrOffsetColumn, CsrOffsetWindow, GeometryErrorKind, LineSeq,
    Polygon, ShapeCountQuery, storage,
};

#[cfg(test)]
std::thread_local! {
    static STREAM_ROW_ADVANCES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static STREAM_BULK_EXTENSIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static STREAM_BULK_ROWS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn reset_stream_row_advances() {
    STREAM_ROW_ADVANCES.with(|count| count.set(0));
}

#[cfg(test)]
pub(crate) fn stream_row_advances() -> usize {
    STREAM_ROW_ADVANCES.with(std::cell::Cell::get)
}

#[cfg(test)]
pub(crate) fn reset_stream_bulk_extensions() {
    STREAM_BULK_EXTENSIONS.with(|count| count.set(0));
    STREAM_BULK_ROWS.with(|count| count.set(0));
}

#[cfg(test)]
pub(crate) fn stream_bulk_extensions() -> usize {
    STREAM_BULK_EXTENSIONS.with(std::cell::Cell::get)
}

#[cfg(test)]
pub(crate) fn stream_bulk_rows() -> usize {
    STREAM_BULK_ROWS.with(std::cell::Cell::get)
}

#[cfg(test)]
fn record_stream_row_advance() {
    STREAM_ROW_ADVANCES.with(|count| count.set(count.get().saturating_add(1)));
}

#[cfg(test)]
fn record_stream_bulk_extension(rows: usize) {
    STREAM_BULK_EXTENSIONS.with(|count| count.set(count.get().saturating_add(1)));
    STREAM_BULK_ROWS.with(|count| count.set(count.get().saturating_add(rows)));
}

/// Streaming row accumulator for parse-time bulk imports and native array
/// materialization.
///
/// The accumulator owns logical row advancement, validity, homogeneous kind
/// and axes. Present primitive rows append their immutable coordinate spans
/// directly; only an admitted kind/axes mismatch enters the explicit mixed
/// fallback. A finish publishes the native storage and validity together, so
/// nullable rows are not staged and compacted a second time.
pub(crate) struct StreamingShapes {
    state: StreamingState,
    validity: ValidityBuilder,
    coordinate_capacity: usize,
    row_capacity: usize,
    ring_capacity: usize,
}

enum StreamingState {
    Empty,
    Points(crate::geometry::CoordSeqBuilder),
    Lines(StreamingLines),
    Polygons(StreamingPolygons),
    /// Present rows only. Missingness remains in `validity` and is scattered
    /// exactly once at publication.
    Shapes(Vec<Shape>),
}

pub(crate) struct StreamingLines {
    coords: crate::geometry::CoordSeqBuilder,
    offsets: CsrOffsetBuilder,
}

pub(crate) struct StreamingPolygons {
    regions: PolygonRegionsBuilder,
    coords: crate::geometry::CoordSeqBuilder,
    ring_offsets: CsrOffsetBuilder,
    polygon_offsets: CsrOffsetBuilder,
}

#[derive(Clone, Copy)]
enum RowKind {
    Point(CoordinateAxes),
    Line(CoordinateAxes),
    Polygon(CoordinateAxes),
}

impl StreamingShapes {
    #[cfg(test)]
    pub(crate) const fn new() -> Self {
        Self {
            state: StreamingState::Empty,
            validity: ValidityBuilder::new(),
            coordinate_capacity: 0,
            row_capacity: 0,
            ring_capacity: 0,
        }
    }

    /// Supply exact selected-payload hints when a caller already owns them.
    /// Hints only affect the first native reservation; no hint controls
    /// validity or logical length.
    pub(crate) fn with_capacity(coordinate_capacity: usize, row_capacity: usize) -> Self {
        Self::with_capacity_and_rings(coordinate_capacity, row_capacity, row_capacity)
    }

    /// Supply separate exact selected-payload hints for polygon rings.
    pub(crate) fn with_capacity_and_rings(
        coordinate_capacity: usize,
        row_capacity: usize,
        ring_capacity: usize,
    ) -> Self {
        Self {
            state: StreamingState::Empty,
            validity: ValidityBuilder::with_capacity(row_capacity),
            coordinate_capacity: coordinate_capacity.min(i32::MAX as usize),
            row_capacity,
            ring_capacity: ring_capacity.min(i32::MAX as usize),
        }
    }

    /// Append one parsed shape, retaining coordinate and CSR admission errors.
    pub(crate) fn try_push(&mut self, shape: Shape) -> crate::error::Result<()> {
        if self.try_push_shape_native(&shape)? {
            self.validity.push(true);
            #[cfg(test)]
            record_stream_row_advance();
            return Ok(());
        }
        self.try_demote()?.push(shape);
        self.validity.push(true);
        #[cfg(test)]
        record_stream_row_advance();
        Ok(())
    }

    pub(crate) fn try_push_shape_ref(&mut self, shape: &Shape) -> crate::error::Result<()> {
        if self.try_push_shape_native(shape)? {
            self.validity.push(true);
            #[cfg(test)]
            record_stream_row_advance();
            return Ok(());
        }
        self.try_demote()?.push(shape.clone());
        self.validity.push(true);
        #[cfg(test)]
        record_stream_row_advance();
        Ok(())
    }

    /// Append an already-resolved native row. Packed lines and polygons stay
    /// as borrowed coordinate/CSR spans; only the explicit mixed fallback
    /// materializes a `Shape`.
    pub(crate) fn try_push_row(&mut self, row: Option<ShapeRow<'_>>) -> crate::error::Result<()> {
        let Some(row) = row else {
            return self.try_push_missing();
        };
        if self.try_push_row_native(row)? {
            self.validity.push(true);
            #[cfg(test)]
            record_stream_row_advance();
            return Ok(());
        }
        let shapes = self.try_demote()?;
        let shape = row.with_shape(Clone::clone)?;
        shapes.push(shape);
        self.validity.push(true);
        #[cfg(test)]
        record_stream_row_advance();
        Ok(())
    }

    /// Append logical shape outputs and their validity in one publication pass.
    pub(crate) fn try_extend_shapes(
        &mut self,
        shapes: Vec<Shape>,
        missing: Option<&ValidityMask>,
    ) -> crate::error::Result<()> {
        if let Some(mask) = missing {
            if mask.len() != shapes.len() {
                return Err(GeometryErrorKind::message(
                    "logical nullable payload length must match the missing mask",
                ));
            }
            for (row, shape) in shapes.into_iter().enumerate() {
                if mask.is_missing(row) {
                    self.try_push_missing()?;
                } else {
                    self.try_push(shape)?;
                }
            }
        } else {
            for shape in shapes {
                self.try_push(shape)?;
            }
        }
        Ok(())
    }

    /// Append a missing logical row. Point payload stays present-only; line
    /// and polygon CSR state receives a zero-width logical window.
    pub(crate) fn try_push_missing(&mut self) -> crate::error::Result<()> {
        match &mut self.state {
            StreamingState::Empty | StreamingState::Points(_) | StreamingState::Shapes(_) => {},
            StreamingState::Lines(builder) => builder.try_push_missing()?,
            StreamingState::Polygons(builder) => builder.try_push_missing()?,
        }
        self.validity.push(false);
        #[cfg(test)]
        record_stream_row_advance();
        Ok(())
    }

    /// Append a dense packed array whose selected rows occupy one contiguous
    /// physical range. Gathered, nullable, mixed, and incompatible sources
    /// decline without touching the destination so callers can use the normal
    /// logical-row fallback.
    pub(crate) fn try_extend_array(
        &mut self,
        array: &PyGeometryArray,
    ) -> crate::error::Result<bool> {
        if array.missing().is_some() {
            return Ok(false);
        }
        match array.storage() {
            GeometryArrayStorage::Packed(PackedStorage::Points { coords, row_map }) => {
                let Some(rows) = contiguous_rows(row_map.as_deref(), coords.len()) else {
                    return Ok(false);
                };
                if rows.is_empty() {
                    return Ok(true);
                }
                let count = rows.len();
                let axes = coords.axes();
                if !self.admit_kind(RowKind::Point(axes)) {
                    return Ok(false);
                }
                let existing = match &self.state {
                    StreamingState::Points(builder) => builder.len(),
                    StreamingState::Empty
                    | StreamingState::Lines(_)
                    | StreamingState::Polygons(_)
                    | StreamingState::Shapes(_) => 0,
                };
                admit_packed_total(existing, count)?;
                if let StreamingState::Points(builder) = &mut self.state {
                    builder.extend_window(coords, rows.clone());
                } else {
                    let mut builder = crate::geometry::CoordSeqBuilder::with_capacity(
                        axes,
                        self.coordinate_capacity,
                    );
                    builder.extend_window(coords, rows.clone());
                    self.state = StreamingState::Points(builder);
                }
                self.validity.extend_present(rows.len());
                #[cfg(test)]
                record_stream_bulk_extension(rows.len());
                Ok(true)
            },
            GeometryArrayStorage::Packed(PackedStorage::Lines {
                coords,
                offsets,
                row_map,
            }) => {
                let Some(rows) =
                    contiguous_rows(row_map.as_deref(), offsets.len().saturating_sub(1))
                else {
                    return Ok(false);
                };
                if rows.is_empty() {
                    return Ok(true);
                }
                let axes = coords.axes();
                if !self.admit_kind(RowKind::Line(axes)) {
                    return Ok(false);
                }
                let window: CsrOffsetWindow<'_, ()> = offsets.window(rows.clone())?;
                if let StreamingState::Lines(builder) = &mut self.state {
                    builder.try_extend_window(coords, window)?;
                } else {
                    let mut builder = StreamingLines::try_new(
                        axes,
                        self.coordinate_capacity,
                        self.row_capacity,
                        self.validity.len(),
                    )?;
                    builder.try_extend_window(coords, window)?;
                    self.state = StreamingState::Lines(builder);
                }
                self.validity.extend_present(rows.len());
                #[cfg(test)]
                record_stream_bulk_extension(rows.len());
                Ok(true)
            },
            GeometryArrayStorage::Packed(PackedStorage::Polygons {
                coords,
                ring_offsets,
                polygon_offsets,
                regions,
                row_map,
            }) => {
                let Some(rows) =
                    contiguous_rows(row_map.as_deref(), polygon_offsets.len().saturating_sub(1))
                else {
                    return Ok(false);
                };
                if rows.is_empty() {
                    return Ok(true);
                }
                let axes = coords.axes();
                if !self.admit_kind(RowKind::Polygon(axes)) {
                    return Ok(false);
                }
                let polygon_window: CsrOffsetWindow<'_, PolygonLevel> =
                    polygon_offsets.window(rows.clone())?;
                if let StreamingState::Polygons(builder) = &self.state
                    && !builder.regions.accepts_window(regions, polygon_window)
                {
                    return Ok(false);
                }
                let ring_window: CsrOffsetWindow<'_, RingLevel> =
                    ring_offsets.window(polygon_window.values())?;
                if let StreamingState::Polygons(builder) = &mut self.state {
                    builder.try_extend_windows(coords, ring_window, polygon_window, regions)?;
                } else {
                    let mut builder = StreamingPolygons::try_new(
                        axes,
                        self.coordinate_capacity,
                        self.row_capacity,
                        self.ring_capacity,
                        self.validity.len(),
                    )?;
                    builder.try_extend_windows(coords, ring_window, polygon_window, regions)?;
                    self.state = StreamingState::Polygons(builder);
                }
                self.validity.extend_present(rows.len());
                #[cfg(test)]
                record_stream_bulk_extension(rows.len());
                Ok(true)
            },
            GeometryArrayStorage::Mixed(_) => Ok(false),
        }
    }

    fn try_push_shape_native(&mut self, shape: &Shape) -> crate::error::Result<bool> {
        match shape {
            Shape::Point(point) => self.push_point_native(*point),
            Shape::LineString(line) => self.try_push_line_native(line),
            Shape::Polygon(polygon) if polygon_pack_axes(polygon).is_some() => {
                self.try_push_polygon_native(polygon)
            },
            Shape::MultiPoint(_)
            | Shape::MultiLineString(_)
            | Shape::MultiPolygon(_)
            | Shape::GeometryCollection(_)
            | Shape::Empty(..)
            | Shape::Polygon(_)
            | Shape::Extended(_) => Ok(false),
        }
    }

    fn try_push_row_native(&mut self, row: ShapeRow<'_>) -> crate::error::Result<bool> {
        match row {
            ShapeRow::Point(point) => self.push_point_native(point),
            ShapeRow::Packed(PackedRow::Lines {
                coords,
                vertices_start,
                vertices_end,
                ..
            }) => self.try_push_line_span_native(coords, vertices_start..vertices_end),
            ShapeRow::Packed(PackedRow::Polygons {
                coords,
                ring_offsets,
                rings_start,
                rings_end,
                region,
                ..
            }) => self.try_push_polygon_spans_native(
                coords,
                ring_offsets.as_slice(),
                rings_start..rings_end,
                region,
            ),
            ShapeRow::Packed(_) => Ok(false),
            ShapeRow::Handle(handle) => self.try_push_shape_native(handle.shape()),
            ShapeRow::Shape(shape) => self.try_push_shape_native(shape),
        }
    }

    fn push_point_native(&mut self, point: crate::geometry::Point) -> crate::error::Result<bool> {
        let axes = CoordinateAxes::from_point(point);
        if matches!(self.state, StreamingState::Shapes(_)) || !self.admit_kind(RowKind::Point(axes))
        {
            return Ok(false);
        }
        if let StreamingState::Points(builder) = &mut self.state {
            admit_packed_total(builder.len(), 1)?;
            builder.push(point);
        } else {
            let mut builder =
                crate::geometry::CoordSeqBuilder::with_capacity(axes, self.coordinate_capacity);
            builder.push(point);
            self.state = StreamingState::Points(builder);
        }
        Ok(true)
    }

    fn try_push_line_native(&mut self, line: &LineSeq) -> crate::error::Result<bool> {
        self.try_push_line_span_native(line.as_coords(), 0..line.len())
    }

    fn try_push_line_span_native(
        &mut self,
        coords: &CoordSeq,
        window: std::ops::Range<usize>,
    ) -> crate::error::Result<bool> {
        let axes = coords.axes();
        if matches!(self.state, StreamingState::Shapes(_)) || !self.admit_kind(RowKind::Line(axes))
        {
            return Ok(false);
        }
        if let StreamingState::Lines(builder) = &mut self.state {
            builder.try_push_span(coords, window)?;
        } else {
            let mut builder = StreamingLines::try_new(
                axes,
                self.coordinate_capacity,
                self.row_capacity,
                self.validity.len(),
            )?;
            builder.try_push_span(coords, window)?;
            self.state = StreamingState::Lines(builder);
        }
        Ok(true)
    }

    fn try_push_polygon_native(&mut self, polygon: &Polygon) -> crate::error::Result<bool> {
        let axes = polygon_pack_axes(polygon).expect("polygon admission checked");
        if matches!(self.state, StreamingState::Shapes(_))
            || !self.admit_kind(RowKind::Polygon(axes))
        {
            return Ok(false);
        }
        if let StreamingState::Polygons(builder) = &mut self.state {
            if !builder.regions.accepts_polygon(polygon) {
                return Ok(false);
            }
            builder.try_push(polygon)?;
        } else {
            let polygon_capacity = ShapeCountQuery::default()
                .polygon_coordinates(polygon)
                .ok()
                .filter(|&capacity| i32::try_from(capacity).is_ok());
            let mut builder = StreamingPolygons::try_new(
                axes,
                self.coordinate_capacity,
                self.row_capacity,
                self.ring_capacity,
                self.validity.len(),
            )?;
            if let Some(capacity) = polygon_capacity {
                builder.coords.reserve(capacity);
            }
            builder.try_push(polygon)?;
            self.state = StreamingState::Polygons(builder);
        }
        Ok(true)
    }

    fn try_push_polygon_spans_native(
        &mut self,
        coords: &CoordSeq,
        ring_offsets: &[i32],
        rings: std::ops::Range<usize>,
        region: PolygonRegionRow<'_>,
    ) -> crate::error::Result<bool> {
        if rings.clone().any(|ring| {
            let &[start, end] = ring_offsets
                .get(ring..)
                .and_then(|offsets| offsets.first_chunk::<2>())
                .expect("polygon ring range is bounded by its admitted offsets");
            let start = start as usize;
            let end = end as usize;
            CheckedRingWindow::checked(coords, start..end).is_err()
        }) {
            return Ok(false);
        }
        let axes = coords.axes();
        if matches!(self.state, StreamingState::Shapes(_))
            || !self.admit_kind(RowKind::Polygon(axes))
        {
            return Ok(false);
        }
        if let StreamingState::Polygons(builder) = &mut self.state {
            if !builder.regions.accepts(region) {
                return Ok(false);
            }
            builder.try_push_spans(coords, ring_offsets, rings, region)?;
        } else {
            let mut builder = StreamingPolygons::try_new(
                axes,
                self.coordinate_capacity,
                self.row_capacity,
                self.ring_capacity,
                self.validity.len(),
            )?;
            builder.try_push_spans(coords, ring_offsets, rings, region)?;
            self.state = StreamingState::Polygons(builder);
        }
        Ok(true)
    }

    fn admit_kind(&self, kind: RowKind) -> bool {
        match (&self.state, kind) {
            (StreamingState::Empty, _) => true,
            (StreamingState::Points(_), RowKind::Point(axes))
            | (StreamingState::Lines(_), RowKind::Line(axes))
            | (StreamingState::Polygons(_), RowKind::Polygon(axes)) => self.state_axes() == axes,
            _ => false,
        }
    }

    const fn state_axes(&self) -> CoordinateAxes {
        match &self.state {
            StreamingState::Points(builder) => builder.axes(),
            StreamingState::Lines(builder) => builder.coords.axes(),
            StreamingState::Polygons(builder) => builder.coords.axes(),
            StreamingState::Empty | StreamingState::Shapes(_) => CoordinateAxes::XY,
        }
    }

    /// Re-expand native state into present-only mixed shapes. Validity remains
    /// owned by this accumulator and is therefore not represented as scalar
    /// placeholder shapes.
    fn try_demote(&mut self) -> crate::error::Result<&mut Vec<Shape>> {
        let state = std::mem::replace(&mut self.state, StreamingState::Empty);
        let result = (|| -> crate::error::Result<Vec<Shape>> {
            match state {
                StreamingState::Points(builder) => {
                    let coords = builder.finish()?;
                    let capacity = coords.len().max(self.row_capacity);
                    let mut shapes = Vec::with_capacity(capacity);
                    shapes.extend(coords.iter().map(Shape::Point));
                    Ok(shapes)
                },
                StreamingState::Lines(builder) => {
                    builder.into_present_shapes(&self.validity, self.row_capacity)
                },
                StreamingState::Polygons(builder) => {
                    builder.into_present_shapes(&self.validity, self.row_capacity)
                },
                StreamingState::Shapes(shapes) => Ok(shapes),
                StreamingState::Empty => Ok(Vec::with_capacity(self.row_capacity)),
            }
        })();
        let shapes = match result {
            Ok(shapes) => shapes,
            Err(error) => {
                // The native state was consumed while attempting the
                // demotion. It cannot be reused as a valid row stream after
                // a failed publication.
                self.validity = ValidityBuilder::new();
                return Err(error);
            },
        };
        self.state = StreamingState::Shapes(shapes);
        let StreamingState::Shapes(shapes) = &mut self.state else {
            unreachable!("demotion always leaves the mixed lane");
        };
        Ok(shapes)
    }

    /// Finish one native storage/mask publication. Length checks happen before
    /// an all-present mask is normalized to `None`.
    pub(crate) fn finish_parts(
        self,
    ) -> crate::error::Result<(GeometryArrayStorage, Option<ValidityMask>, StorageLayout)> {
        let Self {
            state, validity, ..
        } = self;
        let logical_len = validity.len();
        let present_len = validity.present_count();
        let (storage, layout) = match state {
            StreamingState::Empty => (
                GeometryArrayStorage::Mixed(Vec::new()),
                StorageLayout::PresentOnly,
            ),
            StreamingState::Shapes(shapes) => {
                if shapes.len() != present_len {
                    return Err(GeometryErrorKind::message(
                        "mixed present payload length does not match validity",
                    ));
                }
                (
                    GeometryArrayStorage::Mixed(shapes),
                    StorageLayout::PresentOnly,
                )
            },
            StreamingState::Points(builder) => {
                let coords = builder.finish()?;
                if coords.len() != present_len {
                    return Err(GeometryErrorKind::message(
                        "point payload length does not match validity",
                    ));
                }
                (
                    GeometryArrayStorage::Packed(PackedStorage::Points {
                        coords: Arc::new(coords),
                        row_map: storage::RowSelection::Identity,
                    }),
                    StorageLayout::PresentOnly,
                )
            },
            StreamingState::Lines(builder) => {
                let (coords, offsets) = builder.into_parts()?;
                if offsets.len() != logical_len.wrapping_add(1) {
                    return Err(GeometryErrorKind::message(
                        "line logical offsets length does not match validity",
                    ));
                }
                (
                    GeometryArrayStorage::Packed(PackedStorage::Lines {
                        coords: Arc::new(coords),
                        offsets,
                        row_map: storage::RowSelection::Identity,
                    }),
                    StorageLayout::LogicalRows,
                )
            },
            StreamingState::Polygons(builder) => {
                let (coords, ring_offsets, polygon_offsets, regions) = builder.into_parts()?;
                if polygon_offsets.len() != logical_len.wrapping_add(1) {
                    return Err(GeometryErrorKind::message(
                        "polygon logical offsets length does not match validity",
                    ));
                }
                (
                    GeometryArrayStorage::Packed(PackedStorage::Polygons {
                        coords: Arc::new(coords),
                        ring_offsets,
                        polygon_offsets,
                        regions,
                        row_map: storage::RowSelection::Identity,
                    }),
                    StorageLayout::LogicalRows,
                )
            },
        };
        let payload_len = storage.len();
        let expected = match layout {
            StorageLayout::PresentOnly => present_len,
            StorageLayout::LogicalRows => logical_len,
        };
        if payload_len != expected {
            return Err(GeometryErrorKind::message(
                "native payload length does not match its declared layout",
            ));
        }
        let mask = validity.finish();
        Ok((storage, mask, layout))
    }

    pub(crate) fn finish(self, frame: Space) -> crate::error::Result<PyGeometryArray> {
        let (storage, missing, layout) = self.finish_parts()?;
        PyGeometryArray::from_result_storage(
            Arc::new(storage),
            frame,
            missing,
            layout,
            ComputedCaches::fresh(),
        )
    }
}

fn contiguous_rows(
    selection: RowSelectionRef<'_>,
    physical_len: usize,
) -> Option<std::ops::Range<usize>> {
    match selection {
        RowSelectionRef::Identity => Some(0..physical_len),
        RowSelectionRef::Window { start, len } => start
            .checked_add(len)
            .filter(|&end| end <= physical_len)
            .map(|end| start..end),
        RowSelectionRef::Gather(_) => None,
    }
}

impl StreamingLines {
    fn try_new(
        axes: CoordinateAxes,
        coordinate_capacity: usize,
        row_capacity: usize,
        leading_missing: usize,
    ) -> crate::error::Result<Self> {
        let offsets = CsrOffsetBuilder::with_capacity(row_capacity);
        let mut out = Self {
            coords: crate::geometry::CoordSeqBuilder::with_capacity(axes, coordinate_capacity),
            offsets,
        };
        for _ in 0..leading_missing {
            out.try_push_missing()?;
        }
        Ok(out)
    }

    fn try_push_span(
        &mut self,
        coords: &CoordSeq,
        window: std::ops::Range<usize>,
    ) -> crate::error::Result<()> {
        let output_end = admit_packed_total(self.coords.len(), window.len())?;
        self.coords.extend_window(coords, window);
        self.offsets.push_end(output_end, i32::MAX as usize)
    }

    fn try_extend_window(
        &mut self,
        coords: &CoordSeq,
        window: CsrOffsetWindow<'_, ()>,
    ) -> crate::error::Result<()> {
        let mut append = self.offsets.prepare_append(window, self.coords.len())?;
        append.reserve();
        self.coords.extend_window(coords, window.values());
        append.append();
        Ok(())
    }

    fn try_push_missing(&mut self) -> crate::error::Result<()> {
        self.offsets.push_end(self.coords.len(), i32::MAX as usize)
    }

    fn into_parts(self) -> crate::error::Result<(CoordSeq, CsrOffsetColumn)> {
        let Self { coords, offsets } = self;
        let coords = coords.finish()?;
        let offsets = offsets.finish(coords.len())?;
        Ok((coords, offsets))
    }

    fn into_present_shapes(
        self,
        validity: &ValidityBuilder,
        capacity: usize,
    ) -> crate::error::Result<Vec<Shape>> {
        let (coords, offsets) = self.into_parts()?;
        let capacity = validity.present_count().max(capacity);
        let mut shapes = Vec::with_capacity(capacity);
        for (logical, [start, end]) in offsets.array_windows::<2>().enumerate() {
            if !validity.is_present(logical) {
                continue;
            }
            let row = coords.view(CoordWindow::from_range(
                *start as usize..*end as usize,
                coords.len(),
            ));
            shapes.push(if row.is_empty() {
                Shape::typed_empty(GeometryKind::LineString, coords.axes())
            } else {
                Shape::LineString(LineSeq::from_proven(row))
            });
        }
        Ok(shapes)
    }
}

impl StreamingPolygons {
    fn try_new(
        axes: CoordinateAxes,
        coordinate_capacity: usize,
        row_capacity: usize,
        ring_capacity: usize,
        leading_missing: usize,
    ) -> crate::error::Result<Self> {
        let mut out = Self {
            regions: PolygonRegionsBuilder::new(row_capacity, ring_capacity),
            coords: crate::geometry::CoordSeqBuilder::with_capacity(axes, coordinate_capacity),
            ring_offsets: CsrOffsetBuilder::with_capacity(ring_capacity),
            polygon_offsets: CsrOffsetBuilder::with_capacity(row_capacity),
        };
        for _ in 0..leading_missing {
            out.try_push_missing()?;
        }
        Ok(out)
    }

    fn try_push(&mut self, polygon: &Polygon) -> crate::error::Result<()> {
        let mut output_vertices = self.coords.len();
        let mut output_rings = self.ring_offsets.row_count();
        for ring in polygon.rings() {
            output_vertices = admit_packed_total(output_vertices, ring.len())?;
            output_rings = admit_packed_total(output_rings, 1)?;
        }
        for ring in polygon.rings() {
            self.coords.extend_window(ring, 0..ring.len());
            self.ring_offsets
                .push_end(self.coords.len(), i32::MAX as usize)?;
        }
        self.regions
            .push_polygon(polygon, self.polygon_offsets.row_count());
        self.polygon_offsets
            .push_end(output_rings, i32::MAX as usize)
    }

    fn try_push_spans(
        &mut self,
        coords: &CoordSeq,
        ring_offsets: &[i32],
        rings: std::ops::Range<usize>,
        region: PolygonRegionRow<'_>,
    ) -> crate::error::Result<()> {
        let output_end = admit_packed_total(
            self.coords.len(),
            csr_value_window(ring_offsets, rings.clone()).len(),
        )?;
        let output_rings = admit_packed_total(self.ring_offsets.row_count(), rings.len())?;
        for ring in rings {
            let window = RowSelectionRef::Identity.csr_window(ring_offsets, ring);
            self.coords.extend_window(coords, window);
            self.ring_offsets
                .push_end(self.coords.len(), i32::MAX as usize)?;
        }
        debug_assert_eq!(self.coords.len(), output_end);
        self.regions.push(region, self.polygon_offsets.row_count());
        self.polygon_offsets
            .push_end(output_rings, i32::MAX as usize)
    }

    fn try_extend_windows(
        &mut self,
        coords: &CoordSeq,
        ring_window: CsrOffsetWindow<'_, RingLevel>,
        polygon_window: CsrOffsetWindow<'_, PolygonLevel>,
        regions: &PolygonRegions,
    ) -> crate::error::Result<()> {
        let existing_rows = self.polygon_offsets.row_count();
        let existing_rings = self.ring_offsets.row_count();
        let mut rings = self
            .ring_offsets
            .prepare_append(ring_window, self.coords.len())?;
        let mut polygons = self
            .polygon_offsets
            .prepare_append(polygon_window, existing_rings)?;
        self.regions
            .extend_window(regions, polygon_window, existing_rows);
        rings.reserve();
        polygons.reserve();
        self.coords.extend_window(coords, ring_window.values());
        rings.append();
        polygons.append();
        Ok(())
    }

    fn try_push_missing(&mut self) -> crate::error::Result<()> {
        self.regions
            .push(PolygonRegionRow::Empty, self.polygon_offsets.row_count());
        self.polygon_offsets
            .push_end(self.ring_offsets.row_count(), i32::MAX as usize)
    }

    fn into_parts(
        self,
    ) -> crate::error::Result<(
        CoordSeq,
        CsrOffsetColumn<RingLevel>,
        CsrOffsetColumn<PolygonLevel>,
        PolygonRegions,
    )> {
        let Self {
            coords,
            ring_offsets,
            polygon_offsets,
            regions,
        } = self;
        let coords = coords.finish()?;
        let ring_count = ring_offsets.row_count();
        let ring_offsets = ring_offsets.finish(coords.len())?.cast_level::<RingLevel>();
        let polygon_offsets = polygon_offsets
            .finish(ring_count)?
            .cast_level::<PolygonLevel>();
        let regions = regions.finish(coords.axes(), &ring_offsets, &polygon_offsets)?;
        Ok((coords, ring_offsets, polygon_offsets, regions))
    }

    fn into_present_shapes(
        self,
        validity: &ValidityBuilder,
        capacity: usize,
    ) -> crate::error::Result<Vec<Shape>> {
        let (coords, ring_offsets, polygon_offsets, regions) = self.into_parts()?;
        let capacity = validity.present_count().max(capacity);
        let mut shapes = Vec::with_capacity(capacity);
        for logical in 0..polygon_offsets.len().saturating_sub(1) {
            if !validity.is_present(logical) {
                continue;
            }
            shapes.push(
                PackedRow::polygon(
                    logical,
                    &coords,
                    &ring_offsets,
                    &polygon_offsets,
                    &regions,
                    RowSelectionRef::Identity,
                )
                .to_shape()?,
            );
        }
        Ok(shapes)
    }
}

#[cfg(test)]
mod demotion_tests {
    use super::*;
    use crate::geometry::space::GeometryModel;
    use crate::geometry::{MColumn, Point, Ring, SharedSlice};

    /// Both packing tests begin with admitted WGS 84 metadata. Native runs
    /// also verify the fixture against PROJ; Miri exercises the same packed
    /// rows without depending on a foreign CRS lookup to create the fixture.
    fn wgs84_surface(model: GeometryModel, epoch: Option<f64>) -> Space {
        let frame = epoch.map_or_else(
            || crate::Frame::Crs("EPSG:4326".into()),
            |value| crate::Frame::CrsEpoch("EPSG:4326".into(), value),
        );
        let restored = Space::restored(frame, model);
        #[cfg(not(miri))]
        assert_eq!(
            restored,
            Space::new(
                crate::Frame::new(restored.crs_owned(), epoch).unwrap(),
                model
            )
            .unwrap()
        );
        restored
    }

    fn xy_line(points: &[(f64, f64)]) -> Shape {
        let coords = CoordSeq::try_from_points(
            &points
                .iter()
                .map(|&(x, y)| Point::new_raw_xy(x, y))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        Shape::LineString(LineSeq::try_new(coords).unwrap())
    }

    fn xy_square() -> Shape {
        let coords = CoordSeq::try_from_vecs(
            vec![0.0, 1.0, 1.0, 0.0, 0.0],
            vec![0.0, 0.0, 1.0, 1.0, 0.0],
            None,
            None,
        )
        .unwrap();
        Shape::Polygon(Polygon::new(Ring::from_closed(coords).unwrap(), Vec::new()))
    }

    #[test]
    fn mixed_kind_demotion_preserves_rows_axes_and_missing_order() {
        let first = xy_line(&[(0.0, 0.0), (1.0, 0.0)]);
        let second = xy_line(&[(2.0, 2.0), (3.0, 3.0)]);
        let point = Shape::Point(Point::new_raw_xy(9.0, 8.0));
        let mut stream = StreamingShapes::with_capacity(0, 10);
        stream.try_push(first.clone()).unwrap();
        stream.try_push_missing().unwrap();
        stream.try_push(second.clone()).unwrap();
        stream.try_push(point.clone()).unwrap();
        let array = stream.finish(Space::default()).unwrap();
        assert_eq!(array.len(), 4);
        assert!(!array.is_row_missing(0));
        assert!(array.is_row_missing(1));
        assert!(!array.is_row_missing(2));
        assert!(!array.is_row_missing(3));
        assert_eq!(array.geometry_at(0).unwrap().shape.shape(), &first);
        assert!(matches!(
            array.logical_row(1),
            Some(crate::array::LogicalRow::Missing { .. })
        ));
        assert_eq!(array.geometry_at(2).unwrap().shape.shape(), &second);
        assert_eq!(array.geometry_at(3).unwrap().shape.shape(), &point);
        assert_eq!(
            array.geometry_at(0).unwrap().shape.shape().axes(),
            CoordinateAxes::XY
        );
        assert_eq!(
            array.geometry_at(3).unwrap().shape.shape().axes(),
            CoordinateAxes::XY
        );
    }

    #[test]
    fn nullable_native_lanes_publish_one_storage_and_validity_owner() {
        reset_stream_row_advances();
        let mut points = StreamingShapes::new();
        points.try_push_missing().unwrap();
        points
            .try_push(Shape::Point(Point::new_raw_xy(1.0, 2.0)))
            .unwrap();
        points
            .try_push(Shape::Point(Point::new_raw_xy(3.0, 4.0)))
            .unwrap();
        let points = points.finish(Space::default()).unwrap();
        assert_eq!(stream_row_advances(), 3);
        assert_eq!(points.len(), 3);
        assert_eq!(
            points
                .logical_rows()
                .map(|row| matches!(row, crate::array::LogicalRow::Missing { .. }))
                .collect::<Vec<_>>(),
            [true, false, false]
        );

        let line = xy_line(&[(0.0, 0.0), (1.0, 1.0)]);
        let mut lines = StreamingShapes::new();
        lines.try_push_missing().unwrap();
        lines.try_push(line.clone()).unwrap();
        lines.try_push_missing().unwrap();
        lines.try_push(line).unwrap();
        let lines = lines.finish(Space::default()).unwrap();
        let GeometryArrayStorage::Packed(PackedStorage::Lines {
            coords, offsets, ..
        }) = lines.storage()
        else {
            panic!("homogeneous nullable lines must stay packed");
        };
        assert_eq!(coords.len(), 4);
        assert_eq!(offsets.as_slice(), &[0, 0, 2, 2, 4]);

        let polygon = xy_square();
        let mut polygons = StreamingShapes::new();
        polygons.try_push_missing().unwrap();
        polygons.try_push(polygon.clone()).unwrap();
        polygons.try_push_missing().unwrap();
        polygons.try_push(polygon).unwrap();
        let polygons = polygons.finish(Space::default()).unwrap();
        let GeometryArrayStorage::Packed(PackedStorage::Polygons {
            coords,
            ring_offsets,
            polygon_offsets,
            ..
        }) = polygons.storage()
        else {
            panic!("homogeneous nullable polygons must stay packed");
        };
        assert_eq!(coords.len(), 10);
        assert_eq!(ring_offsets.as_slice(), &[0, 5, 10]);
        assert_eq!(polygon_offsets.as_slice(), &[0, 0, 1, 1, 2]);
    }

    #[test]
    fn borrowed_row_append_has_no_shape_iterator_staging_counter() {
        let source = PyGeometryArray::from_shapes(
            vec![
                xy_line(&[(0.0, 0.0), (1.0, 1.0)]),
                xy_line(&[(2.0, 2.0), (3.0, 3.0)]),
                xy_line(&[(4.0, 4.0), (5.0, 5.0)]),
            ],
            Space::default(),
        )
        .unwrap();

        storage::reset_shape_iter_materializations();
        let staged = source.storage().iter_shapes().count();
        assert_eq!(staged, 3);
        assert!(
            storage::shape_iter_materializations() > 0,
            "the staged negative control must exercise shape materialization"
        );

        storage::reset_shape_iter_materializations();
        let mut builder = StreamingShapes::with_capacity(6, 3);
        for row in source.row_operation().rows_with_missing(|| ()) {
            match row {
                crate::array::ArrayRow::Missing { .. } => builder.try_push_missing().unwrap(),
                crate::array::ArrayRow::Present(row) => {
                    builder.try_push_row(Some(row.row())).unwrap();
                },
            }
        }
        let direct = builder.finish(Space::default()).unwrap();
        let (
            GeometryArrayStorage::Packed(PackedStorage::Lines {
                coords: source_coords,
                offsets: source_offsets,
                ..
            }),
            GeometryArrayStorage::Packed(PackedStorage::Lines {
                coords: direct_coords,
                offsets: direct_offsets,
                ..
            }),
        ) = (source.storage(), direct.storage())
        else {
            panic!("native row append must retain packed line storage");
        };
        assert_eq!(direct_coords.xs(), source_coords.xs());
        assert_eq!(direct_coords.ys(), source_coords.ys());
        assert_eq!(direct_offsets.as_slice(), source_offsets.as_slice());
        assert_eq!(
            storage::shape_iter_materializations(),
            0,
            "native row append must not stage Shape values"
        );
    }

    #[test]
    fn typed_window_append_preserves_parent_ranges_and_local_m() {
        let coords = CoordSeq::from_shared_columns(
            SharedSlice::from_vec((0..12).map(f64::from).collect()),
            SharedSlice::from_vec((0..12).map(|value| f64::from(value * 2)).collect()),
            None,
            Some(MColumn::Local {
                owner: SharedSlice::from_vec((0..16).map(f64::from).collect()),
                offset: 2,
            }),
        )
        .expect("local-M coordinates");

        let line_offsets = CsrOffsetColumn::<()>::try_new(vec![0, 2, 5], 5).expect("line offsets");
        let line_window = line_offsets.window(1..2).expect("second line");
        assert_eq!(line_window.values(), 2..5);
        let mut lines = StreamingLines::try_new(coords.axes(), 0, 2, 0).expect("line builder");
        lines
            .try_push_span(&coords, 0..2)
            .expect("first line prefix");
        lines.try_push_missing().unwrap();
        lines.try_extend_window(&coords, line_window).unwrap();
        let (line_coords, line_offsets) = lines.into_parts().expect("line parts");
        assert_eq!(line_offsets.as_slice(), &[0, 2, 2, 5]);
        assert_eq!(line_coords.ms(), Some(&[2.0, 3.0, 4.0, 5.0, 6.0][..]));

        let ring_offsets =
            CsrOffsetColumn::<RingLevel>::try_new(vec![0, 3, 7, 12], 12).expect("ring offsets");
        let polygon_offsets =
            CsrOffsetColumn::<PolygonLevel>::try_new(vec![0, 2, 3], 3).expect("polygon offsets");
        let polygon_window = polygon_offsets.window(1..2).expect("second polygon");
        let ring_window = ring_offsets
            .window(polygon_window.values())
            .expect("selected polygon's rings");
        assert_eq!(ring_window.values(), 7..12);

        let mut polygons =
            StreamingPolygons::try_new(coords.axes(), 0, 2, 3, 0).expect("polygon builder");
        polygons
            .try_push_spans(
                &coords,
                ring_offsets.as_slice(),
                0..2,
                PolygonRegionRow::Planar,
            )
            .expect("first polygon prefix");
        polygons.try_push_missing().unwrap();
        polygons
            .try_extend_windows(
                &coords,
                ring_window,
                polygon_window,
                &PolygonRegions::Planar,
            )
            .unwrap();
        let (polygon_coords, rings, polygons, _regions) =
            polygons.into_parts().expect("polygon parts");
        assert_eq!(rings.as_slice(), &[0, 3, 7, 12]);
        assert_eq!(polygons.as_slice(), &[0, 2, 2, 3]);
        assert_eq!(
            polygon_coords.ms(),
            Some(
                &[
                    2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0, 11.0, 12.0, 13.0
                ][..]
            )
        );
    }

    #[test]
    fn packed_surface_rows_keep_full_selection_through_missing_and_gathers() {
        use crate::geometry::types::{PolygonRegion, SurfaceRing, SurfaceSide};

        let Shape::Polygon(square) = xy_square() else {
            unreachable!()
        };
        let surface = Polygon::surface(
            SurfaceRing::new(square.shell().unwrap().clone(), SurfaceSide::Right),
            Vec::new(),
        );
        let space = wgs84_surface(GeometryModel::Chart, Some(2020.25));
        let mut stream = StreamingShapes::new();
        stream.try_push_missing().unwrap();
        stream.try_push(Shape::Polygon(Polygon::full())).unwrap();
        stream.try_push(Shape::Polygon(surface.clone())).unwrap();
        stream.try_push_missing().unwrap();
        stream.try_push(Shape::Polygon(Polygon::full())).unwrap();
        let array = stream.finish(space.clone()).unwrap();
        assert_eq!(array.frame, space);
        assert!(array.is_row_missing(0));
        assert!(array.is_row_missing(3));
        let GeometryArrayStorage::Packed(PackedStorage::Polygons {
            coords,
            ring_offsets,
            polygon_offsets,
            regions,
            ..
        }) = array.storage()
        else {
            panic!("uniform surface rows must remain packed");
        };
        assert!(matches!(
            array.geometry_at(1).unwrap().shape.shape(),
            Shape::Polygon(polygon) if polygon.is_full(),
        ));
        let (coords, rings, polygons, regions) = storage::gather::gather_polygon_columns(
            coords,
            ring_offsets.as_slice(),
            polygon_offsets.as_slice(),
            regions,
            &[4, 2, 1, 2],
        )
        .unwrap();
        drop(array);
        for (row, full) in [true, false, true, false].into_iter().enumerate() {
            let value = PackedRow::polygon(
                row,
                &coords,
                &rings,
                &polygons,
                &regions,
                RowSelectionRef::Identity,
            )
            .to_polygon()
            .unwrap()
            .unwrap();
            assert_eq!(value.is_full(), full);
            if !full {
                let PolygonRegion::Surface { shell, .. } = value.region else {
                    panic!("a gathered surface must retain its interpretation");
                };
                assert_eq!(shell.interior, SurfaceSide::Right);
                assert_eq!(shell.ring.coords(), surface.shell().unwrap().coords());
            }
        }
        let columns = storage::packed_columns::PolygonColumns::from_parts(
            &coords,
            &rings,
            &polygons,
            &regions,
            RowSelectionRef::Identity,
        );
        let (reversed_coords, reversed_rings, reversed_polygons, reversed_regions) =
            columns.reverse_selected().unwrap();
        let reversed = PackedRow::polygon(
            1,
            &reversed_coords,
            &reversed_rings,
            &reversed_polygons,
            &reversed_regions,
            RowSelectionRef::Identity,
        )
        .to_polygon()
        .unwrap()
        .unwrap();
        let PolygonRegion::Surface { shell, .. } = reversed.region else {
            panic!("dedicated reversal must preserve surface interpretation");
        };
        assert_eq!(shell.interior, SurfaceSide::Left);
        assert_eq!(shell.ring.xs(), &[0.0, 0.0, 1.0, 1.0, 0.0]);
        assert_eq!(shell.ring.ys(), &[0.0, 1.0, 1.0, 0.0, 0.0]);

        let mapped = storage::packed_columns::map_selected_points(
            storage::packed_columns::PackedColumns::Polygons(columns),
            CoordinateAxes::XY,
            |point| point.with_xy(-point.x, point.y),
        )
        .unwrap();
        let storage::packed_columns::PackedColumnOutput::Polygons {
            coords,
            ring_offsets,
            polygon_offsets,
            regions,
        } = mapped
        else {
            panic!("raw mapping retains polygon storage")
        };
        let mapped = PackedRow::polygon(
            1,
            &coords,
            &ring_offsets,
            &polygon_offsets,
            &regions,
            RowSelectionRef::Identity,
        )
        .to_polygon()
        .unwrap()
        .unwrap();
        let PolygonRegion::Surface { shell, .. } = mapped.region else {
            panic!("raw mapping must retain surface interpretation");
        };
        assert_eq!(shell.interior, SurfaceSide::Right);
    }

    #[test]
    fn uniform_surface_packing_and_bulk_append_keep_boundary_free_full_rows() {
        let space = wgs84_surface(GeometryModel::Spherical, None);
        let source = PyGeometryArray::from_shapes(
            vec![
                Shape::Polygon(Polygon::full()),
                Shape::Polygon(Polygon::full()),
            ],
            space.clone(),
        )
        .unwrap();
        assert!(matches!(
            source.storage(),
            GeometryArrayStorage::Packed(PackedStorage::Polygons { .. })
        ));
        let mut stream = StreamingShapes::new();
        stream.try_push_missing().unwrap();
        assert!(stream.try_extend_array(&source).unwrap());
        let array = stream.finish(space.clone()).unwrap();
        assert_eq!(array.len(), 3);
        assert_eq!(array.frame, space);
        assert!(array.is_row_missing(0));
        for row in [1, 2] {
            let geometry = array.geometry_at(row).unwrap();
            assert!(matches!(geometry.shape.shape(), Shape::Polygon(polygon) if polygon.is_full()));
            assert!(!geometry.shape.shape().is_empty());
            assert_eq!(geometry.shape.shape().axes(), CoordinateAxes::XY);
            assert_eq!(
                ShapeCountQuery::default()
                    .coordinates(geometry.shape.shape())
                    .unwrap(),
                0
            );
        }
    }
}
