//! The uniform-column packers behind `PyGeometryArray::from_shapes`:
//! one shared `CoordSeq` (+CSR offsets) when every row is the same
//! primitive kind with uniform axes, else `None` -> `Mixed`.

use crate::array::{
    CoordSeq, CoordinateAxes, CsrOffsetBuilder, CsrOffsetColumn, PolygonLevel, PyGeometryArray,
    RingLevel, Shape,
};
use crate::error::{ErrorKind, Result};
use crate::geometry::CoordSeqBuilder;
use crate::geometry::storage::admission::{CheckedRingWindow, polygon_pack_axes};
use crate::geometry::storage::areal::{PolygonRegions, PolygonRegionsBuilder};

type PackedPolygonColumns = (
    CoordSeq,
    CsrOffsetColumn<RingLevel>,
    CsrOffsetColumn<PolygonLevel>,
    PolygonRegions,
);

fn admit_or_decline<T>(result: Result<T>) -> Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) if matches!(error.kind(), ErrorKind::Resource(_)) => Err(error),
        Err(_) => Ok(None),
    }
}

impl PyGeometryArray {
    /// `Some((coords, offsets))` when every row is a non-empty `LineString`
    /// of one shared axes layout — the packed-`Lines` gate. Bails (`None`)
    /// on any other row kind, mixed axes, or an empty input.
    pub(crate) fn uniform_line_column<'a>(
        shapes: impl ExactSizeIterator<Item = &'a Shape> + Clone,
    ) -> Result<Option<(CoordSeq, CsrOffsetColumn)>> {
        let rows = shapes.len();
        if rows == 0 {
            return Ok(None);
        }
        let mut axes: Option<CoordinateAxes> = None;
        // Admit the complete coordinate total before reserving or copying any
        // packed output. The cloned iterator avoids a per-row reference stash.
        let replay = shapes.clone();
        let mut total: usize = 0;
        let vertex_cap = i32::MAX as usize;
        for shape in shapes {
            let Shape::LineString(seq) = shape else {
                return Ok(None);
            };
            if seq.len() < 2 {
                return Ok(None);
            }
            let row_axes = seq.axes();
            match axes {
                None => axes = Some(row_axes),
                Some(existing) if existing != row_axes => return Ok(None),
                Some(_) => {},
            }
            let Some(next) = total.checked_add(seq.len()) else {
                return Ok(None);
            };
            total = next;
            if total > vertex_cap {
                return Ok(None);
            }
        }
        let Some(axes) = axes else {
            return Ok(None);
        };
        let mut builder = CoordSeqBuilder::with_capacity(axes, total);
        let mut offset_builder = CsrOffsetBuilder::with_capacity(rows);
        for shape in replay {
            let Shape::LineString(seq) = shape else {
                unreachable!("validated in the first pass");
            };
            builder.extend_window(seq, 0..seq.len());
            if admit_or_decline(offset_builder.push_end(builder.len(), vertex_cap))?.is_none() {
                return Ok(None);
            }
        }
        let Some(coords) = admit_or_decline(builder.finish())? else {
            return Ok(None);
        };
        let Some(offsets) = admit_or_decline(offset_builder.finish(total))? else {
            return Ok(None);
        };
        Ok(Some((coords, offsets)))
    }

    /// The polygon sibling of [`uniform_line_column`]: every shape must be
    /// a `Polygon` with the same axes; rings gather (closed, as stored)
    /// into one column set under a two-level CSR. `None` falls back to
    /// `Mixed` (mixed types/axes, malformed rings, or offsets past the
    /// `i32` Arrow domain).
    ///
    /// Central pack-admission gate: coordinate-free Full and finite polygons
    /// retain their interpretation; every stored ring has ≥4 XY-closed coordinates.
    /// Malformed WKB rings stay
    /// `Mixed` so packed kernels never panic on empty/short/unclosed spans.
    pub(crate) fn uniform_polygon_column<'a>(
        shapes: impl ExactSizeIterator<Item = &'a Shape> + Clone,
    ) -> Result<Option<PackedPolygonColumns>> {
        let rows = shapes.len();
        if rows == 0 {
            return Ok(None);
        }
        let mut axes: Option<CoordinateAxes> = None;
        let mut surface = None;
        // Admit the complete coordinate and ring totals before reserving or
        // copying packed output. The cloned iterator avoids a polygon stash.
        let replay = shapes.clone();
        let mut total_vertices = 0_usize;
        let mut ring_index = 0_usize;
        let vertex_cap = i32::MAX as usize;
        for shape in shapes {
            let Shape::Polygon(polygon) = shape else {
                return Ok(None);
            };
            // Shared structural pack-admission (shell, ≥4 XY-closed rings,
            // uniform axes) — same predicate as streaming + packed GeoArrow.
            let Some(row_axes) = polygon_pack_axes(polygon) else {
                return Ok(None);
            };
            match surface {
                None => surface = Some(polygon.is_surface()),
                Some(existing) if existing != polygon.is_surface() => return Ok(None),
                Some(_) => {},
            }
            match axes {
                None => axes = Some(row_axes),
                Some(existing) if existing != row_axes => return Ok(None),
                Some(_) => {},
            }
            for seq in polygon.rings() {
                debug_assert!(CheckedRingWindow::checked(seq, 0..seq.len()).is_ok());
                let Some(next) = total_vertices.checked_add(seq.len()) else {
                    return Ok(None);
                };
                total_vertices = next;
                if total_vertices > vertex_cap {
                    return Ok(None);
                }
                let Some(next_ring) = ring_index.checked_add(1) else {
                    return Ok(None);
                };
                ring_index = next_ring;
                if ring_index > vertex_cap {
                    return Ok(None);
                }
            }
        }
        let Some(axes) = axes else {
            return Ok(None);
        };
        let mut builder = CoordSeqBuilder::with_capacity(axes, total_vertices);
        let mut ring_builder = CsrOffsetBuilder::with_capacity(ring_index);
        let mut polygon_builder = CsrOffsetBuilder::with_capacity(rows);
        let mut regions = PolygonRegionsBuilder::new(rows, ring_index);
        for (physical, shape) in replay.enumerate() {
            let Shape::Polygon(polygon) = shape else {
                unreachable!("validated in the first pass");
            };
            regions.push_polygon(polygon, physical);
            for seq in polygon.rings() {
                builder.extend_window(seq, 0..seq.len());
                if admit_or_decline(ring_builder.push_end(builder.len(), vertex_cap))?.is_none() {
                    return Ok(None);
                }
            }
            if admit_or_decline(polygon_builder.push_end(ring_builder.row_count(), vertex_cap))?
                .is_none()
            {
                return Ok(None);
            }
        }
        let Some(coords) = admit_or_decline(builder.finish())? else {
            return Ok(None);
        };
        let Some(ring_offsets) = admit_or_decline(ring_builder.finish(total_vertices))? else {
            return Ok(None);
        };
        let ring_offsets = ring_offsets.cast_level::<RingLevel>();
        let Some(polygon_offsets) = admit_or_decline(polygon_builder.finish(ring_index))? else {
            return Ok(None);
        };
        let polygon_offsets = polygon_offsets.cast_level::<PolygonLevel>();
        let regions = regions.finish(axes, &ring_offsets, &polygon_offsets)?;
        Ok(Some((coords, ring_offsets, polygon_offsets, regions)))
    }

    /// The shared point column when every shape is a `Point` of uniform axes,
    /// else `None`. Mixed-axis points stay `Mixed` — packing them into one
    /// `CoordSeq` would lie about per-row Z/M presence. The single packability
    /// rule behind [`from_shapes`](Self::from_shapes).
    pub(crate) fn uniform_point_column<'a>(
        shapes: impl ExactSizeIterator<Item = &'a Shape> + Clone,
    ) -> Result<Option<CoordSeq>> {
        if shapes.len() == 0 {
            return Ok(None);
        }
        let mut axes: Option<CoordinateAxes> = None;
        for shape in shapes.clone() {
            let Shape::Point(point) = shape else {
                return Ok(None);
            };
            let point_axes = CoordinateAxes::from_point(*point);
            match axes {
                None => {
                    axes = Some(point_axes);
                },
                Some(existing) if existing != point_axes => return Ok(None),
                Some(_) => {},
            }
        }
        let Some(axes) = axes else {
            return Ok(None);
        };
        if shapes.len() > i32::MAX as usize {
            return Ok(None);
        }
        let mut builder = CoordSeqBuilder::with_capacity(axes, shapes.len());
        for shape in shapes {
            let Shape::Point(point) = shape else {
                unreachable!("validated in the first pass");
            };
            builder.push(*point);
        }
        admit_or_decline(builder.finish())
    }
}
