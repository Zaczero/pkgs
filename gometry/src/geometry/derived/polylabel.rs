use std::cmp::Ordering;
use std::collections::BinaryHeap;

use crate::error::Result;
#[cfg(test)]
use crate::geometry::CoordSeq;
#[cfg(test)]
use crate::geometry::tessellation::exact::ExactRational as Rational;
use crate::geometry::{
    AxisFrame, BVH_MIN_INDEXED_SEGMENTS, Bounds, CoordSeqBuilder, Coordinates as _,
    ExpansionBudget, FacetBvh, Orientation, Point, Polygon, PreparedLinework, PreparedSupport,
    Ring, Segment, Shape, orientation,
};

mod incidence;
mod search;

use self::incidence::{
    framed_metric_segment_distance, has_interior, label_carrier_enclosure, representative_point,
};
use self::search::polylabel_search;

pub(crate) fn polylabel_point(shape: &Shape, tolerance: Option<f64>) -> Result<Option<Point>> {
    let Some(bounds) = shape.bounds() else {
        return Ok(None);
    };
    if !has_interior(shape) {
        let mut budget = ExpansionBudget::new("polylabel", "tolerance");
        return PreparedSupport::from_shape(shape, &mut budget)?.selected_point();
    }
    let tolerance = tolerance.unwrap_or_else(|| scale_aware_default_tolerance(shape));
    let center = degenerate_polygon_center(bounds);
    let hx = bounds.maxx() / 2.0 - bounds.minx() / 2.0;
    let hy = bounds.maxy() / 2.0 - bounds.miny() / 2.0;
    // Ordinary coordinates use the existing squared SIMD distance kernel
    // directly. Only arithmetic outside its range needs a local-frame copy.
    let magnitude = bounds
        .minx()
        .abs()
        .max(bounds.maxx().abs())
        .max(bounds.miny().abs())
        .max(bounds.maxy().abs());
    if (magnitude * magnitude).is_finite() && hx * hx > 0.0 && hy * hy > 0.0 {
        return polylabel_search(shape, bounds, None, tolerance);
    }
    let Some(frame) = AxisFrame::from_origin_extents(
        center,
        bounds.minx().abs().max(bounds.maxx().abs()).max(hx.abs()),
        bounds.miny().abs().max(bounds.maxy().abs()).max(hy.abs()),
    ) else {
        return Ok(Some(center));
    };
    let normalized = shape.try_map_coordseqs(
        |seq| {
            let mut builder = CoordSeqBuilder::with_capacity(seq.axes(), seq.len());
            for point in seq.iter_coords() {
                let xy = frame.frame_xy(point.x, point.y);
                builder.push(point.with_xy(xy.x, xy.y)?);
            }
            builder.finish()
        },
        |point| {
            let xy = frame.frame_xy(point.x, point.y);
            point.with_xy(xy.x, xy.y)
        },
    )?;
    let normalized_bounds = normalized.bounds().expect("nonempty framed polygon");
    let point = polylabel_search(&normalized, normalized_bounds, Some(frame), tolerance)?;
    Ok(point.map(|point| {
        let world = frame.unframe_xy(point.xy());
        Point::new_raw_xy(world.x, world.y)
    }))
}

/// The omitted search tolerance used by polylabel. The frame forms stable
/// extent differences; the returned value is in the caller's Euclidean units.
pub(crate) fn scale_aware_default_tolerance(shape: &Shape) -> f64 {
    let Some(bounds) = shape.bounds() else {
        return f64::from_bits(1);
    };
    let midpoint = degenerate_polygon_center(bounds);
    let half_width = bounds.maxx() / 2.0 - bounds.minx() / 2.0;
    let half_height = bounds.maxy() / 2.0 - bounds.miny() / 2.0;
    let Some(frame) = AxisFrame::from_origin_extents(
        midpoint,
        half_width
            .abs()
            .max(bounds.minx().abs())
            .max(bounds.maxx().abs()),
        half_height
            .abs()
            .max(bounds.miny().abs())
            .max(bounds.maxy().abs()),
    ) else {
        return f64::from_bits(1);
    };
    let min = frame.frame_xy(bounds.minx(), bounds.miny());
    let max = frame.frame_xy(bounds.maxx(), bounds.maxy());
    let width = (max.x - min.x).abs();
    let height = (max.y - min.y).abs();
    let extent = (width / frame.scale_x()).min(height / frame.scale_y());
    let tolerance = if extent.is_finite() {
        extent / 500.0
    } else {
        // The full extent can overflow even though its 1/500 tolerance fits.
        (width / 500.0 / frame.scale_x()).min(height / 500.0 / frame.scale_y())
    };
    tolerance.max(f64::from_bits(1))
}

pub(crate) const fn degenerate_polygon_center(bounds: Bounds) -> Point {
    Point::new_raw_xy(
        f64::midpoint(bounds.minx(), bounds.maxx()),
        f64::midpoint(bounds.miny(), bounds.maxy()),
    )
}

#[cfg(test)]
mod tests;
