//! Center membership for literal polygon support contained in one ordinary CRS84 chart.
//!
//! A connected window disjoint from every source edge lies in one face. One
//! point therefore decides every descendant center. Edge envelopes only force
//! refinement: a cancelled edge, hole or collapsed ring never proves membership.

use rstar::AABB;
use rstar::primitives::Rectangle;

use super::{
    Bounds, H3CoverError, H3CoverPlan, H3CoveredCell, Point, RectClass, Shape, classify_windows,
    emit_leaf, h3_center_point, traverse_classified,
};
use crate::geometry::source_support::PointMembership;
use crate::geometry::{BulkRTree, PreparedPlan};

pub(super) fn cover(
    shape: &Shape,
    bounds: Bounds,
    plan: &H3CoverPlan,
    max_cells: Option<usize>,
) -> Result<Vec<H3CoveredCell>, H3CoverError> {
    let mut edges = Vec::new();
    shape.for_each_segment_chain(|chain| {
        edges.extend(
            chain
                .xs()
                .array_windows::<2>()
                .zip(chain.ys().array_windows::<2>())
                .map(|(&[ax, bx], &[ay, by])| Rectangle::from_corners([ax, ay], [bx, by])),
        );
    });
    let index = BulkRTree::bulk_load_with_params(edges);
    let prepared = PreparedPlan::transient(shape).with_seeded_bounds(Some(bounds));
    let queries = prepared
        .prepare_point_queries(h3o::CellIndex::base_cells().count())
        .map_err(H3CoverError::Native)?;
    let covers = |point| {
        queries
            .membership(point, PointMembership::BoundaryInclusive)
            .map_err(H3CoverError::Native)
    };
    traverse_classified(
        plan,
        max_cells,
        true,
        |window| {
            classify_windows(window, |b| {
                if b.maxx() < bounds.minx()
                    || b.minx() > bounds.maxx()
                    || b.maxy() < bounds.miny()
                    || b.miny() > bounds.maxy()
                {
                    return Ok(RectClass::Outside);
                }
                let envelope = AABB::from_bounds([b.minx(), b.miny()], [b.maxx(), b.maxy()]);
                if index
                    .locate_in_envelope_intersecting(envelope)
                    .next()
                    .is_some()
                {
                    return Ok(RectClass::Boundary);
                }
                Ok(if covers(Point::new_raw_xy(b.minx(), b.miny()))? {
                    RectClass::Interior
                } else {
                    RectClass::Outside
                })
            })
        },
        |cell, covered| {
            if covers(h3_center_point(cell))? {
                emit_leaf(cell, false, max_cells, covered)?;
            }
            Ok(())
        },
    )
}
