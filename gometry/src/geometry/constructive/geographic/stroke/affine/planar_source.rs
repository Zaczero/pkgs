//! Normalized native Cartesian area and independent original line/point supplies.
//!
//! One selected source owns polygon composition. Raw Ring occurrences never
//! become positive neighborhoods; original Line paths and Point records remain
//! independent even when the selected polygon support absorbs them.

use crate::error::Result;
use crate::geometry::graph::{ArealLayout, selected_layout};
use crate::geometry::overlay::{ExactSourceInventory, SelectedPlanarComplex};
use crate::geometry::sources::SourcePathKind;
use crate::geometry::{CoordSeq, ExpansionBudget, Point, Segment, Shape};

/// Selected original geometry before physical normal/style sampling.
pub(super) enum Preparation {
    /// Selected original polygons occupy the complete native plane.
    Full,
    /// Bounded original area and its independently supplied lower dimensions.
    Finite {
        /// Directed occupied-area boundary, including clockwise hole cycles.
        area: Vec<Segment>,
        /// Normalized polygon walks and actual original Line coordinate owners.
        paths: Vec<CoordSeq>,
        /// Normalized polygon point support and independent explicit Points.
        points: Vec<Point>,
        /// Prefix of normalized polygon paths with area-buffer round ends.
        round_cap_paths: usize,
    },
}

/// Prepare all geometric supplies on the same native source and catalogue.
pub(super) fn prepare(
    original: &Shape,
    positive: bool,
    budget: &mut ExpansionBudget,
) -> Result<Preparation> {
    let inventory = ExactSourceInventory::from_shapes_xy(&[original])?;
    let source = SelectedPlanarComplex::build_original(&inventory, budget.operation(), budget)?;
    let selection = source
        .conversion_polygon_support()
        .expect("original construction retains polygon membership")
        .union_selection();
    let layout = selected_layout(&source, &selection);
    let mut area = Vec::new();
    let mut paths = Vec::new();
    match layout.areal {
        ArealLayout::Full => return Ok(Preparation::Full),
        ArealLayout::Empty => {},
        ArealLayout::Boundaries(boundaries) => {
            paths.reserve(boundaries.len());
            for (_, walk) in boundaries {
                area.reserve(walk.darts().len());
                for &dart in walk.darts() {
                    // Native Cartesian spans are literal straight segments.
                    // This is their actual issuing geometry, not a refit of an
                    // original geographic arc or an attribute parameter range.
                    let [start, end] = source.span_endpoints(dart);
                    area.push(Segment { start, end });
                }
                let points: Vec<_> = walk
                    .nodes(source.cells())
                    .map(|node| source.node(node))
                    .collect();
                paths.push(CoordSeq::try_from_points(&points)?);
            }
        },
    }
    let mut points = Vec::new();
    let mut round_cap_paths = paths.len();
    if positive {
        paths.reserve(layout.lines.len());
        for walk in layout.lines {
            let vertices: Vec<_> = walk
                .nodes(source.cells())
                .map(|node| source.node(node))
                .collect();
            paths.push(CoordSeq::try_from_points(&vertices)?);
        }
        round_cap_paths = paths.len();
        points.reserve(layout.points.len());
        points.extend(layout.points.into_iter().map(|node| source.node(node)));
        let catalog = source.sources();
        paths.extend(
            catalog
                .paths
                .iter()
                .filter(|path| matches!(path.kind, SourcePathKind::Line { .. }))
                .map(|path| path.coordinates.clone()),
        );
        points.extend(catalog.explicit_points().map(|point| point.point.to_xy()));
    }
    Ok(Preparation::Finite {
        area,
        paths,
        points,
        round_cap_paths,
    })
}
