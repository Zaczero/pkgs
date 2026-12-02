//! Normalized polygon geometry and independent original supplies on one light Q source.
//!
//! The native member union owns area, residual paths and points. Issued directed
//! curves retain encoded period branches; raw Ring occurrences never become
//! positive strips. Latitude-invariant support uses its analytic band owner
//! before generic comparison rendering begins.

use super::super::super::source::same_position;
use super::super::GeographicBufferOptions;
use crate::crs::GeodesicMetric;
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::graph::{ArealLayout, selected_layout};
use crate::geometry::sources::SourcePathKind;
use crate::geometry::{
    CoordSeq, Coordinates as _, ExpansionBudget, NativeChartCurve, NativeChartSource, Point,
    Polygon, Shape, same_topological_coordinate,
};

/// Original area carried into the same derived drawing as its boundary neighborhood.
pub(super) struct Area {
    pub(super) curves: Vec<NativeChartCurve>,
}

/// A normalized polygon boundary or residual path, without original field authority.
pub(super) struct Path {
    pub(super) curves: Vec<NativeChartCurve>,
    pub(super) closed: bool,
}

/// Complete area answer or the finite original supplies for physical construction.
pub(super) enum Preparation {
    Complete(Shape),
    Finite {
        area: Option<Area>,
        native_paths: Vec<Path>,
        original_lines: Vec<CoordSeq>,
        points: Vec<Point>,
    },
}

/// A closed original parallel warrants checking complete native band support.
///
/// This is only a routing hint: the native selected source decides whether the
/// cycle covers its full latitude. Ordinary two-record parallels stay direct.
pub(super) fn parallel_cycle(path: &CoordSeq, frame: GeographicFrame) -> bool {
    path.len() > 2
        && same_position(
            frame,
            path.nth_coord(0),
            path.nth_coord(path.len().wrapping_sub(1)),
        )
        && parallel(path)
}

fn parallel(path: &CoordSeq) -> bool {
    let latitude = path.nth_coord(0).y;
    path.iter_coords()
        .all(|point| same_topological_coordinate(point.y, latitude))
}

/// Prepare one selected polygon union without a mesh scaffold or Shape replay.
///
/// Issued area boundaries have occupied support on their native left side.
/// That same side supplies absolute winding in the derived scene, including
/// original boundaries through either geographic pole.
pub(super) fn prepare(
    original: &Shape,
    metric: &GeodesicMetric,
    options: &GeographicBufferOptions,
    budget: &mut ExpansionBudget,
) -> Result<Preparation> {
    let frame = metric.frame;
    let distance = options.distance;
    if distance == 0.0 {
        return crate::geometry::zero_buffer_in_domain(
            original,
            crate::geometry::TopologyDomain::Chart(frame),
        )
        .map(Preparation::Complete);
    }
    let source = NativeChartSource::build_original(original, frame, budget.operation())?;
    let selection = source
        .polygon_membership()
        .expect("original Chart preparation retains polygon membership")
        .union_selection();
    let layout = selected_layout(source.cells(), &selection);
    let boundaries = match layout.areal {
        ArealLayout::Full => {
            return Ok(Preparation::Complete(Shape::Polygon(Polygon::full())));
        },
        ArealLayout::Empty if distance < 0.0 => {
            return Ok(Preparation::Complete(Shape::empty_polygon()));
        },
        ArealLayout::Empty => Vec::new(),
        ArealLayout::Boundaries(boundaries) => boundaries,
    };
    let area_count = boundaries.iter().fold(0_usize, |count, (_, walk)| {
        count.saturating_add(walk.darts().len())
    });
    let mut area_curves = Vec::with_capacity(area_count);
    let mut native_paths = Vec::with_capacity(boundaries.len().saturating_add(if distance > 0.0 {
        layout.lines.len()
    } else {
        0
    }));
    for (_, walk) in boundaries {
        let curves: Vec<_> = walk
            .darts()
            .iter()
            .map(|&dart| source.curve(dart))
            .collect();
        area_curves.extend_from_slice(&curves);
        native_paths.push(Path {
            curves,
            closed: true,
        });
    }
    let area = if area_curves.is_empty() {
        None
    } else {
        Some(Area {
            curves: area_curves,
        })
    };
    let mut original_lines = Vec::new();
    let mut points = Vec::new();
    if distance > 0.0 {
        for walk in layout.lines {
            let mut nodes = walk.nodes(source.cells());
            let first = nodes.next().expect("a native residual path is nonempty");
            let last = nodes.last().unwrap_or(first);
            native_paths.push(Path {
                curves: walk
                    .darts()
                    .iter()
                    .map(|&dart| source.curve(dart))
                    .collect(),
                closed: first == last,
            });
        }
        points.reserve(layout.points.len());
        points.extend(layout.points.into_iter().map(|node| source.point(node)));
        let catalog = source.source_catalog();
        original_lines.extend(
            catalog
                .paths
                .iter()
                .filter(|path| matches!(path.kind, SourcePathKind::Line { .. }))
                .map(|path| path.coordinates.clone()),
        );
        points.extend(catalog.explicit_points().map(|point| point.point.to_xy()));
    }
    let latitude_invariant = native_paths
        .iter()
        .flat_map(|path| &path.curves)
        .all(|curve| same_topological_coordinate(curve.points[0].y, curve.points[1].y))
        && (distance < 0.0 || original_lines.iter().all(parallel));
    if latitude_invariant
        && let Some(shape) =
            super::super::super::band::buffer(&source.query()?, metric, options, budget)?
    {
        return Ok(Preparation::Complete(shape));
    }
    Ok(Preparation::Finite {
        area,
        native_paths,
        original_lines,
        points,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalized_chart_supplies_exclude_spurs_but_keep_real_lines_and_points() {
        let original = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION(\
             POLYGON((170 0,190 0,190 25,190 0,190 20,170 20,170 0)),\
             LINESTRING(190 20,190 25),POINT(200 30))",
        )
        .unwrap();
        let mut budget = ExpansionBudget::new("buffer", "tolerance");
        let before = budget.remaining();
        let Preparation::Finite {
            area,
            native_paths,
            original_lines,
            points,
        } = prepare(
            &original,
            &GeodesicMetric::from_retained("OGC:CRS84", GeographicFrame::crs84(), 1.0, 0.0, None)
                .unwrap(),
            &GeographicBufferOptions {
                distance: 0.01,
                cap: crate::geometry::BufferCapStyle::Round,
                join: crate::geometry::BufferJoinStyle::Round,
                miter_limit: 5.0,
                side: crate::geometry::BufferSide::Both,
                tolerance: None,
            },
            &mut budget,
        )
        .unwrap()
        else {
            panic!("one ordinary selected rectangle and independent lower dimensions");
        };
        let area = area.expect("the rectangle has native areal support");
        assert!(
            area.curves
                .iter()
                .all(|curve| curve.points.iter().all(|point| point.y <= 20.0))
        );
        assert!(native_paths.iter().all(|path| {
            path.curves
                .iter()
                .all(|curve| curve.points.iter().all(|point| point.y <= 20.0))
        }));
        assert_eq!(original_lines.len(), 1);
        assert_eq!(points.len(), 1);
        assert_eq!([points[0].x, points[0].y], [200.0, 30.0]);
        assert_eq!(
            budget.remaining(),
            before,
            "input support is not generated output"
        );
    }
}
