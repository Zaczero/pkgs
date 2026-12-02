//! Representative points qualified against the selected original spherical cells.
//!
//! Face-local direction averages propose areal witnesses, not physical moments.
//! Verify published records against original incidence; a rounded proposal
//! does not inherit membership from its construction event.

use super::cells::{InteriorChartFace, OriginalCells};
use super::decomposition::original::{OriginalCell, SpanNominations};
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::graph::{ArealLayout, CellSelection, selected_layout};
use crate::geometry::sources::SourceCatalog;
use crate::geometry::{
    CoordinateAxes, GeometryErrorKind, Loc, OverlayOp, Point, Shape, TopologyDomain,
};

/// Choose a finite XY point in the highest-dimensional selected closed support.
///
/// Full has a coordinate-free fixed direction. Partial area first tries
/// published witnesses from occupied cube-face walks, then known boundary sites.
/// Genuine residual curves and isolated points participate only without area.
/// Empty occupied support returns POINT EMPTY.
pub(crate) fn spherical_point_on_surface(shape: &Shape, frame: GeographicFrame) -> Result<Shape> {
    if shape.is_empty() {
        return Ok(Shape::empty_point());
    }
    let literal = match shape {
        Shape::Point(point) => Some(*point),
        Shape::MultiPoint(points) => points.points().next(),
        Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::Polygon(_)
        | Shape::MultiPolygon(_)
        | Shape::GeometryCollection(_)
        | Shape::Empty(..) => None,
        crate::geometry::Shape::Extended(extended) => {
            return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                "this operation",
                extended.kind(),
            ));
        },
    };
    if let Some(point) = literal {
        return Ok(Shape::Point(Point::new_raw_xy(point.x, point.y)));
    }
    let original = OriginalCells::build(SourceCatalog::collect(
        TopologyDomain::Spherical(frame),
        std::iter::once(shape),
        CoordinateAxes::XY,
    )?)?;
    let cells = original.support_cells();
    let rows = cells.original_composition(false)?.rows;
    let layout = selected_layout(&cells, &CellSelection::overlay(&rows, OverlayOp::Union));
    let atlas = &original.atlas;
    let predicates = atlas.events().predicates();
    let mut spans = SpanNominations::default();
    let mut locate = |point, area_only| -> Result<bool> {
        let at_face = |face| rows.face(0, face);
        Ok(match atlas.locate_point(frame, point, &mut spans)? {
            OriginalCell::Face(face) => at_face(face),
            OriginalCell::Span(span) if area_only => cells
                .world
                .span_departures(span)
                .iter()
                .any(|dart| at_face(dart.face)),
            OriginalCell::Node(node) if area_only => cells
                .world
                .incident_darts(node)
                .iter()
                .any(|&dart| at_face(cells.world.dart_at(dart as usize).face)),
            OriginalCell::Span(span) => rows.span(0, span) != Loc::Exterior,
            OriginalCell::Node(node) => rows.node(0, node as usize) != Loc::Exterior,
        })
    };
    let at_node = |node| -> Result<Point> {
        let [x, y] = original.node_xy(node)?;
        Ok(Point::new_raw_xy(x, y))
    };
    match &layout.areal {
        ArealLayout::Full => {
            return frame
                .point_from_spherical_direction([1.0, 0.0, 0.0])
                .map(Shape::Point);
        },
        ArealLayout::Boundaries(boundaries) => {
            for (chart, range) in atlas.patches() {
                for (walk, &[start, end]) in
                    chart.topology.face_starts.array_windows::<2>().enumerate()
                {
                    let &owner = chart
                        .faces
                        .walk_faces
                        .get(walk)
                        .expect("chart face walks each retain their owning local face");
                    let Some(face) = InteriorChartFace::from_local(owner) else {
                        continue;
                    };
                    if !rows.face(0, atlas.semantic_face(face.in_world(range))) {
                        continue;
                    }
                    let mut direction = [0.0; 3];
                    let slots = chart
                        .topology
                        .face_slots
                        .get(start as usize..end as usize)
                        .expect("the native walk range belongs to its chart");
                    for &slot in slots {
                        let &local = chart
                            .topology
                            .owners
                            .get(slot as usize)
                            .expect("a chart incidence slot has a local owner");
                        let &node = chart
                            .world_nodes
                            .get(local as usize)
                            .expect("each local owner represents a world node");
                        let ray = predicates.approximate_direction(atlas.direction(node))?;
                        for (sum, coordinate) in direction.iter_mut().zip(ray) {
                            *sum += coordinate;
                        }
                    }
                    let candidate = frame.point_from_spherical_direction(direction)?;
                    if locate(candidate, true)? {
                        return Ok(Shape::Point(candidate));
                    }
                }
            }
            for node in boundaries.iter().flat_map(|(_, walk)| walk.nodes(&cells)) {
                let point = at_node(node)?;
                if locate(point, true)? {
                    return Ok(Shape::Point(point));
                }
            }
        },
        ArealLayout::Empty => {},
    }
    for node in layout
        .lines
        .iter()
        .flat_map(|walk| walk.nodes(&cells))
        .chain(layout.points.iter().copied())
    {
        let point = at_node(node)?;
        if locate(point, false)? {
            return Ok(Shape::Point(point));
        }
    }
    if matches!(layout.areal, ArealLayout::Empty)
        && layout.lines.is_empty()
        && layout.points.is_empty()
    {
        return Ok(Shape::empty_point());
    }
    // Retain a literal spelling when canonical reduction would narrow a
    // source angle (or when all selected boundary nominations were generated).
    // Valid boundary-bearing input supplies covered authored positions.
    for point in original
        .sources
        .edges()
        .flatten()
        .chain(original.sources.points.iter().map(|record| record.point))
    {
        let point = Point::new_raw_xy(point.x, point.y);
        if locate(point, false)? {
            return Ok(Shape::Point(point));
        }
    }
    Err(GeometryErrorKind::unrepresentable_output(
        "point_on_surface",
    ))
}

#[cfg(test)]
mod tests;
