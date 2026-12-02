use crate::crs::frame::Frame;
use crate::geographic::GeographicFrame;
use crate::geometry::space::{GeometryModel, Space};
use crate::geometry::{CoordSeq, LineSeq, Point, Polygon, Shape};
use crate::py::cells::Typed;

/// Retain the bounded faces selected by a Cartesian grid polygonization or union.
///
/// These are freshly constructed planar faces, so their shell and hole roles
/// determine which side of each directed ring belongs to the selected cells.
fn select_chart_faces(shape: Shape) -> crate::error::Result<Shape> {
    use crate::geometry::types::SurfaceSide;

    let select = |polygon: Polygon| {
        if polygon.is_surface() {
            return Ok(polygon);
        }
        let sides = polygon
            .rings()
            .enumerate()
            .map(|(index, ring)| {
                let winding = crate::geometry::ring_winding(ring);
                if winding.is_degenerate() {
                    return Err(crate::geometry::GeometryErrorKind::message(
                        "grid polygonization produced a degenerate boundary",
                    ));
                }
                Ok(if winding.is_ccw() == (index == 0) {
                    SurfaceSide::Left
                } else {
                    SurfaceSide::Right
                })
            })
            .collect::<crate::error::Result<Vec<_>>>()?;
        polygon.with_surface_sides(sides)
    };
    match shape {
        Shape::Polygon(polygon) => Ok(Shape::Polygon(select(polygon)?)),
        Shape::MultiPolygon(polygons) => Ok(Shape::narrow_polygons(
            polygons.axes(),
            polygons
                .into_iter()
                .map(select)
                .collect::<crate::error::Result<Vec<_>>>()?,
        )),
        other @ (Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::GeometryCollection(_)
        | Shape::Empty(..)) => Ok(other),
        crate::geometry::Shape::Extended(extended) => Err(
            crate::geometry::GeometryErrorKind::curve_or_surface("this operation", extended.kind()),
        ),
    }
}

/// Polygonize longitude-chart edges and publish them in Chart Space.
pub(super) fn polygonize_chart_outline(
    outline: Vec<CoordSeq>,
) -> crate::error::Result<Option<Typed>> {
    if outline.is_empty() {
        return Ok(None);
    }
    let outline = Shape::multi_line_string(
        crate::geometry::CoordinateAxes::XY,
        outline.into_iter().map(LineSeq::from_proven).collect(),
    );
    let polygons: Vec<_> = Shape::build_area_all_with_context(
        &[&outline],
        true,
        &crate::geometry::SourceArcContext::cartesian(),
    )?
    .into_iter()
    .filter_map(|shape| match shape {
        Shape::Polygon(polygon) => Some(polygon),
        Shape::Point(_)
        | Shape::MultiPoint(_)
        | Shape::LineString(_)
        | Shape::MultiLineString(_)
        | Shape::MultiPolygon(_)
        | Shape::GeometryCollection(_)
        | Shape::Empty(..)
        | crate::geometry::Shape::Extended(_) => None,
    })
    .collect();
    if polygons.is_empty() {
        return Ok(None);
    }
    let shape = select_chart_faces(Shape::narrow_polygons(
        crate::geometry::CoordinateAxes::XY,
        polygons,
    ))?;
    Ok(Some(publish_chart_grid_outline(&shape, "grid dissolve")?))
}

/// Polygonize Spherical cell-boundary arcs with an explicit point outside the
/// selected cell set.
///
/// The outside point comes from a cell adjacent to an emitted boundary edge;
/// it selects the complement even when that complement is not the larger side.
pub(super) fn polygonize_spherical_outline(
    outline: Vec<CoordSeq>,
    outside: Point,
    space: crate::Space,
) -> crate::error::Result<Typed> {
    let outline = Shape::multi_line_string(
        crate::geometry::CoordinateAxes::XY,
        outline.into_iter().map(LineSeq::from_proven).collect(),
    );
    let mut metric_scratch = crate::dispatch::MetricScratch::default();
    let (domain, metric) = crate::dispatch::MetricResolver::GeographicCarry
        .resolve_topology_ctx(&space, &mut metric_scratch)?;
    let metric_access = || {
        metric.geographic_chart_metric()?.ok_or_else(|| {
            crate::crs::CrsError::invalid("spherical cell dissolve requires a geographic metric")
        })
    };
    let context = crate::geometry::SourceArcContext::new(domain, Some(&metric_access));
    let polygonized =
        crate::geometry::spherical_polygonize(&[&outline], true, false, Some(outside), &context)?;
    let mut polygons = Vec::with_capacity(polygonized.polygons.len());
    for shape in polygonized.polygons {
        match shape {
            Shape::Polygon(polygon) => polygons.push(polygon),
            Shape::MultiPolygon(parts) => {
                polygons.reserve(parts.len());
                polygons.extend(parts);
            },
            Shape::Point(_)
            | Shape::MultiPoint(_)
            | Shape::LineString(_)
            | Shape::MultiLineString(_)
            | Shape::GeometryCollection(_)
            | Shape::Empty(..) => {},
            crate::geometry::Shape::Extended(extended) => {
                return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                    "this operation",
                    extended.kind(),
                ));
            },
        }
    }
    if polygons.is_empty() {
        return Err(crate::geometry::GeometryErrorKind::message(
            "spherical cell boundary did not enclose a selected region",
        ));
    }
    let shape = Shape::narrow_polygons(crate::geometry::CoordinateAxes::XY, polygons);
    publish_spherical_outline(shape, space)
}

/// Union mixed-depth Spherical cell polygons through the common topology owner.
pub(super) fn union_spherical_shapes(
    shapes: &[Shape],
    space: crate::Space,
) -> crate::error::Result<Typed> {
    let context = crate::geometry::SourceArcContext::<crate::crs::GeodesicMetric>::new(
        crate::geometry::TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84()),
        None,
    );
    let shape = crate::geometry::spherical_overlay(
        shapes,
        crate::geometry::OverlayOp::Union,
        false,
        &context,
    )?;
    publish_spherical_outline(shape, space)
}

/// Publish Full when an edge-adjacency scan finds no exterior cell boundary.
pub(super) fn full_spherical_outline(space: crate::Space) -> crate::error::Result<Typed> {
    publish_spherical_outline(Shape::Polygon(Polygon::full()), space)
}

fn publish_spherical_outline(shape: Shape, space: crate::Space) -> crate::error::Result<Typed> {
    let finished = crate::geometry::finish_grid_outline(shape, space)?;
    let (shape, frame) = finished.into_scalar()?;
    Ok(Typed(crate::PyGeometry::with_frame(shape, frame)))
}

pub(super) fn publish_chart_grid_outline(
    shape: &Shape,
    operation: &'static str,
) -> crate::error::Result<Typed> {
    let frame = GeographicFrame::crs84();
    let mut published = crate::geometry::publish_raw_computed_shape(shape, frame, operation)?;
    if matches!(published, Shape::MultiPolygon(_))
        && crate::geometry::crosses_antimeridian_in_frame(&published, frame)
        && let Some(chart) = crate::geometry::unwrap_contact_chart(&published, frame)?
    {
        // Publication splits seam pieces into a common chart. Cancel their
        // shared cut edge here, before the later receipt sink seals the result.
        let selected = select_chart_faces(Shape::union_all(
            &[chart],
            crate::geometry::Strictness::Lenient,
        )?)?;
        published = crate::geometry::publish_raw_computed_shape(&selected, frame, operation)?;
    }
    let finished = crate::geometry::finish_grid_outline(
        published,
        Space::new(Frame::Crs(crate::wgs84_crs()), GeometryModel::Chart)?,
    )?;
    let (shape, frame) = finished.into_scalar()?;
    Ok(Typed(crate::PyGeometry::with_frame(shape, frame)))
}

/// Publish the bounded faces of a freshly constructed Cartesian grid union.
pub(super) fn publish_chart_grid_union(
    shape: Shape,
    operation: &'static str,
) -> crate::error::Result<Typed> {
    publish_chart_grid_outline(&select_chart_faces(shape)?, operation)
}

#[cfg(test)]
mod tests {
    use super::{polygonize_chart_outline, publish_chart_grid_union, select_chart_faces};
    use crate::geographic::GeographicFrame;
    use crate::geometry::types::SurfaceSide;
    use crate::geometry::{CoordSeq, Point, Shape};

    #[test]
    fn computed_grid_outline_removes_a_shared_cut_meridian() {
        let source = crate::io::parse_wkt(
            "MULTIPOLYGON (((-180 -2, -177 -2, -177 2, -180 2, -180 -2)), \
             ((177 -2, 180 -2, 180 2, 177 2, 177 -2)))",
        )
        .unwrap();
        let output = publish_chart_grid_union(source, "grid dissolve").unwrap();
        let output = output.0.shape.shape();
        assert!(matches!(output, Shape::Polygon(_)));
        let issue = crate::geometry::validate_shape_in_frame(
            output,
            crate::geometry::TopologyDomain::Chart(GeographicFrame::crs84()),
        )
        .unwrap();
        assert!(issue.is_none(), "{issue:?}");
        let Shape::Polygon(polygon) = output else {
            unreachable!()
        };
        assert!(
            polygon
                .shell()
                .expect("fixture polygon has a stored shell")
                .iter()
                .all(|point| point.x < 180.0)
        );
        assert!(polygon.holes().next().is_none());
    }

    #[test]
    fn bounded_grid_faces_keep_shell_and_hole_selection_for_either_winding() {
        for (wkt, shell, hole) in [
            (
                "POLYGON ((0 0, 4 0, 4 4, 0 4, 0 0), (1 1, 1 2, 2 2, 2 1, 1 1))",
                SurfaceSide::Left,
                SurfaceSide::Left,
            ),
            (
                "POLYGON ((0 0, 0 4, 4 4, 4 0, 0 0), (1 1, 2 1, 2 2, 1 2, 1 1))",
                SurfaceSide::Right,
                SurfaceSide::Right,
            ),
        ] {
            let shape = select_chart_faces(crate::io::parse_wkt(wkt).unwrap()).unwrap();
            let Shape::Polygon(polygon) = shape else {
                panic!("the constructed face remains a polygon")
            };
            assert_eq!(polygon.ring_interior(0), Some(shell));
            assert_eq!(polygon.ring_interior(1), Some(hole));
        }
    }

    #[test]
    fn omitting_a_selected_outline_use_removes_the_face() {
        let square = [
            Point::new_raw_xy(-2.0, -2.0),
            Point::new_raw_xy(2.0, -2.0),
            Point::new_raw_xy(2.0, 2.0),
            Point::new_raw_xy(-2.0, 2.0),
        ];
        let mut outline = (0..square.len())
            .map(|index| {
                let next = (index + 1) % square.len();
                CoordSeq::try_from_points(&[
                    *square.get(index).expect("square vertex exists"),
                    *square.get(next).expect("next square vertex exists"),
                ])
                .unwrap()
            })
            .collect::<Vec<_>>();

        assert!(polygonize_chart_outline(outline.clone()).unwrap().is_some());
        outline.remove(1);
        assert!(polygonize_chart_outline(outline).unwrap().is_none());
    }
}
