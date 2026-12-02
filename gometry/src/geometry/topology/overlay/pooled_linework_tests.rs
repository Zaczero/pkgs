use super::QProducer;
use crate::error::Result;
use crate::geographic::{GeographicFrame, ScalarGeographicView};
use crate::geometry::space::Space;
use crate::geometry::{ExactGeographicTopology, GeometryErrorKind, Loc, Point, Shape};

fn polygonize_full(shapes: &[Shape]) -> Result<crate::geometry::PolygonizeFull> {
    let frame = GeographicFrame::crs84();
    let context: crate::geometry::SourceArcContext<'_, '_, crate::crs::GeodesicMetric> =
        crate::geometry::SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), None);
    super::exact_geographic_polygonize_full_from_shapes(shapes, false, &context)
}

fn linework(shapes: &[Shape], producer: QProducer) -> Shape {
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let metric_access = || Ok(&metric);
    let context: crate::geometry::SourceArcContext<'_, '_, crate::crs::GeodesicMetric> =
        crate::geometry::SourceArcContext::new(
            crate::geometry::TopologyDomain::Chart(GeographicFrame::crs84()),
            Some(&metric_access),
        );
    super::exact_geographic_linework_from_shapes(
        shapes,
        producer,
        false,
        false,
        &context,
        Space::default(),
    )
    .unwrap()
}

fn area_covers(shape: &Shape, x: f64, y: f64) -> bool {
    let frame = GeographicFrame::crs84();
    ExactGeographicTopology::from_views(
        frame,
        std::iter::once(ScalarGeographicView::try_new(frame, shape).unwrap()),
    )
    .unwrap()
    .locate_point(Point::new_raw_xy(x, y))
    .unwrap()
    .area
        != Loc::Exterior
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native quotient routing")]
fn native_q_node_averages_opposite_original_donors_at_the_seam() {
    let sources = [
        crate::io::parse_wkt("LINESTRING ZM (170 0 0 100,-170 0 20 120)").unwrap(),
        crate::io::parse_wkt("LINESTRING ZM (-170 0 40 120,170 0 60 100)").unwrap(),
    ];
    let output = linework(&sources, QProducer::Node);
    assert!(!output.is_empty());
    assert!(!output.any_point(|point| point.z() != Some(30.0)));
    assert!(output.any_point(|point| {
        matches!(point.x.abs(), 180.0) && point.z() == Some(30.0) && point.m() == Some(110.0)
    }));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native quotient routing")]
fn native_q_face_nesting_distinguishes_holes_adjacent_shells_and_bridges() {
    for (name, wkt, queries) in [
        (
            "nested",
            "MULTILINESTRING ((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3))",
            vec![
                (1.0, 1.0, true, true),
                (5.0, 5.0, false, true),
                (11.0, 5.0, false, false),
            ],
        ),
        (
            "adjacent",
            "MULTILINESTRING ((0 0,4 0,4 4,0 4,0 0),(0 2,4 2))",
            vec![
                (2.0, 1.0, true, true),
                (2.0, 3.0, true, true),
                (5.0, 1.0, false, false),
            ],
        ),
        (
            "bridge into an inner hole",
            "MULTILINESTRING ((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3),(0 5,3 5),(3 5,7 5))",
            vec![
                (1.0, 5.0, true, true),
                (5.0, 4.0, false, true),
                (5.0, 6.0, false, true),
            ],
        ),
    ] {
        let source = crate::io::parse_wkt(wkt).unwrap();
        let area = linework(std::slice::from_ref(&source), QProducer::BuildArea);
        let polygons = linework(std::slice::from_ref(&source), QProducer::Polygonize);
        for (x, y, built, polygonized) in queries {
            assert_eq!(area_covers(&area, x, y), built, "{name} area at ({x},{y})");
            assert_eq!(
                area_covers(&polygons, x, y),
                polygonized,
                "{name} polygonize at ({x},{y})"
            );
        }
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native quotient routing")]
fn native_q_linework_selects_the_north_cap_for_both_area_producers() {
    let source = crate::io::parse_wkt("LINESTRING (-135 80,-45 80,45 80,135 80,-135 80)").unwrap();
    for producer in [QProducer::Polygonize, QProducer::BuildArea] {
        let output = linework(std::slice::from_ref(&source), producer);
        assert!(area_covers(&output, 0.0, 90.0));
        assert!(!area_covers(&output, 0.0, 0.0));
        assert!(!area_covers(&output, 0.0, -90.0));
    }
}

#[test]
#[expect(
    clippy::panic_in_result_fn,
    reason = "assertions define the test oracle while Result propagates setup errors"
)]
fn polygonize_full_keeps_a_dangle_on_the_joint_polygon_contact_graph() -> Result<()> {
    let boundary = crate::io::parse_wkt("LINESTRING (0 0, 10 0, 10 10, 0 10, 0 0)")?;
    let dangle = crate::io::parse_wkt("LINESTRING (5 0, 5 -3)")?;
    let full = polygonize_full(&[boundary, dangle])?;
    assert_eq!(full.polygons.len(), 1);
    assert_eq!(full.dangles.len(), 2);
    assert!(full.dangles[0].is_empty());
    assert_eq!(full.dangles[1].len(), 1);
    let Shape::LineString(line) = &full.dangles[1][0] else {
        panic!("the source dangle is a curve");
    };
    assert!(
        line.iter()
            .any(|point| matches!((point.x, point.y), (5.0, -3.0)))
    );
    let shared = line
        .iter()
        .filter(|point| {
            full.polygons.iter().any(|polygon| {
                polygon.any_point(|other| crate::geometry::same_point(other, *point))
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(shared, [crate::geometry::Point::new_raw_xy(5.0, 0.0)]);
    assert!(full.cuts.iter().all(Vec::is_empty));
    assert!(full.invalid_rings.iter().all(Vec::is_empty));
    Ok(())
}

#[test]
#[expect(
    clippy::panic_in_result_fn,
    reason = "assertions define the test oracle while Result propagates setup errors"
)]
fn polygonize_full_does_not_diagnose_a_span_used_by_a_selected_face() -> Result<()> {
    let boundary = crate::io::parse_wkt("LINESTRING (0 0, 10 0, 10 10, 0 10, 0 0)")?;
    let shared_boundary = crate::io::parse_wkt("LINESTRING (0 0, 10 0)")?;
    let full = polygonize_full(&[boundary, shared_boundary])?;
    assert_eq!(full.polygons.len(), 1);
    assert!(full.dangles.iter().all(Vec::is_empty));
    assert!(full.cuts.iter().all(Vec::is_empty));
    assert!(full.invalid_rings.iter().all(Vec::is_empty));
    Ok(())
}

#[test]
#[expect(
    clippy::panic_in_result_fn,
    reason = "assertions define the test oracle while Result propagates setup errors"
)]
fn polygonize_full_distinguishes_duplicate_dangles_from_closed_retraces() -> Result<()> {
    let open = crate::io::parse_wkt("LINESTRING (20 0, 21 0)")?;
    let duplicates = polygonize_full(&[open.clone(), open])?;
    assert!(duplicates.polygons.is_empty());
    assert!(duplicates.invalid_rings.iter().all(Vec::is_empty));
    assert!(duplicates.dangles.iter().all(|row| !row.is_empty()));

    let retraced = crate::io::parse_wkt("LINESTRING (20 0, 21 0, 20 0)")?;
    let invalid = polygonize_full(&[retraced])?;
    assert!(invalid.polygons.is_empty());
    assert!(!invalid.invalid_rings[0].is_empty());
    assert!(invalid.dangles.iter().all(Vec::is_empty));

    let retraced = crate::io::parse_wkt("LINESTRING (20 0, 21 0, 20 0)")?;
    let open = crate::io::parse_wkt("LINESTRING (20 0, 21 0)")?;
    let mixed = polygonize_full(&[retraced, open])?;
    assert_eq!(mixed.invalid_rings[0].len(), 1);
    assert!(mixed.invalid_rings[1].is_empty());
    assert!(mixed.dangles[0].is_empty());
    assert_eq!(mixed.dangles[1].len(), 1);
    Ok(())
}

#[test]
#[expect(
    clippy::panic_in_result_fn,
    reason = "assertions define the test oracle while Result propagates setup errors"
)]
fn geographic_polygonize_full_source_dangle_keeps_its_own_axes() -> Result<()> {
    let boundary = crate::io::parse_wkt("LINESTRING (0 0, 10 0, 10 10, 0 10, 0 0)")?;
    let dangle = crate::io::parse_wkt("LINESTRING ZM (20 0 1 10, 20 1 2 20)")?;
    let frame = GeographicFrame::crs84();
    let context: crate::geometry::SourceArcContext<'_, '_, crate::crs::GeodesicMetric> =
        crate::geometry::SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), None);

    let full = super::exact_geographic_polygonize_full_from_shapes(
        &[&boundary, &dangle],
        false,
        &context,
    )?;

    assert_eq!(full.polygons.len(), 1);
    assert_eq!(full.dangles.len(), 2);
    assert!(full.dangles[0].is_empty());
    let Some(Shape::LineString(line)) = full.dangles[1].first() else {
        return Err(
            GeometryErrorKind::Invalid("Q geographic source dangle is missing".into()).into(),
        );
    };
    let coordinates = line.as_coords();
    assert!(coordinates.axes().has_z());
    assert!(coordinates.axes().has_m());
    let mut points = coordinates
        .iter()
        .map(|point| {
            (
                point.x.to_bits(),
                point.y.to_bits(),
                point.z().map(f64::to_bits),
                point.m().map(f64::to_bits),
            )
        })
        .collect::<Vec<_>>();
    points.sort_unstable();
    assert_eq!(points, [
        (
            20.0_f64.to_bits(),
            0.0_f64.to_bits(),
            Some(1.0_f64.to_bits()),
            Some(10.0_f64.to_bits()),
        ),
        (
            20.0_f64.to_bits(),
            1.0_f64.to_bits(),
            Some(2.0_f64.to_bits()),
            Some(20.0_f64.to_bits()),
        ),
    ]);
    Ok(())
}

#[test]
#[expect(
    clippy::panic_in_result_fn,
    reason = "assertions define the test oracle while Result propagates setup errors"
)]
fn geographic_q_node_and_build_area_bind_through_producer_drawing() -> Result<()> {
    let frame = GeographicFrame::crs84();
    let crossing = crate::io::parse_wkt("MULTILINESTRING ((170 0, -170 0), (180 -1, 180 1))")?;
    let boundary = crate::io::parse_wkt("LINESTRING (0 0, 10 0, 10 10, 0 10, 0 0)")?;
    let context: crate::geometry::SourceArcContext<'_, '_, crate::crs::GeodesicMetric> =
        crate::geometry::SourceArcContext::new(crate::geometry::TopologyDomain::Chart(frame), None);

    let noded = super::exact_geographic_linework_from_shapes(
        &[&crossing],
        QProducer::Node,
        false,
        false,
        &context,
        Space::default(),
    )?;
    assert!(matches!(noded, Shape::MultiLineString(_)));
    assert!(!noded.is_empty());
    assert!(noded.any_point(|point| {
        point.y.to_bits() == 0.0_f64.to_bits()
            && (point.x.to_bits() == 180.0_f64.to_bits()
                || point.x.to_bits() == (-180.0_f64).to_bits())
    }));

    let area = super::exact_geographic_linework_from_shapes(
        &[&boundary],
        QProducer::BuildArea,
        false,
        false,
        &context,
        Space::default(),
    )?;
    assert!(matches!(area, Shape::Polygon(_) | Shape::MultiPolygon(_)));
    assert!(!area.is_empty());
    assert!(area.any_point(|point| {
        point.x.to_bits() == 0.0_f64.to_bits() && point.y.to_bits() == 0.0_f64.to_bits()
    }));
    Ok(())
}
