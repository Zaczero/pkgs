//! Whole-region controls for the actual fixed 4326-to-3857 longitude cut.

use super::*;
use crate::geographic::GeographicFrame;
use crate::geometry::Ring;
use crate::geometry::types::{SurfaceRing, SurfaceSide};

fn transform(tolerance: f64) -> SpaceShapeTransform {
    let source = Space::new(
        Frame::Crs(crs_arc_static("EPSG:4326")),
        GeometryModel::Spherical,
    )
    .unwrap();
    SpaceShapeTransform::new(
        &source,
        Space::planar(Frame::Crs(crs_arc_static("EPSG:3857"))),
        TransformOptions::default(),
        Some(tolerance),
        false,
    )
    .unwrap()
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn straight_mercator_segments_preserve_support_and_direction() {
    let source = Space::new(
        Frame::Crs(crs_arc_static("EPSG:4326")),
        GeometryModel::Chart,
    )
    .unwrap();
    let map = SpaceShapeTransform::new(
        &source,
        Space::planar(Frame::Crs(crs_arc_static("EPSG:3857"))),
        TransformOptions::default(),
        Some(10.0),
        false,
    )
    .unwrap();
    for wkt in [
        "LINESTRING (9.25 45.5,10.45 45.5)",
        "LINESTRING (10.45 45.5,9.25 45.5)",
        "LINESTRING (9.25 46.3,9.25 45.5)",
    ] {
        let input = crate::io::parse_wkt(wkt).unwrap();
        let fast = map.segment_mercator_image(&input).unwrap().unwrap();
        let retained = map.retain_source(&input).unwrap();
        let reference = map.transform_retained(&input, &retained, None).unwrap();
        assert!(fast.covers(&reference).unwrap() && reference.covers(&fast).unwrap());
        let (Shape::LineString(a), Shape::LineString(b)) = (fast, reference) else {
            panic!("expected lines")
        };
        for (x, y) in [
            (a.as_coords().xs(), b.as_coords().xs()),
            (a.as_coords().ys(), b.as_coords().ys()),
        ] {
            assert_eq!(x.first(), y.first());
            assert_eq!(x.last(), y.last());
        }
    }
    let diagonal = crate::io::parse_wkt("LINESTRING (9 45,10 46)").unwrap();
    let Some(Shape::LineString(image)) = map.segment_mercator_image(&diagonal).unwrap() else {
        panic!("ordinary diagonal not refined")
    };
    assert!(image.as_coords().xs().len() > 2);
    for wkt in [
        "LINESTRING (179 45,-179 45)",
        "LINESTRING Z (9 45 1,10 45 2)",
        "LINESTRING (9 45,9 90)",
    ] {
        assert!(
            map.segment_mercator_image(&crate::io::parse_wkt(wkt).unwrap())
                .unwrap()
                .is_none()
        );
    }
}

fn ring(interior: SurfaceSide, points: &[[f64; 4]]) -> SurfaceRing {
    let points = points
        .iter()
        .map(|&[x, y, z, m]| Point::new_raw_axes(x, y, ZOrdinate(Some(z)), MOrdinate(Some(m))))
        .collect::<Vec<_>>();
    SurfaceRing::new(
        Ring::try_from_closed(CoordSeq::try_from_points(&points).unwrap()).unwrap(),
        interior,
    )
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn fixed_mercator_preserves_literal_planar_support_instead_of_a_short_seam_route() {
    let source = Space::planar(Frame::Crs(crs_arc_static("EPSG:4326")));
    let transform = SpaceShapeTransform::new(
        &source,
        Space::planar(Frame::Crs(crs_arc_static("EPSG:3857"))),
        TransformOptions::default(),
        Some(0.0),
        false,
    )
    .unwrap();
    assert!(transform.coordinates.is_raw_web_mercator_forward());
    let input =
        crate::io::parse_wkt("POLYGON ((170 -60, -170 -60, -170 60, 170 60, 170 -60))").unwrap();
    assert!(
        input
            .covers(&Shape::Point(Point::new_raw_xy(0.0, 0.0)))
            .unwrap()
    );
    let output = transform.transform(&input).unwrap();
    let Shape::Polygon(polygon) = &output else {
        panic!("a literal planar rectangle remains one rectangle across Greenwich");
    };
    assert_eq!(polygon.shell().unwrap().len(), 5);
    assert!(
        output
            .covers(&Shape::Point(Point::new_raw_xy(0.0, 0.0)))
            .unwrap()
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn fixed_mercator_rejects_planar_support_touching_the_domain_boundary() {
    let source = Space::planar(Frame::Crs(crs_arc_static("EPSG:4326")));
    let transform = SpaceShapeTransform::new(
        &source,
        Space::planar(Frame::Crs(crs_arc_static("EPSG:3857"))),
        TransformOptions::default(),
        Some(100.0),
        false,
    )
    .unwrap();
    let input = crate::io::parse_wkt("POLYGON ((-10 80, 10 80, 10 90, -10 90, -10 80))").unwrap();
    assert!(matches!(
        transform.transform(&input).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::ProjectionDomain(_))
    ));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn fixed_mercator_opens_native_chart_banks_with_original_cut_fields() {
    let source = Space::new(
        Frame::Crs(crs_arc_static("EPSG:4326")),
        GeometryModel::Chart,
    )
    .unwrap();
    let transform = SpaceShapeTransform::new(
        &source,
        Space::planar(Frame::Crs(crs_arc_static("EPSG:3857"))),
        TransformOptions::default(),
        Some(100.0),
        false,
    )
    .unwrap();
    let input = Shape::Polygon(Polygon::surface(
        ring(SurfaceSide::Left, &[
            [170.0, -60.0, 0.0, 0.0],
            [-170.0, -60.0, 20.0, 40.0],
            [-170.0, 60.0, 40.0, 80.0],
            [170.0, 60.0, 60.0, 120.0],
            [170.0, -60.0, 0.0, 0.0],
        ]),
        Vec::new(),
    ));
    let output = transform.transform(&input).unwrap();
    let Shape::MultiPolygon(polygons) = &output else {
        panic!("the native Chart seam must open into two finite planar banks");
    };
    assert_eq!(polygons.len(), 2);
    let bank = transform
        .coordinates
        .map_sample_xy(Point::new_raw_xy(180.0, 0.0))
        .unwrap()
        .x;
    let mut seen = [[false; 2]; 2];
    for polygon in polygons.iter() {
        let shell = polygon.shell().unwrap();
        let west = shell.iter().next().unwrap().x.is_sign_negative();
        for point in shell {
            assert_eq!(point.x.is_sign_negative(), west);
            assert!(point.x.is_finite() && point.y.is_finite());
            if point.x.abs().to_bits() == bank.to_bits() {
                let south = point.y < 0.0;
                let (z, m) = if south { (10.0, 20.0) } else { (50.0, 100.0) };
                // The cut bisects these symmetric original parallel paths.
                assert!((point.z().unwrap() - z).abs() < 1.0e-6);
                assert!((point.m().unwrap() - m).abs() < 1.0e-6);
                seen[usize::from(south)][usize::from(west)] = true;
            }
        }
    }
    assert!(seen.into_iter().flatten().all(std::convert::identity));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
fn fixed_mercator_rejects_selected_chart_poles_before_unfolding_ports() {
    let source = Space::new(
        Frame::Crs(crs_arc_static("EPSG:4326")),
        GeometryModel::Chart,
    )
    .unwrap();
    let transform = SpaceShapeTransform::new(
        &source,
        Space::planar(Frame::Crs(crs_arc_static("EPSG:3857"))),
        TransformOptions::default(),
        Some(100.0),
        false,
    )
    .unwrap();
    assert!(matches!(
        transform
            .transform(&Shape::Polygon(Polygon::full()))
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::ProjectionDomain(_))
    ));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical and PROJ FFI")]
fn fixed_mercator_keeps_retraced_curve_occurrences_and_separate_cut_fields() {
    for model in [GeometryModel::Chart, GeometryModel::Spherical] {
        let source = Space::new(Frame::Crs(crs_arc_static("EPSG:4326")), model).unwrap();
        let transform = SpaceShapeTransform::new(
            &source,
            Space::planar(Frame::Crs(crs_arc_static("EPSG:3857"))),
            TransformOptions::default(),
            Some(0.0),
            false,
        )
        .unwrap();
        let input =
            crate::io::parse_wkt("LINESTRING ZM (170 0 0 0, -170 0 100 1000, 170 0 200 2000)")
                .unwrap();
        let output = transform.transform(&input).unwrap();
        let Shape::MultiLineString(parts) = output else {
            panic!("the ordered retrace has three continuous fixed-cut parts");
        };
        assert_eq!(parts.len(), 3);
        let first = parts[0].as_coords();
        let middle = parts[1].as_coords();
        let last = parts[2].as_coords();
        let endpoints = [
            (first.point_at(0), 0.0, 0.0),
            (first.point_at(first.len() - 1), 50.0, 500.0),
            (middle.point_at(0), 50.0, 500.0),
            (middle.point_at(middle.len() - 1), 150.0, 1500.0),
            (last.point_at(0), 150.0, 1500.0),
            (last.point_at(last.len() - 1), 200.0, 2000.0),
        ];
        for (point, z, m) in endpoints {
            assert!((point.z().unwrap() - z).abs() < 1.0e-6);
            assert!((point.m().unwrap() - m).abs() < 1.0e-6);
        }
        assert!(first.xs().iter().all(|&x| x > 0.0));
        assert!(middle.xs().iter().all(|&x| x < 0.0));
        assert!(last.xs().iter().all(|&x| x > 0.0));
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical and PROJ FFI")]
fn fixed_mercator_opens_a_crossing_hole_and_preserves_original_cut_fields() {
    let input = Shape::Polygon(Polygon::surface(
        ring(SurfaceSide::Left, &[
            [170.0, -60.0, 0.0, 0.0],
            [-170.0, -60.0, 20.0, 40.0],
            [-170.0, 60.0, 40.0, 80.0],
            [170.0, 60.0, 60.0, 120.0],
            [170.0, -60.0, 0.0, 0.0],
        ]),
        // Both boundaries run counterclockwise around their small seam
        // regions. A hole excludes the side opposite its polygon interior.
        vec![ring(SurfaceSide::Right, &[
            [175.0, -5.0, 200.0, 400.0],
            [-175.0, -5.0, 220.0, 440.0],
            [-175.0, 5.0, 240.0, 480.0],
            [175.0, 5.0, 260.0, 520.0],
            [175.0, -5.0, 200.0, 400.0],
        ])],
    ));
    let selected_sites = [
        (Point::new_raw_xy(179.0, 10.0), true),
        (Point::new_raw_xy(-179.0, 10.0), true),
        (Point::new_raw_xy(179.0, 0.0), false),
        (Point::new_raw_xy(0.0, 0.0), false),
        // Inside the original normal-sphere curve but outside its vertex-to-seam chord.
        (Point::new_raw_xy(175.0, -60.24), true),
    ];
    for &(point, selected) in &selected_sites {
        assert_eq!(
            crate::geometry::spherical_relate(
                &input,
                &Shape::Point(point),
                GeographicFrame::crs84(),
            )
            .unwrap()
            .is_covers(),
            selected,
            "the original selected surface must contain the shell and exclude the small hole",
        );
    }
    let transform = transform(100.0);
    assert!(transform.coordinates.is_raw_web_mercator_forward());
    let output = transform.transform(&input).unwrap();
    assert!(output.axes().has_z() && output.axes().has_m());
    let Shape::MultiPolygon(polygons) = &output else {
        panic!("the two projection banks produce two finite polygon parts");
    };
    assert_eq!(polygons.len(), 2);
    let bank_x = transform
        .coordinates
        .map_sample_xy(Point::new_raw_xy(180.0, 0.0))
        .unwrap()
        .x;
    let partition_y = transform
        .coordinates
        .map_sample_xy(Point::new_raw_xy(0.0, 30.0))
        .unwrap()
        .y;
    let mut seen = [[false; 2]; 4];
    for polygon in polygons.iter() {
        assert!(
            polygon.holes().len() == 0,
            "the crossing source hole opens into a notch on each bank"
        );
        let shell = polygon.shell().unwrap();
        let side = shell.iter().next().unwrap().x.is_sign_negative();
        for point in shell {
            assert!(point.x.is_finite() && point.y.is_finite());
            assert_eq!(point.x.is_sign_negative(), side);
            if point.x.abs().to_bits() != bank_x.to_bits() {
                continue;
            }
            let (index, expected) = match (point.y.abs() > partition_y, point.y < 0.0) {
                (true, true) => (0, (10.0, 20.0)),
                (true, false) => (1, (50.0, 100.0)),
                (false, true) => (2, (210.0, 420.0)),
                (false, false) => (3, (250.0, 500.0)),
            };
            // Symmetric original arcs split their CRS-ellipsoid arclength in
            // half. The allowance is for numerical native-to-original inversion,
            // not interpolation along the projected chord.
            assert!((point.z().unwrap() - expected.0).abs() < 1.0e-6);
            assert!((point.m().unwrap() - expected.1).abs() < 1.0e-6);
            seen[index][usize::from(side)] = true;
        }
    }
    assert!(seen.into_iter().flatten().all(std::convert::identity));
    for (point, selected) in selected_sites {
        let mapped = transform.coordinates.map_sample_xy(point).unwrap();
        assert_eq!(output.covers(&Shape::Point(mapped)).unwrap(), selected);
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical and PROJ FFI")]
fn fixed_mercator_keeps_a_written_seam_vertex_literal_on_both_banks() {
    let input = Shape::Polygon(Polygon::surface(
        ring(SurfaceSide::Left, &[
            [170.0, -60.0, 0.0, 0.0],
            [180.0, -61.0, 777.0, 999.0],
            [-170.0, -60.0, 20.0, 40.0],
            [-170.0, 60.0, 40.0, 80.0],
            [170.0, 60.0, 60.0, 120.0],
            [170.0, -60.0, 0.0, 0.0],
        ]),
        Vec::new(),
    ));
    let transform = transform(100.0);
    assert!(transform.coordinates.is_raw_web_mercator_forward());
    let output = transform.transform(&input).unwrap();
    let Shape::MultiPolygon(polygons) = output else {
        panic!("a stored seam vertex is admitted on both finite parts");
    };
    assert_eq!(polygons.len(), 2);
    let y = transform
        .coordinates
        .map_sample_xy(Point::new_raw_xy(180.0, -61.0))
        .unwrap()
        .y;
    let mut seen = [false; 2];
    for polygon in polygons.iter() {
        for point in polygon.shell().unwrap() {
            if point.y.to_bits() == y.to_bits() {
                assert_eq!(point.z().unwrap().to_bits(), 777.0_f64.to_bits());
                assert_eq!(point.m().unwrap().to_bits(), 999.0_f64.to_bits());
                seen[usize::from(point.x.is_sign_negative())] = true;
            }
        }
    }
    assert_eq!(seen, [true; 2]);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical and PROJ FFI")]
fn fixed_mercator_retains_a_charged_cut_base_when_optional_allowance_is_exhausted() {
    use crate::geometry::generated_budget::GENERATED_ITEM_LIMIT;
    use crate::geometry::space_conversion::regions::FieldDemand;

    let polygon = Polygon::surface(
        ring(SurfaceSide::Left, &[
            [170.0, -60.0, 0.0, 0.0],
            [-170.0, -60.0, 20.0, 40.0],
            [-170.0, 60.0, 40.0, 80.0],
            [170.0, 60.0, 60.0, 120.0],
            [170.0, -60.0, 0.0, 0.0],
        ]),
        Vec::new(),
    );
    let transform = transform(0.0);
    let source = RetainedSphericalSource::build(
        &[Shape::Polygon(polygon.clone())],
        GeographicFrame::crs84(),
        None,
    )
    .unwrap();
    let mut budget = ExpansionBudget::new("to_space", "generated records");
    let limit = GENERATED_ITEM_LIMIT;
    budget.add(limit).unwrap();
    let metric_access = || transform.source_metric();
    let context =
        SourceArcContext::new(transform.coordinates.source_domain(), Some(&metric_access));
    transform
        .coordinates
        .with_request(|coordinates| {
            let prepared = regions::prepare_region(
                polygon.axes(),
                regions::CanonicalRegion::Spherical(std::sync::Arc::new(source)),
                coordinates,
                &context,
                transform.precision().unwrap(),
                &super::super::RequestedImage::Whole,
                FieldDemand::NodeAttributes,
                &mut budget,
            )
            .unwrap();
            let prepared = regions::admit_base(
                prepared,
                &context,
                transform.precision().unwrap(),
                &mut budget,
            )
            .unwrap()
            .expect_admitted("the complete original projection banks must admit");
            let prepared_records = budget.used();
            assert!(
                prepared_records > limit,
                "the published base is actually counted"
            );
            assert_eq!(
                budget.remaining(),
                0,
                "mandatory credits do not mint optional work"
            );
            let output = regions::map_members(
                prepared,
                &[SourceMember::Polygon(&polygon)],
                &context,
                transform.precision().unwrap(),
                &mut budget,
            )
            .unwrap()
            .expect_admitted("optional refinement must retain the valid counted base")
            .pop()
            .expect("one original polygon recipient");
            assert_eq!(budget.used(), prepared_records);
            assert_eq!(budget.remaining(), 0);
            assert!(output.axes().has_z() && output.axes().has_m());
            let Shape::MultiPolygon(polygons) = output else {
                panic!("the complete valid base retains both projection banks");
            };
            assert_eq!(polygons.len(), 2);
            for polygon in polygons.iter() {
                assert_eq!(
                    polygon.shell().unwrap().iter().count(),
                    5,
                    "the closed base retains the four corners but no straight proof splits"
                );
                assert!(
                    polygon
                        .shell()
                        .unwrap()
                        .iter()
                        .all(|point| point.x.is_finite() && point.y.is_finite())
                );
            }
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical and PROJ FFI")]
fn fixed_mercator_rejects_selected_poles_even_with_finite_stored_vertices() {
    let cap = Polygon::surface(
        SurfaceRing::new(
            Ring::closed(
                [0.0, 90.0, 180.0, -90.0, 0.0]
                    .map(|x| Point::new_raw_xy(x, 80.0))
                    .to_vec(),
            )
            .unwrap(),
            SurfaceSide::Left,
        ),
        Vec::new(),
    );
    let transform = transform(100.0);
    assert!(transform.coordinates.is_raw_web_mercator_forward());
    for polygon in [Polygon::full(), cap] {
        let error = transform.transform(&Shape::Polygon(polygon)).unwrap_err();
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::ProjectionDomain(_)),
        ));
    }
}
