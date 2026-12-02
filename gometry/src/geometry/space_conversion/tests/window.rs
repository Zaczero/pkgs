//! Original-support restrictions before coordinate execution and field resolution.

use super::*;
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{Bounds, Ring};

fn mercator_window_transform(model: GeometryModel, tolerance: f64) -> SpaceShapeTransform {
    SpaceShapeTransform::new(
        &Space::new(Frame::Crs(crs_arc_static("EPSG:4326")), model).unwrap(),
        Space::planar(Frame::Crs(crs_arc_static("EPSG:3857"))),
        TransformOptions::default(),
        Some(tolerance),
        false,
    )
    .unwrap()
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute PROJ FFI")]
fn retained_planar_source_keeps_original_fields_across_independent_windows() {
    let transform = mercator_window_transform(GeometryModel::Planar, 100.0);
    let input = crate::io::parse_wkt("LINESTRING ZM (-10 -10 0 0,10 10 100 1000)").unwrap();
    let source = transform.retain_source(&input).unwrap();
    for (minimum, maximum, z, m) in [
        (-5.0, 0.0, [25.0, 50.0], [250.0, 500.0]),
        (0.0, 5.0, [50.0, 75.0], [500.0, 750.0]),
        (-5.0, 0.0, [25.0, 50.0], [250.0, 500.0]),
    ] {
        let bounds = crate::geometry::Bounds::new_raw(minimum, minimum, maximum, maximum);
        let Shape::LineString(line) = transform
            .transform_retained(&input, &source, Some(&[bounds]))
            .unwrap()
        else {
            panic!("the retained original line has a nonempty interval in this window");
        };
        let coordinates = line.as_coords();
        let ends = [
            coordinates.point_at(0),
            coordinates.point_at(coordinates.len().wrapping_sub(1)),
        ];
        assert_eq!(ends.map(Point::z), z.map(Some));
        assert_eq!(ends.map(Point::m), m.map(Some));
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CRS admission through PROJ FFI")]
fn retained_window_conversion_keeps_the_cut_fields_with_no_optional_allowance() {
    let transform = mercator_window_transform(GeometryModel::Planar, 0.01);
    let input = crate::io::parse_wkt("LINESTRING ZM (-10 -10 0 0,10 10 100 1000)").unwrap();
    let source = transform.retain_source(&input).unwrap();
    let bounds = crate::geometry::Bounds::new_raw(-5.0, -5.0, 0.0, 0.0);
    let mut budget = source.invocation_budget();
    budget.add(budget.remaining()).unwrap();
    let Shape::LineString(limited) = transform
        .transform_retained_with_budget(&input, &source, Some(&[bounds]), budget)
        .unwrap()
    else {
        panic!("exhausting optional work retains the valid required cut line");
    };
    // The limited invocation must not retire the original or carry its exhausted
    // allowance into a fresh invocation of the same cut.
    let Shape::LineString(refined) = transform
        .transform_retained(&input, &source, Some(&[bounds]))
        .unwrap()
    else {
        panic!("the retained original line still supplies the selected interval");
    };
    assert!(limited.as_coords().len() < refined.as_coords().len());
    for image in [&limited, &refined] {
        let coordinates = image.as_coords();
        let [first, last] =
            [0, coordinates.len().wrapping_sub(1)].map(|index| coordinates.point_at(index));
        for (point, source, z, m) in [(first, -5.0, 25.0, 250.0), (last, 0.0, 50.0, 500.0)] {
            let expected = transform
                .coordinates
                .map_sample_xy(Point::new_raw_xy(source, source))
                .unwrap();
            assert_eq!([point.x, point.y], [expected.x, expected.y]);
            assert_eq!([point.z(), point.m()], [Some(z), Some(m)]);
        }
    }
}

#[rstest::rstest]
#[case::forward("LINESTRING ZM(120 0 3 17,30 -70 9 29)", [3.0,9.0], [17.0,29.0])]
#[case::reverse("LINESTRING ZM(30 -70 9 29,120 0 3 17)", [9.0,3.0], [29.0,17.0])]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute native spherical construction or PROJ"
)]
fn retained_oblique_horizon_curve_preserves_fields_and_row_accounts(
    #[case] input: &str,
    #[case] z: [f64; 2],
    #[case] m: [f64; 2],
) {
    let source_space = Space::new(
        Frame::Crs("+proj=longlat +R=6371000 +type=crs".into()),
        GeometryModel::Spherical,
    )
    .unwrap();
    let tolerance = 100.0;
    let transform = SpaceShapeTransform::new(
        &source_space,
        Space::planar(Frame::Crs(
            "+proj=ortho +lon_0=30 +lat_0=20 +R=6371000 +type=crs".into(),
        )),
        TransformOptions::default(),
        Some(tolerance),
        false,
    )
    .unwrap();
    let input = crate::io::parse_wkt(input).unwrap();
    let retained = transform.retain_source(&input).unwrap();
    let mut qualified_counts = Vec::new();
    for output in [
        transform.transform(&input).unwrap(),
        transform
            .transform_retained(&input, &retained, None)
            .unwrap(),
    ] {
        let Shape::LineString(line) = output else {
            panic!("the finite original horizon arc must survive as a line");
        };
        let coordinates = line.as_coords();
        qualified_counts.push(coordinates.len());
        assert!(
            coordinates.len() > 2,
            "the curved image requires actual interior publication"
        );
        let ends = [
            coordinates.point_at(0),
            coordinates.point_at(coordinates.len().wrapping_sub(1)),
        ];
        assert_eq!(ends.map(Point::z), z.map(Some));
        assert_eq!(ends.map(Point::m), m.map(Some));
        for point in coordinates.points() {
            // This whole source arc lies on the orthographic horizon circle.
            // Check native positions within one percent of the requested
            // 100-metre positional objective, independently of chord sagitta.
            assert!((point.x.hypot(point.y) - 6_371_000.0).abs() < tolerance * 0.01);
            assert!(point.z().is_some_and(|z| (3.0..=9.0).contains(&z)));
            assert!(point.m().is_some_and(|m| (17.0..=29.0).contains(&m)));
        }
    }
    let mut spent = retained.invocation_budget();
    spent.add(spent.remaining()).unwrap();
    let coarse = transform
        .transform_retained_with_budget(&input, &retained, None, spent)
        .unwrap();
    let Shape::LineString(coarse) = coarse else {
        panic!("exhausted optional quality retains the admitted original horizon curve");
    };
    let coordinates = coarse.as_coords();
    assert!(
        qualified_counts
            .iter()
            .all(|&count| coordinates.len() < count),
        "the spent account suppresses optional positional growth"
    );
    let ends = [
        coordinates.point_at(0),
        coordinates.point_at(coordinates.len().wrapping_sub(1)),
    ];
    assert_eq!(ends.map(Point::z), z.map(Some));
    assert_eq!(ends.map(Point::m), m.map(Some));
    assert!(
        coordinates.points().all(|point| {
            (point.x.hypot(point.y) - 6_371_000.0).abs() < tolerance * 0.01
                && point.z().is_some_and(|z| (3.0..=9.0).contains(&z))
                && point.m().is_some_and(|m| (17.0..=29.0).contains(&m))
        }),
        "input-sized native events retain genuine positions and independent fields"
    );
}

#[rstest::rstest]
#[case::chart(GeometryModel::Chart)]
#[case::spherical(GeometryModel::Spherical)]
#[cfg_attr(miri, ignore = "Miri cannot execute native construction or PROJ FFI")]
fn retained_geographic_window_union_has_one_original_source_and_selected_image(
    #[case] model: GeometryModel,
) {
    let transform = mercator_window_transform(model, 100.0);
    let full = Shape::Polygon(Polygon::full());
    let source = transform.retain_source(&full).unwrap();
    let windows = [
        crate::geometry::Bounds::new_raw(-180.0, -5.0, -170.0, 5.0),
        crate::geometry::Bounds::new_raw(170.0, -5.0, 180.0, 5.0),
    ];
    let output = transform
        .transform_retained(&full, &source, Some(&windows))
        .unwrap();
    for (longitude, latitude, selected) in [
        (-175.0, 0.0, true),
        (175.0, 0.0, true),
        (0.0, 0.0, false),
        (-175.0, 6.0, false),
        (175.0, -6.0, false),
    ] {
        let point = transform
            .coordinates
            .map_sample_xy(Point::new_raw_xy(longitude, latitude))
            .unwrap();
        assert_eq!(output.covers(&Shape::Point(point)).unwrap(), selected);
    }
    let point = crate::io::parse_wkt("LINESTRING (180 0,180 0)").unwrap();
    let source = transform.retain_source(&point).unwrap();
    assert_eq!(
        transform
            .transform_retained(&point, &source, Some(&windows))
            .unwrap(),
        Shape::Point(
            transform
                .coordinates
                .map_sample_xy(Point::new_raw_xy(180.0, 0.0))
                .unwrap()
        ),
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native construction or PROJ FFI")]
fn bounded_full_sphere_restricts_selected_poles_before_mercator() {
    let transform = mercator_window_transform(GeometryModel::Spherical, 100.0);
    let full = Shape::Polygon(Polygon::full());
    transform.transform(&full).unwrap_err();
    let window = crate::geometry::Bounds::new_raw(-10.0, -10.0, 10.0, 10.0);
    let output = transform.transform_window(&full, window).unwrap();
    for (longitude, latitude, selected) in [
        (0.0, 0.0, true),
        (-9.0, 9.0, true),
        (9.0, -9.0, true),
        (11.0, 0.0, false),
        (0.0, -11.0, false),
    ] {
        let point = transform
            .coordinates
            .map_sample_xy(Point::new_raw_xy(longitude, latitude))
            .unwrap();
        assert_eq!(output.covers(&Shape::Point(point)).unwrap(), selected);
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native construction or PROJ FFI")]
fn geographic_windows_keep_closed_areal_line_and_point_contacts() {
    let octant = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(
            Ring::closed(vec![
                Point::new_raw_xy(0.0, 0.0),
                Point::new_raw_xy(90.0, 0.0),
                Point::new_raw_xy(0.0, 90.0),
                Point::new_raw_xy(0.0, 0.0),
            ])
            .unwrap(),
            SurfaceSide::Left,
        ),
        Vec::new(),
    ));
    for model in [GeometryModel::Chart, GeometryModel::Spherical] {
        let transform = mercator_window_transform(model, 100.0);
        let line = transform
            .transform_window(
                &octant,
                crate::geometry::Bounds::new_raw(-10.0, -10.0, 0.0, 10.0),
            )
            .unwrap();
        assert!(matches!(line, Shape::LineString(_)));
        for (latitude, selected) in [
            (-1.0, false),
            (0.0, true),
            (5.0, true),
            (10.0, true),
            (11.0, false),
        ] {
            let point = transform
                .coordinates
                .map_sample_xy(Point::new_raw_xy(0.0, latitude))
                .unwrap();
            assert_eq!(line.covers(&Shape::Point(point)).unwrap(), selected);
        }
        let point = transform
            .transform_window(
                &octant,
                crate::geometry::Bounds::new_raw(-10.0, -10.0, 0.0, 0.0),
            )
            .unwrap();
        assert_eq!(point, Shape::Point(Point::new_raw_xy(0.0, 0.0)));
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native construction or PROJ FFI")]
fn spherical_latitude_cuts_keep_original_fields_and_two_input_sized_crossings() {
    use crate::geometry::generated_budget::GENERATED_ITEM_LIMIT;
    use crate::geometry::space_conversion::regions::FieldDemand;

    let transform = mercator_window_transform(GeometryModel::Spherical, 100_000.0);
    let input = crate::io::parse_wkt("LINESTRING ZM (-60 30 0 0,60 30 100 1000)").unwrap();
    let window = crate::geometry::Bounds::new_raw(-70.0, 45.0, 70.0, 60.0);
    let domain = transform.coordinates.source_domain();
    let TopologyDomain::Spherical(frame) = domain else {
        unreachable!()
    };
    let source = RetainedSphericalSource::build(std::slice::from_ref(&input), frame, None).unwrap();
    let mut budget = ExpansionBudget::new("to_space", "generated records");
    let publication_allowance = 8;
    let prior = GENERATED_ITEM_LIMIT - publication_allowance;
    budget.add(prior).unwrap();
    let metric_access = || transform.source_metric();
    let context = SourceArcContext::new(domain, Some(&metric_access as &_));
    transform.coordinates.with_request(|coordinates| {
    let prepared = budget.with_reserved(publication_allowance, |budget| regions::prepare_windows(
        regions::CanonicalRegion::Spherical(std::sync::Arc::new(source)),
        &[window],
        input.axes(),
        coordinates,
        &context,
        transform.precision().unwrap(),
        &super::super::RequestedImage::Whole,
        FieldDemand::NodeAttributes,
        budget,
    ))
    .unwrap();
    assert_eq!(budget.used(), prior, "SourceChart preparation publishes no records");
    let Shape::LineString(output) = publish_prepared(
        &transform, &input, prepared, &mut budget,
    ).unwrap() else {
        panic!(
            "the original great-circle interior, not its endpoint chart chord, enters the window"
        );
    };
    let coords = output.as_coords();
    assert!(coords.len() >= 3);
    let first = coords.point_at(0);
    let last = coords.point_at(coords.len().wrapping_sub(1));
    assert!(first.z().is_some_and(|z| z > 0.0 && z < 50.0));
    assert!(last.z().is_some_and(|z| z > 50.0 && z < 100.0));
    assert!(first.m().is_some_and(|m| m > 0.0 && m < 500.0));
    assert!(last.m().is_some_and(|m| m > 500.0 && m < 1000.0));
    let boundary = transform
        .coordinates
        .map_sample_xy(Point::new_raw_xy(0.0, 45.0))
        .unwrap()
        .y;
    assert_eq!(first.y, boundary);
    assert_eq!(last.y, boundary);
    assert!((0..coords.len()).any(|index| coords.point_at(index).y > boundary));
    assert_eq!(budget.used(), prior.wrapping_add(coords.len()));
    Ok(())
    }).unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native construction or PROJ FFI")]
fn spherical_window_seam_curves_keep_one_original_component_bank() {
    let transform = mercator_window_transform(GeometryModel::Spherical, 100.0);
    let window = crate::geometry::Bounds::new_raw(-180.0, -80.0, 180.0, 80.0);
    for (wkt, positive) in [
        ("LINESTRING (180 -60,-180 60)", true),
        ("LINESTRING (-180 -60,180 60)", false),
    ] {
        let input = crate::io::parse_wkt(wkt).unwrap();
        let Shape::LineString(output) = transform.transform_window(&input, window).unwrap() else {
            panic!("one original seam component keeps one continuous line image");
        };
        let coords = output.as_coords();
        let expected = transform
            .coordinates
            .map_sample_xy(Point::new_raw_xy(
                if positive { 180.0 } else { -180.0 },
                0.0,
            ))
            .unwrap()
            .x;
        for index in 0..coords.len() {
            assert_eq!(coords.point_at(index).x, expected);
        }
        assert!(
            coords.len() > 2,
            "the seam curve crosses native chart boundaries"
        );
        let mut ys = (0..coords.len()).map(|index| coords.point_at(index).y);
        let first = ys.next().unwrap();
        let actual = ys.fold([first, first], |[lo, hi], y| [lo.min(y), hi.max(y)]);
        let expected = [-60.0, 60.0].map(|y| {
            transform
                .coordinates
                .map_sample_xy(Point::new_raw_xy(if positive { 180.0 } else { -180.0 }, y))
                .unwrap()
                .y
        });
        assert_eq!(actual, expected);
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native construction or PROJ FFI")]
fn bounded_geographic_points_choose_the_visible_seam_bank_but_planar_stays_literal() {
    for model in [
        GeometryModel::Planar,
        GeometryModel::Chart,
        GeometryModel::Spherical,
    ] {
        let transform = mercator_window_transform(model, 100.0);
        for (longitude, window, expected_longitude) in [
            (
                -180.0,
                crate::geometry::Bounds::new_raw(170.0, -5.0, 180.0, 5.0),
                180.0,
            ),
            (
                180.0,
                crate::geometry::Bounds::new_raw(-180.0, -5.0, -170.0, 5.0),
                -180.0,
            ),
        ] {
            let output = transform
                .transform_window(&Shape::Point(Point::new_raw_xy(longitude, 0.0)), window)
                .unwrap();
            if model == GeometryModel::Planar {
                assert!(output.is_empty());
            } else {
                let expected = Shape::Point(
                    transform
                        .coordinates
                        .map_sample_xy(Point::new_raw_xy(expected_longitude, 0.0))
                        .unwrap(),
                );
                assert_eq!(output, expected);
                let collapsed = |x, y| {
                    Shape::LineString(
                        LineSeq::try_new(
                            CoordSeq::try_from_points(&[Point::new_raw_xy(x, y); 2]).unwrap(),
                        )
                        .unwrap(),
                    )
                };
                assert_eq!(
                    transform
                        .transform_window(&collapsed(longitude, 0.0), window)
                        .unwrap(),
                    expected
                );
                let corner = Bounds::new_raw(window.minx(), 0.0, window.maxx(), window.maxy());
                assert_eq!(
                    transform
                        .transform_window(&collapsed(longitude, 0.0), corner)
                        .unwrap(),
                    expected
                );
                for outside in [collapsed(longitude, 6.0), collapsed(0.0, 0.0)] {
                    assert!(
                        transform
                            .transform_window(&outside, window)
                            .unwrap()
                            .is_empty()
                    );
                }
            }
        }
    }
}
