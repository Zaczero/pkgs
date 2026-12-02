//! Whole-value contacts and independent original-recipient field scopes.

use super::super::regions::FieldDemand;
use super::*;
use crate::geometry::SourceEnvelope;

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CRS metadata through PROJ FFI")]
fn shared_refinement_charges_every_serialized_region_occurrence() {
    let source = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
    let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3413")));
    let transform = SpaceShapeTransform::new(
        &source,
        target,
        TransformOptions::default(),
        Some(50_000.0),
        false,
    )
    .unwrap();
    for wkt in [
        "GEOMETRYCOLLECTION(\
         POLYGON((-20 40,20 40,20 50,-20 50,-20 40)),\
         LINESTRING(60 30,80 40))",
        "GEOMETRYCOLLECTION(\
         POLYGON((-20 40,20 40,20 50,-20 50,-20 40)),\
         POLYGON((-20 50,20 50,20 60,-20 60,-20 50)))",
    ] {
        let input = crate::io::parse_wkt(wkt).unwrap();
        let retained = transform.retain_source(&input).unwrap();
        let original = retained.original().unwrap().clone();
        let mut work = ExpansionBudget::new("to_space", "generated records");
        let context = SourceArcContext::cartesian();
        transform
            .coordinates
            .with_request(|coordinates| {
                let proposal = regions::prepare_region(
                    input.axes(),
                    original,
                    coordinates,
                    &context,
                    transform.precision()?,
                    &super::super::RequestedImage::Whole,
                    FieldDemand::NodeAttributes,
                    &mut work,
                )?;
                let output = publish_prepared(&transform, &input, proposal, &mut work)?;
                let Shape::GeometryCollection(members) = output else {
                    panic!("the independent original recipients retain their collection");
                };
                let mut records = 0_usize;
                let mut refined_region = false;
                for member in &members {
                    match member {
                        Shape::Polygon(polygon) => {
                            let count = polygon.shell().unwrap().len();
                            refined_region |= count > 5;
                            records = records.wrapping_add(count);
                        },
                        Shape::LineString(line) => {
                            records = records.wrapping_add(line.as_coords().len());
                        },
                        Shape::Point(_)
                        | Shape::MultiPoint(_)
                        | Shape::MultiLineString(_)
                        | Shape::MultiPolygon(_)
                        | Shape::GeometryCollection(_)
                        | Shape::Empty(..) => {
                            panic!("regular disjoint or adjacent members keep their native kinds")
                        },
                        Shape::Extended(_) => {
                            unreachable!("test fixtures hold simple features only")
                        },
                    }
                }
                assert!(
                    refined_region,
                    "curved latitude boundaries must exercise inserted samples: {wkt}"
                );
                assert_eq!(
                    work.used(),
                    records,
                    "all serialized copies are counted: {wkt}"
                );
                Ok(())
            })
            .unwrap();
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CRS metadata through PROJ FFI")]
fn restricted_chart_recipients_keep_their_own_occupied_seam_bank() {
    let source = Space::new(
        Frame::Crs(crs_arc_static("OGC:CRS84")),
        GeometryModel::Chart,
    )
    .unwrap();
    let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
    let transform = SpaceShapeTransform::new(
        &source,
        target,
        TransformOptions::default(),
        Some(100.0),
        false,
    )
    .unwrap();
    let input = crate::io::parse_wkt(
        "GEOMETRYCOLLECTION(\
         POLYGON((170 -10,180 -10,180 10,170 10,170 -10)),\
         POLYGON((-180 -10,-170 -10,-170 10,-180 10,-180 -10)))",
    )
    .unwrap();
    let retained = transform.retain_source(&input).unwrap();
    let windows = [
        crate::geometry::Bounds::new_raw(-180.0, -5.0, -170.0, 5.0),
        crate::geometry::Bounds::new_raw(170.0, -5.0, 180.0, 5.0),
    ];
    let output = transform
        .transform_retained(&input, &retained, Some(&windows))
        .unwrap();
    let Shape::GeometryCollection(members) = output else {
        panic!("the independent original recipients retain their collection");
    };
    assert_eq!(members.len(), 2);
    for (member, positive) in members.iter().zip([true, false]) {
        let Shape::Polygon(polygon) = member else {
            panic!("another recipient's bank must not add a residual line");
        };
        assert!(polygon.shell().unwrap().iter().all(|point| {
            if positive {
                point.x > 0.0
            } else {
                point.x < 0.0
            }
        }));
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CRS metadata through PROJ FFI")]
fn incident_point_and_curve_share_xy_without_combining_original_fields() {
    let source = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
    let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
    let transform = SpaceShapeTransform::new(
        &source,
        target,
        TransformOptions::default(),
        Some(1_000_000.0),
        false,
    )
    .unwrap();
    let input = crate::io::parse_wkt(
        "GEOMETRYCOLLECTION(LINESTRING ZM(0 0 2 10,10 10 12 20),POINT ZM(3 3 90 900))",
    )
    .unwrap();
    let retained = transform.retain_source(&input).unwrap();
    let result = transform
        .transform_retained(&input, &retained, None)
        .unwrap();
    let Shape::GeometryCollection(members) = &result else {
        panic!("original collection remains a collection");
    };
    let [Shape::LineString(line), Shape::Point(point)] = members.as_slice() else {
        panic!("original line and point retain their recipient order");
    };
    // The huge positional tolerance deliberately does not force a 3/10 sample.
    // Only original source incidence requires this shared mapped coordinate.
    let contact = line
        .as_coords()
        .iter()
        .find(|candidate| {
            candidate.x.to_bits() == point.x.to_bits() && candidate.y.to_bits() == point.y.to_bits()
        })
        .expect("the point is an actual vertex of the curve's shared image");
    assert_eq!(contact.z(), Some(5.0));
    assert_eq!(contact.m(), Some(13.0));
    assert_eq!(point.z(), Some(90.0));
    assert_eq!(point.m(), Some(900.0));
    assert_eq!(transform.transform(&input).unwrap(), result);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CRS metadata through PROJ FFI")]
fn candidate_envelopes_include_nested_points_with_and_without_curves() {
    let space = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
    let transform = SpaceShapeTransform::new(
        &space,
        space.clone(),
        TransformOptions::default(),
        Some(1.0),
        false,
    )
    .unwrap();
    for wkt in [
        "GEOMETRYCOLLECTION(POINT(20 20),GEOMETRYCOLLECTION(POINT(30 30)))",
        "GEOMETRYCOLLECTION(LINESTRING(0 0,1 1),GEOMETRYCOLLECTION(POINT(30 30)))",
    ] {
        let shape = crate::io::parse_wkt(wkt).unwrap();
        let retained = transform.retain_source(&shape).unwrap();
        let envelopes = retained.candidate_envelopes(&shape).unwrap();
        assert!(
            envelopes.iter().any(|envelope| match envelope {
                SourceEnvelope::Coordinates(bounds) => {
                    window_contains(*bounds, Point::new_raw_xy(30.0, 30.0))
                },
                SourceEnvelope::NormalSphere(_) | SourceEnvelope::Unbounded => false,
            }),
            "nested point must remain a spatial candidate: {wkt}"
        );
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CRS metadata through PROJ FFI")]
fn fixed_projection_candidates_retain_nested_points_outside_continuum_bounds() {
    let source = Space::planar(Frame::Crs(crs_arc_static("EPSG:32632")));
    let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
    let transform = SpaceShapeTransform::new(
        &source,
        target,
        TransformOptions::default(),
        Some(1.0),
        false,
    )
    .unwrap();
    let image = transform
        .coordinates
        .with_request(|request| request.map_sample_xy(Point::new_raw_xy(500_000.0, 0.0)))
        .unwrap();
    for wkt in [
        "GEOMETRYCOLLECTION(GEOMETRYCOLLECTION(POINT(500000 0)))",
        "GEOMETRYCOLLECTION(LINESTRING(450000 5000000,550000 5100000),\
          GEOMETRYCOLLECTION(POINT(500000 0)))",
        "GEOMETRYCOLLECTION(POLYGON((450000 5000000,550000 5000000,\
          550000 5100000,450000 5100000,450000 5000000)),\
          GEOMETRYCOLLECTION(MULTIPOINT((500000 0),(500000 1000))))",
    ] {
        let shape = crate::io::parse_wkt(wkt).unwrap();
        let retained = transform.retain_source(&shape).unwrap();
        assert!(
            retained
                .candidate_envelopes(&shape)
                .unwrap()
                .into_iter()
                .any(|envelope| {
                    let SourceEnvelope::Coordinates(bounds) = envelope else {
                        return false;
                    };
                    transform
                        .candidate_forward_bounds(bounds)
                        .is_some_and(|rectangles| {
                            rectangles
                                .into_iter()
                                .any(|bounds| window_contains(bounds, image))
                        })
                }),
            "the actual remote point image must remain nominated: {wkt}"
        );
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CRS metadata through PROJ FFI")]
fn empty_requested_image_retires_undefined_source_sites_before_mapping() {
    let source = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
    let target = Space::planar(Frame::Crs(
        "+proj=gnom +ellps=WGS84 +lat_0=0 +lon_0=0 +type=crs".into(),
    ));
    let transform = SpaceShapeTransform::new(
        &source,
        target,
        TransformOptions::default(),
        Some(1_000.0),
        false,
    )
    .unwrap();
    let failure = transform
        .coordinates
        .with_request(|request| request.map_sample_xy(Point::new_raw_xy(100.0, 0.0)))
        .unwrap_err();
    assert!(matches!(
        failure.kind(),
        crate::error::ErrorKind::Crs(crate::crs::CrsError::Transform { .. })
    ));
    let input = crate::io::parse_wkt("LINESTRING(100 0,101 0)").unwrap();
    let retained = transform.retain_source(&input).unwrap();
    let original = retained.original().unwrap().clone();
    let mut work = retained.invocation_budget();
    let requested_image = super::super::RequestedImage::Bounded(Box::new([]));
    let context = SourceArcContext::<GeodesicMetric>::cartesian();
    transform
        .coordinates
        .with_request(|coordinates| {
            let proposal = regions::prepare_region(
                input.axes(),
                original.clone(),
                coordinates,
                &context,
                transform.precision()?,
                &requested_image,
                FieldDemand::NodeAttributes,
                &mut work,
            )?;
            let output = publish_prepared(&transform, &input, proposal, &mut work)?;
            assert!(output.is_empty());
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CRS metadata through PROJ FFI")]
fn ordinary_conversion_does_not_project_external_polygon_field_linework() {
    for model in [GeometryModel::Chart, GeometryModel::Spherical] {
        let source = Space::new(Frame::Crs(crs_arc_static("OGC:CRS84")), model).unwrap();
        let target = Space::planar(Frame::Crs(
            "+proj=gnom +ellps=WGS84 +lat_0=0 +lon_0=0 +type=crs".into(),
        ));
        let transform = SpaceShapeTransform::new(
            &source,
            target,
            TransformOptions::default(),
            Some(1_000.0),
            false,
        )
        .unwrap();
        let failure = transform
            .coordinates
            .with_request(|request| request.map_sample_xy(Point::new_raw_xy(100.0, 0.0)))
            .unwrap_err();
        assert!(matches!(
            failure.kind(),
            crate::error::ErrorKind::Crs(crate::crs::CrsError::Transform { .. })
        ));
        // The external hole adds no support. Its original records remain in the
        // same catalog, but ordinary node fields need none of its distant roots.
        let input = crate::io::parse_wkt(
            "POLYGON Z((0 0 11,1 0 11,1 1 11,0 1 11,0 0 11),\
             (99 0 23,101 0 23,101 1 23,99 1 23,99 0 23))",
        )
        .unwrap();
        let metric = transform.source_metric().unwrap();
        let input =
            crate::geometry::space::SmallerRegionAdmission::new(model, metric.frame, metric)
                .admit(&input)
                .unwrap();
        let output = transform.transform(&input).unwrap();
        let Shape::Polygon(polygon) = &output else {
            panic!("the visible shell remains one polygon under {model:?}");
        };
        assert_eq!(polygon.holes().len(), 0);
        assert!(
            polygon
                .shell()
                .unwrap()
                .iter()
                .all(|point| point.z() == Some(11.0))
        );
        let interior = transform
            .coordinates
            .with_request(|request| request.map_sample_xy(Point::new_raw_xy(0.5, 0.5)))
            .unwrap();
        assert!(crate::geometry::cartesian_point_covers(&output, interior));
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CRS metadata through PROJ FFI")]
fn composed_polar_stereographic_annulus_reroots_on_its_admitted_image() {
    let source = Space::planar(Frame::Crs(crs_arc_static("EPSG:3413")));
    let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3031")));
    let transform = SpaceShapeTransform::new(
        &source,
        target,
        TransformOptions::default(),
        Some(10_000_000.0),
        false,
    )
    .unwrap();
    let text = "POLYGON((-4000000 -4000000,4000000 -4000000,\
        4000000 4000000,-4000000 4000000,-4000000 -4000000),\
        (-1000000 -1000000,-1000000 1000000,1000000 1000000,\
        1000000 -1000000,-1000000 -1000000))";
    let input = crate::io::parse_wkt(text).unwrap();
    let output = transform.transform(&input).unwrap();
    let Shape::Polygon(polygon) = &output else {
        panic!("the finite regular image remains one annulus");
    };
    assert_eq!(polygon.holes().len(), 1);
    let [outer_corner, hole_corner] = transform
        .coordinates
        .with_request(|request| {
            Ok([
                request.map_sample_xy(Point::new_raw_xy(-4_000_000.0, -4_000_000.0))?,
                request.map_sample_xy(Point::new_raw_xy(-1_000_000.0, -1_000_000.0))?,
            ])
        })
        .unwrap();
    let same = |left: Point, right: Point| {
        left.x.to_bits() == right.x.to_bits() && left.y.to_bits() == right.y.to_bits()
    };
    assert!(
        polygon
            .shell()
            .unwrap()
            .iter()
            .any(|point| same(point, hole_corner))
    );
    assert!(
        polygon
            .holes()
            .next()
            .unwrap()
            .iter()
            .any(|point| same(point, outer_corner))
    );

    let with_point =
        crate::io::parse_wkt(&format!("GEOMETRYCOLLECTION({text},POINT(0 0))")).unwrap();
    assert!(matches!(
        transform.transform(&with_point).unwrap_err().kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::ProjectionDomain(_)),
    ));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CRS metadata through PROJ FFI")]
fn collapsed_curve_and_point_share_xy_but_keep_independent_endpoint_fields() {
    let source = Space::planar(Frame::Crs(crs_arc_static("EPSG:32632")));
    let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
    let transform = SpaceShapeTransform::new(
        &source,
        target,
        TransformOptions::default(),
        Some(1.0),
        false,
    )
    .unwrap();
    let input = crate::io::parse_wkt(
        "GEOMETRYCOLLECTION(LINESTRING ZM(500000 5000000 10 0,\
          500000 5000000 30 4),POINT ZM(500000 5000000 90 900))",
    )
    .unwrap();
    let output = transform.transform(&input).unwrap();
    let Shape::GeometryCollection(members) = output else {
        panic!("the original collection retains both recipients");
    };
    let [Shape::Point(curve), Shape::Point(point)] = members.as_slice() else {
        panic!("zero-dimensional curve support publishes its point image");
    };
    assert_eq!(curve.x.to_bits(), point.x.to_bits());
    assert_eq!(curve.y.to_bits(), point.y.to_bits());
    assert_eq!(curve.z(), Some(20.0));
    assert_eq!(curve.m(), None);
    assert_eq!(point.z(), Some(90.0));
    assert_eq!(point.m(), Some(900.0));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CRS metadata through PROJ FFI")]
fn regular_utm_region_keeps_shared_original_point_constraints() {
    let source = Space::planar(Frame::Crs(crs_arc_static("EPSG:32632")));
    let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
    let transform = SpaceShapeTransform::new(
        &source,
        target,
        TransformOptions::default(),
        Some(1_000_000.0),
        false,
    )
    .unwrap();
    let input = crate::io::parse_wkt(
        "GEOMETRYCOLLECTION(POLYGON((450000 5000000,550000 5000000,\
          550000 5100000,450000 5100000,450000 5000000)),\
          LINESTRING ZM(450000 5000000 2 10,550000 5100000 12 20),\
          POINT ZM(480000 5030000 90 900))",
    )
    .unwrap();
    let output = transform.transform(&input).unwrap();
    let Shape::GeometryCollection(members) = output else {
        panic!("the whole value preserves original recipients");
    };
    let [
        Shape::Polygon(_),
        Shape::LineString(line),
        Shape::Point(point),
    ] = members.as_slice()
    else {
        panic!("the regular image retains polygon, curve and point");
    };
    let incident = line
        .as_coords()
        .iter()
        .find(|candidate| {
            candidate.x.to_bits() == point.x.to_bits() && candidate.y.to_bits() == point.y.to_bits()
        })
        .expect("the source point remains a native vertex of the curve image");
    assert_eq!(incident.z(), Some(5.0));
    assert_eq!(incident.m(), Some(13.0));
    assert_eq!(point.z(), Some(90.0));
    assert_eq!(point.m(), Some(900.0));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CRS metadata through PROJ FFI")]
fn retained_physical_points_admit_source_latitudes_without_projecting_poles() {
    for model in [GeometryModel::Chart, GeometryModel::Spherical] {
        let source = Space::new(Frame::Crs(crs_arc_static("OGC:CRS84")), model).unwrap();
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let transform = SpaceShapeTransform::new(
            &source,
            target,
            TransformOptions::default(),
            Some(1.0),
            false,
        )
        .unwrap();
        // A valid original pole can be retained for a later bounded query even
        // though the complete target Mercator image of that point is undefined.
        transform
            .retain_source(&Shape::Point(Point::new_raw_xy(0.0, 90.0)))
            .unwrap();
        let invalid = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION(GEOMETRYCOLLECTION(MULTIPOINT((0 10),(0 100))))",
        )
        .unwrap();
        assert!(matches!(
            transform
                .retain_source(&invalid)
                .err()
                .expect("source latitude must be admitted")
                .kind(),
            crate::error::ErrorKind::Geometry(_),
        ));
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute CRS metadata through PROJ FFI")]
fn original_point_recipients_keep_their_own_ordinary_meridian_bank() {
    let source = Space::new(
        Frame::Crs(crs_arc_static("OGC:CRS84")),
        GeometryModel::Chart,
    )
    .unwrap();
    let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
    let transform = SpaceShapeTransform::new(
        &source,
        target,
        TransformOptions::default(),
        Some(1.0),
        false,
    )
    .unwrap();
    let input = crate::io::parse_wkt(
        "GEOMETRYCOLLECTION(LINESTRING(170 0,190 0),POINT(-180 0),POINT(180 0))",
    )
    .unwrap();
    let output = transform.transform(&input).unwrap();
    let Shape::GeometryCollection(members) = output else {
        panic!("the original recipients retain their collection");
    };
    let [_, Shape::Point(west), Shape::Point(east)] = members.as_slice() else {
        panic!("each original point remains one ordinary coordinate image");
    };
    for (original, actual) in [
        (Point::new_raw_xy(-180.0, 0.0), west),
        (Point::new_raw_xy(180.0, 0.0), east),
    ] {
        let Shape::Point(expected) = transform.transform(&Shape::Point(original)).unwrap() else {
            panic!("the ordinary scalar point has one point image");
        };
        assert_eq!(actual.x.to_bits(), expected.x.to_bits());
        assert_eq!(actual.y, expected.y);
    }
    assert!(west.x < 0.0 && east.x > 0.0);
}
