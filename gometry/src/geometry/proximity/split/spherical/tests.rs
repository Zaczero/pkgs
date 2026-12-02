//! Canonical source-location controls, independent original visits and fields.

use super::*;
use crate::crs::ResolvedMetric;
use crate::geographic::GeographicFrame;
use crate::geometry::ordinates::{RequestProvenance, SourceParameterUncertainty};
use crate::geometry::topology::SphericalWalkField;
use crate::geometry::{Coordinates as _, GeodesicMetric as _, TopologyDomain};

fn metric() -> GeodesicMetric {
    GeodesicMetric::from_model(&crate::crs::metric_model(Some("EPSG:4326")).unwrap()).unwrap()
}

#[test]
#[cfg_attr(miri, ignore = "native spherical construction and PROJ")]
fn canonical_span_visits_coincident_reversed_and_subarc_original_roots() {
    let source = crate::io::parse_wkt(
        "MULTILINESTRING M((0 0 0,90 0 90),(90 0 900,0 0 0),(30 0 3000,60 0 6000))",
    )
    .unwrap();
    let complex = SelectedSphericalComplex::build(&source, GeographicFrame::crs84()).unwrap();
    let support = complex.support_view();
    let walks = support.source_walks().unwrap();
    let metric = metric();
    let mut query = SelectedNormalSearch::new(support, &metric).unwrap();
    let located = query
        .locate_source(Point::new_raw_xy(40.0, 0.0), 0.0, &walks)
        .unwrap()
        .unwrap();
    assert!(matches!(
        located.location,
        SphericalSourceLocation::SpanInterior(_)
    ));
    let mut visits = Vec::new();
    walks.visits(&located.location, &mut visits).unwrap();
    assert_eq!(
        visits
            .iter()
            .map(|visit| visit.root.index())
            .collect::<Vec<_>>(),
        [0, 1, 2]
    );
    assert!(
        visits
            .iter()
            .all(|visit| matches!(visit.field, SphericalWalkField::Projected(_)))
    );
    let rows = visits
        .iter()
        .map(|visit| RequestRowInput {
            axes: CoordinateAxes::XYM,
            requests: vec![located.location.field_request(visit).unwrap()],
        })
        .collect::<Vec<_>>();
    let access = || Ok(&metric);
    let fields =
        resolve_request_rows(&rows, walks.sources(), Some(&access), &mut Unmetered).unwrap();
    for (field, expected) in fields.iter().zip([40.0, 400.0, 4000.0]) {
        // Native direction decoding and ellipsoidal source arclength are
        // binary64; retain a 256-ULP-scale source-value allowance.
        assert!((field.m.value().unwrap() - expected).abs() <= 256.0 * f64::EPSILON * 6000.0);
    }
    let outside = Point::new_raw_xy(40.0, 1.0);
    assert!(query.locate_source(outside, 0.0, &walks).unwrap().is_none());
    let minimum = query
        .locate_source(outside, 120_000.0, &walks)
        .unwrap()
        .unwrap();
    assert!(matches!(
        minimum.location,
        SphericalSourceLocation::SpanInterior(_)
    ));
    walks.visits(&minimum.location, &mut visits).unwrap();
    assert_eq!(
        visits
            .iter()
            .map(|visit| visit.root.index())
            .collect::<Vec<_>>(),
        [0, 1, 2]
    );
    assert!(
        visits
            .iter()
            .all(|visit| matches!(visit.field, SphericalWalkField::Projected(_)))
    );
}

#[test]
#[cfg_attr(miri, ignore = "native spherical construction and PROJ")]
fn actual_native_junction_has_independent_original_endpoint_qualification() {
    let source =
        crate::io::parse_wkt("MULTILINESTRING M((0 0 0,90 0 90),(30 0 1000,30 20 2000))").unwrap();
    let complex = SelectedSphericalComplex::build(&source, GeographicFrame::crs84()).unwrap();
    let support = complex.support_view();
    let root = RootId::from_index(1);
    let node = support.original_images(root).unwrap()[0];
    let (xy, _) = support.node(node);
    let walks = support.source_walks().unwrap();
    let metric = metric();
    let mut query = SelectedNormalSearch::new(support, &metric).unwrap();
    let located = query
        .locate_source(Point::new_raw_xy(xy[0], xy[1]), 0.0, &walks)
        .unwrap()
        .unwrap();
    assert_eq!(located.location.node(), Some(node));
    let mut visits = Vec::new();
    walks.visits(&located.location, &mut visits).unwrap();
    let through = visits.iter().find(|visit| visit.root.index() == 0).unwrap();
    let endpoint = visits.iter().find(|visit| visit.root.index() == 1).unwrap();
    assert!(matches!(through.field, SphericalWalkField::Projected(_)));
    assert!(
        matches!(endpoint.field, SphericalWalkField::Known(parameter) if parameter.to_bits() == 0.0_f64.to_bits())
    );
    assert!(
        located
            .location
            .field_request(endpoint)
            .unwrap()
            .parameter()
            .is_zero()
    );
}

#[test]
#[cfg_attr(miri, ignore = "native spherical construction and PROJ")]
fn near_endpoint_native_interiors_remain_distinct_when_original_inverses_round_to_endpoints() {
    let source = crate::io::parse_wkt("MULTILINESTRING M((90 0 0,0 0 1),(0 0 1,90 0 0))").unwrap();
    let complex = SelectedSphericalComplex::build(&source, GeographicFrame::crs84()).unwrap();
    let support = complex.support_view();
    let walks = support.source_walks().unwrap();
    let metric = metric();
    let mut query = SelectedNormalSearch::new(support, &metric).unwrap();
    let first = query
        .locate_source(Point::new_raw_xy(2e-24, 0.0), 0.0, &walks)
        .unwrap()
        .unwrap()
        .location;
    let second = query
        .locate_source(Point::new_raw_xy(1e-24, 0.0), 0.0, &walks)
        .unwrap()
        .unwrap()
        .location;
    assert!(matches!(first, SphericalSourceLocation::SpanInterior(_)));
    assert!(matches!(second, SphericalSourceLocation::SpanInterior(_)));
    assert!(walks.compare_locations(&first, &second).unwrap().is_lt());
    let mut visits = Vec::new();
    walks.visits(&second, &mut visits).unwrap();
    let original = visits.iter().find(|visit| visit.root.index() == 0).unwrap();
    assert!(matches!(
        original.position,
        SphericalWalkPosition::Interior { .. }
    ));
    let request = second.field_request(original).unwrap();
    assert_eq!(request.parameter().round().unwrap(), 1.0);
    assert!(matches!(
        request.provenance(),
        RequestProvenance::Projected(SourceParameterUncertainty::Unqualified)
    ));
    let requests = visits
        .iter()
        .map(|visit| second.field_request(visit).unwrap())
        .collect();
    let access = || Ok(&metric);
    let fields = resolve_request_rows(
        &[RequestRowInput {
            axes: CoordinateAxes::XYM,
            requests,
        }],
        walks.sources(),
        Some(&access),
        &mut Unmetered,
    )
    .unwrap();
    assert!(
        fields[0].m.value().is_none(),
        "unqualified inverses cannot establish multisource M agreement at a rounded endpoint",
    );
}

#[test]
#[cfg_attr(miri, ignore = "native spherical construction and PROJ")]
fn physical_minimum_retains_actual_primitive_start_and_end_nodes() {
    let source = crate::io::parse_wkt("LINESTRING(0 0,90 0)").unwrap();
    let complex = SelectedSphericalComplex::build(&source, GeographicFrame::crs84()).unwrap();
    let support = complex.support_view();
    let images = support.original_images(RootId::from_index(0)).unwrap();
    let walks = support.source_walks().unwrap();
    let metric = metric();
    let mut query = SelectedNormalSearch::new(support, &metric).unwrap();
    for (probe, expected) in [
        (Point::new_raw_xy(-1.0, 0.0), images[0]),
        (Point::new_raw_xy(91.0, 0.0), images[1]),
    ] {
        let located = query
            .locate_source(probe, 200_000.0, &walks)
            .unwrap()
            .unwrap();
        assert_eq!(located.location.node(), Some(expected));
    }
}

#[test]
#[cfg_attr(miri, ignore = "native spherical construction and PROJ")]
fn split_publication_keeps_each_original_junction_recipient_and_stationary_records() {
    let source =
        crate::io::parse_wkt("MULTILINESTRING M((0 0 0,90 0 90),(30 0 1000,30 20 2000))").unwrap();
    let metric = metric();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(
        TopologyDomain::Spherical(GeographicFrame::crs84()),
        Some(&access),
    );
    let result = source
        .split_proximity(
            &[Point::new_raw_xy(30.0, 0.0)],
            0.0,
            &ResolvedMetric::Geodesic(metric.clone()),
            &context,
        )
        .unwrap();
    assert_eq!(result.len(), 3);
    let Shape::LineString(first) = &result[0] else {
        panic!("lineal output")
    };
    let Shape::LineString(second) = &result[1] else {
        panic!("lineal output")
    };
    let Shape::LineString(third) = &result[2] else {
        panic!("lineal output")
    };
    assert!((first.point_at(first.len() - 1).m().unwrap() - 30.0).abs() < 1e-10);
    assert!((second.point_at(0).m().unwrap() - 30.0).abs() < 1e-10);
    assert_eq!(third.point_at(0).m(), Some(1000.0));
    let stationary = crate::io::parse_wkt("LINESTRING M(0 0 0,1 0 1,1 0 2,2 0 3)").unwrap();
    let pieces = stationary
        .split_proximity(
            &[Point::new_raw_xy(1.0, 0.0)],
            0.0,
            &ResolvedMetric::Geodesic(metric.clone()),
            &context,
        )
        .unwrap();
    assert_eq!(pieces.len(), 2);
    let Shape::LineString(after) = &pieces[1] else {
        panic!("lineal output")
    };
    assert_eq!(
        after.iter_coords().filter_map(Point::m).collect::<Vec<_>>(),
        [1.0, 2.0, 3.0],
    );
}

#[test]
#[cfg_attr(miri, ignore = "native spherical construction and PROJ")]
fn distinct_native_interiors_publish_every_cut_on_both_original_directions() {
    let source = crate::io::parse_wkt("MULTILINESTRING M((90 0 0,0 0 1),(0 0 1,90 0 0))").unwrap();
    let metric = metric();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(
        TopologyDomain::Spherical(GeographicFrame::crs84()),
        Some(&access),
    );
    let pieces = source
        .split_proximity(
            &[Point::new_raw_xy(2e-24, 0.0), Point::new_raw_xy(1e-24, 0.0)],
            0.0,
            &ResolvedMetric::Geodesic(metric.clone()),
            &context,
        )
        .unwrap();
    assert_eq!(pieces.len(), 6, "each original direction has three pieces");
    for (piece, expected) in pieces.iter().zip([2e-24, 1e-24, 0.0, 1e-24, 2e-24, 90.0]) {
        let Shape::LineString(line) = piece else {
            panic!("lineal output")
        };
        let end = line.point_at(line.len() - 1);
        // Tiny longitude offsets survive native carrier combination before
        // angular decoding; endpoint inverse rounding cannot merge them.
        assert!((end.x - expected).abs() <= 64.0 * f64::EPSILON * expected.abs());
    }
}

#[test]
#[cfg_attr(miri, ignore = "native spherical construction and PROJ")]
fn one_source_part_splits_every_revisit_in_original_route_order() {
    let source = crate::io::parse_wkt("LINESTRING M(0 0 0,90 0 90,0 0 180,90 0 270)").unwrap();
    let metric = metric();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(
        TopologyDomain::Spherical(GeographicFrame::crs84()),
        Some(&access),
    );
    let pieces = source
        .split_proximity(
            &[Point::new_raw_xy(40.0, 0.0)],
            0.0,
            &ResolvedMetric::Geodesic(metric.clone()),
            &context,
        )
        .unwrap();
    assert_eq!(pieces.len(), 4);
    for (piece, expected) in pieces.iter().zip([40.0, 140.0, 220.0, 270.0]) {
        let Shape::LineString(line) = piece else {
            panic!("lineal output")
        };
        // Equatorial source arclength is proportional to longitude. This is
        // numerical field evaluation on a 270-unit M range.
        assert!((line.point_at(line.len() - 1).m().unwrap() - expected).abs() <= 1e-10);
    }
    for (piece, retained) in pieces[1..3].iter().zip([90.0, 180.0]) {
        let Shape::LineString(line) = piece else {
            panic!("lineal output")
        };
        assert!(line.iter_coords().any(|point| point.m() == Some(retained)));
    }
}

#[test]
#[cfg_attr(miri, ignore = "native spherical construction and PROJ")]
fn native_crossing_node_does_not_supply_original_endpoint_parameters() {
    let source =
        crate::io::parse_wkt("MULTILINESTRING M((-40 0 0,40 0 100),(0 -20 1000,0 20 2000))")
            .unwrap();
    let complex = SelectedSphericalComplex::build(&source, GeographicFrame::crs84()).unwrap();
    let support = complex.support_view();
    let walks = support.source_walks().unwrap();
    let metric = metric();
    let mut query = SelectedNormalSearch::new(support, &metric).unwrap();
    let located = query
        .locate_source(Point::new_raw_xy(0.0, 0.0), 0.0, &walks)
        .unwrap()
        .unwrap();
    assert!(located.location.node().is_some());
    let mut visits = Vec::new();
    walks.visits(&located.location, &mut visits).unwrap();
    assert_eq!(visits.len(), 2);
    assert!(
        visits
            .iter()
            .all(|visit| matches!(visit.field, SphericalWalkField::Projected(_)))
    );
}

#[test]
#[cfg_attr(miri, ignore = "native spherical construction and PROJ")]
fn physical_source_query_evaluates_native_spans_whose_global_inverse_has_no_extent() {
    let source = crate::io::parse_wkt("MULTILINESTRING((90 0,0 0),(1e-24 0,1e-24 1))").unwrap();
    let complex = SelectedSphericalComplex::build(&source, GeographicFrame::crs84()).unwrap();
    let support = complex.support_view();
    let walks = support.source_walks().unwrap();
    let metric = metric();
    let mut query = SelectedNormalSearch::new(support, &metric).unwrap();
    let probe = Point::new_raw_xy(-1e-24, -1e-24);
    let located = query.locate_source(probe, 1e-12, &walks).unwrap().unwrap();
    assert!(metric.segment_length(probe, located.point) <= 1e-12);
    let mut visits = Vec::new();
    walks.visits(&located.location, &mut visits).unwrap();
    assert!(
        !visits.is_empty(),
        "the attained location retains original visits"
    );
}

#[test]
#[cfg_attr(miri, ignore = "native spherical construction and PROJ")]
fn split_fields_use_original_ellipsoid_independently_of_measuring_sphere() {
    let source = crate::io::parse_wkt("LINESTRING M(0 10 0,0 70 100)").unwrap();
    let original = metric();
    let cutter = Point::new_raw_xy(0.0, 40.0);
    // A meridian is also an ellipsoidal geodesic. Independent inverse distances
    // give its source arclength ratio; latitude fractions on a sphere differ.
    let expected = 100.0 * original.segment_length(Point::new_raw_xy(0.0, 10.0), cutter)
        / original.segment_length(Point::new_raw_xy(0.0, 10.0), Point::new_raw_xy(0.0, 70.0));
    assert!(
        (expected - 50.0).abs() > 0.01,
        "this input distinguishes the source ellipsoid"
    );
    for radius in [1.0, 6_371_000.0] {
        let mut model = crate::crs::metric_model(Some("EPSG:4326")).unwrap();
        let crate::crs::MetricModel::Geodesic { sphere, .. } = &mut model else {
            panic!("a geographic measuring model")
        };
        *sphere = Some(crate::crs::SelectedSphere::Radius(
            crate::crs::SphereRadius::new(radius).unwrap(),
        ));
        let selected = GeodesicMetric::from_model(&model).unwrap();
        // The field clock is the original CRS ellipsoid; `selected` controls
        // proximity only, exactly as the public split dispatcher supplies it.
        let access = || Ok(&original);
        let context = SourceArcContext::new(
            TopologyDomain::Spherical(GeographicFrame::crs84()),
            Some(&access),
        );
        let pieces = source
            .split_proximity(
                &[cutter],
                0.0,
                &ResolvedMetric::Geodesic(selected),
                &context,
            )
            .unwrap();
        assert_eq!(pieces.len(), 2);
        let Shape::LineString(before) = &pieces[0] else {
            panic!("lineal output")
        };
        let actual = before.point_at(before.len() - 1).m().unwrap();
        // This ratio compares two numerical ellipsoidal algorithms over the
        // same meridian, with sub-nanounit tolerance on a 100-unit M range.
        assert!(
            (actual - expected).abs() <= 1e-9,
            "radius={radius}, M={actual}, expected={expected}"
        );
    }
}
