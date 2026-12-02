//! Source-parameter, model-position and sparse-layout controls for proximity edits.

use super::*;
use crate::geographic::GeographicFrame;
use crate::geometry::{Coordinates as _, MultiMember, Shape};

fn third() -> ExactRational {
    ExactRational::one()
        .try_quotient(&ExactRational::from_f64(3.0))
        .unwrap()
}

#[test]
fn planar_cut_visits_do_not_round_the_selected_position_through_output_xy() {
    let source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(3.0, 1.0)];
    let chosen = OriginalEdge::new(source, TopologyDomain::Cartesian).unwrap();
    let other = OriginalEdge::new([source[1], source[0]], TopologyDomain::Cartesian).unwrap();
    let position = SourcePosition {
        parameter: third(),
        exact: true,
        incidence: None,
    };
    let rounded = chosen.xy(&position).unwrap();
    assert!(
        chosen.position(rounded).unwrap().is_none(),
        "1/3 is not a stored collinear Y"
    );
    let visit = other
        .affine_visit(&chosen, &position)
        .unwrap()
        .expect("the reverse source visits the exact position");
    assert!(
        visit
            .parameter
            .try_cmp(&ExactRational::one().try_subtract(&third()).unwrap())
            .unwrap()
            .is_eq()
    );
}

#[test]
fn chart_cut_visits_keep_exact_parameters_and_periodic_source_lifts() {
    let source = [
        Point::new_raw_xy(170.0, 0.0),
        Point::new_raw_xy(-170.0, 3.0),
    ];
    let domain = TopologyDomain::Chart(GeographicFrame::crs84());
    let chosen = OriginalEdge::new(source, domain).unwrap();
    let other = OriginalEdge::new([source[1], source[0]], domain).unwrap();
    let position = SourcePosition {
        parameter: third(),
        exact: true,
        incidence: None,
    };
    let visit = other
        .affine_visit(&chosen, &position)
        .unwrap()
        .expect("the reverse native branch visits the same exact position");
    assert!(
        visit
            .parameter
            .try_cmp(&ExactRational::one().try_subtract(&third()).unwrap())
            .unwrap()
            .is_eq()
    );
    assert!(
        chosen
            .position(chosen.xy(&position).unwrap())
            .unwrap()
            .is_none(),
        "rounded longitude cannot stand in for the exact source position"
    );
}

#[test]
fn normal_site_identity_and_order_do_not_come_from_rounded_inverse_ties() {
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    let source = [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(90.0, 0.0)];
    let forward = OriginalEdge::new(source, domain).unwrap();
    let reverse = OriginalEdge::new([source[1], source[0]], domain).unwrap();
    let first = SourcePosition {
        parameter: ExactRational::from_f64(0.5),
        exact: false,
        incidence: Some(Point::new_raw_xy(45.0, 0.0)),
    };
    let second = SourcePosition {
        parameter: first.parameter.clone(),
        exact: false,
        incidence: Some(Point::new_raw_xy(45.0 + 2.0_f64.powi(-40), 0.0)),
    };
    assert!(forward.compare_positions(&first, &second).unwrap().is_lt());
    assert!(reverse.compare_positions(&first, &second).unwrap().is_gt());
    let near_start = SourcePosition {
        parameter: ExactRational::zero(),
        exact: false,
        incidence: Some(Point::new_raw_xy(2.0_f64.powi(-40), 0.0)),
    };
    assert!(!forward.is_start(&near_start));
}

#[test]
fn numeric_endpoint_rebasing_does_not_qualify_the_following_source_request() {
    let numeric = SourcePosition {
        parameter: ExactRational::one(),
        exact: false,
        incidence: None,
    };
    let next = numeric.following_start();
    assert!(next.parameter.is_zero());
    assert!(!next.exact);
    assert!(next.incidence.is_none());
    assert!(SourcePosition::endpoint(true).following_start().exact);
}

#[test]
fn pruning_preserves_empty_member_positions_among_original_point_survivors() {
    let source = crate::io::parse_wkt("MULTIPOINT ((0 0), (0.1 0), EMPTY, (2 0))").unwrap();
    let result = source
        .remove_repeated_points_proximity(
            0.5,
            &ResolvedMetric::COORDINATE,
            TopologyDomain::Cartesian,
        )
        .unwrap();
    let Shape::MultiPoint(points) = result else {
        panic!("cleanup preserves MultiPoint kind")
    };
    assert_eq!(points.coord_count(), 2);
    assert_eq!(points.member_count(), 3);
    let mut members = points.members();
    assert!(matches!(members.next(), Some(MultiMember::Value(_))));
    assert!(matches!(members.next(), Some(MultiMember::Empty)));
    assert!(matches!(members.next(), Some(MultiMember::Value(_))));
}
