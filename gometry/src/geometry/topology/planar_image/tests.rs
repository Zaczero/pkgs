//! Exact image membership and whole-interval activity controls.

use super::*;

fn source(wkt: &str) -> PlanarImageSource {
    PlanarImageSource::build(
        &crate::io::parse_wkt(wkt).unwrap(),
        GeographicFrame::crs84(),
    )
    .unwrap()
}

#[test]
fn curve_rectangle_exclusion_preserves_periodic_and_polar_contacts() {
    let source = source("MULTILINESTRING ((359 -1,361 1),(120 80,120 90))");
    let query = source.query().unwrap();
    let curves = query.curves().collect::<Vec<_>>();
    let near_seam = Bounds::new_raw(-1.0, -0.5, 1.0, 0.5);
    let distant = Bounds::new_raw(40.0, -1.0, 50.0, 1.0);
    let pole = Bounds::new_raw(-20.0, 89.0, 20.0, 90.0);
    assert!(
        curves
            .iter()
            .any(|curve| query.curve_may_intersect_bounds(curve, near_seam).unwrap())
    );
    assert!(
        curves
            .iter()
            .all(|curve| !query.curve_may_intersect_bounds(curve, distant).unwrap())
    );
    assert!(
        curves
            .iter()
            .any(|curve| query.curve_may_intersect_bounds(curve, pole).unwrap())
    );
}

#[test]
fn slab_window_seek_keeps_event_contacts_and_disjoint_bands() {
    let source = source(
        "MULTIPOLYGON (((0 0,2 0,2 1,0 1,0 0)),\
         ((0 3,2 3,2 4,0 4,0 3)))",
    );
    let query = source.query().unwrap();
    assert!(
        query
            .covers_bounds(Bounds::new_raw(0.25, 0.25, 1.75, 0.75))
            .unwrap()
    );
    assert!(
        !query
            .may_intersect_bounds(Bounds::new_raw(0.25, 1.5, 1.75, 2.5))
            .unwrap()
    );
    assert!(
        !query
            .may_intersect_bounds(Bounds::new_raw(-180.0, 10.0, 180.0, 20.0))
            .unwrap()
    );
    assert!(
        query
            .may_intersect_bounds(Bounds::new_raw(0.25, 1.0, 1.75, 2.0))
            .unwrap()
    );
    assert!(
        query
            .covers_bounds(Bounds::new_raw(360.25, 3.25, 361.75, 3.75))
            .unwrap()
    );
    assert!(
        !query
            .covers_bounds(Bounds::new_raw(0.25, 0.75, 1.75, 3.25))
            .unwrap()
    );
}

#[test]
fn slab_coverage_does_not_merge_a_changed_boundary() {
    let source = source("POLYGON((0 0,2 0,2 1,1 1,1 2,2 2,2 3,0 3,0 0))");
    let query = source.query().unwrap();
    assert!(
        query
            .covers_bounds(Bounds::new_raw(1.25, 0.25, 1.75, 0.75))
            .unwrap()
    );
    assert!(
        !query
            .covers_bounds(Bounds::new_raw(1.25, 0.25, 1.75, 2.75))
            .unwrap()
    );
}

#[test]
fn adjacent_boundary_preimages_union_their_sectors_into_image_interior() {
    let source = source("POLYGON((0 -1,360 -1,360 1,0 1,0 -1))");
    let query = source.query().unwrap();
    assert!(!query.source.separated_copies);
    assert_eq!(
        query.area_location(Point::new_raw_xy(0.0, 0.0)).unwrap(),
        Loc::Interior
    );
    assert!(
        query
            .covers_bounds(Bounds::new_raw(-180.0, -0.5, 180.0, 0.5))
            .unwrap()
    );
    assert_eq!(
        query.area_location(Point::new_raw_xy(0.0, 1.0)).unwrap(),
        Loc::Boundary
    );
    for curve in query.curves() {
        let [a, b] = curve.points().unwrap();
        if a[0] == b[0] {
            assert_eq!(
                query
                    .activity(&curve, &[
                        ExactRational::from_f64(0.25),
                        ExactRational::from_f64(0.75),
                    ])
                    .unwrap(),
                PlanarImageActivity::AllAbsorbed
            );
        }
    }
}

#[test]
fn disjoint_periodic_copies_keep_composed_interfaces_active() {
    let source = source(
        "GEOMETRYCOLLECTION(\
         POLYGON((-20 -2,20 -2,20 0,20 2,-20 2,-20 0,-20 -2)),\
         POLYGON((-5 -1,5 -1,5 1,-5 1,-5 -1)))",
    );
    let query = source.query().unwrap();
    assert!(query.source.separated_copies);
    let mut count = 0;
    for curve in query.curves().filter(super::PlanarImageCurve::is_areal) {
        count += 1;
        assert_eq!(
            query
                .activity(&curve, &[ExactRational::zero(), ExactRational::one()])
                .unwrap(),
            PlanarImageActivity::AllActive
        );
    }
    assert!(count > 0);
    assert!(query.covers(Point::new_raw_xy(0.0, 0.0)).unwrap());
    assert!(!query.covers(Point::new_raw_xy(30.0, 0.0)).unwrap());
}

#[test]
fn selected_literal_intervals_compose_holes_before_alias_union() {
    let source = source(
        "POLYGON((-10 -20,370 -20,370 20,-10 20,-10 -20),\
         (-1 -1,1 -1,1 1,-1 1,-1 -1))",
    );
    let query = source.query().unwrap();
    assert_eq!(
        query.area_location(Point::new_raw_xy(0.0, 0.0)).unwrap(),
        Loc::Interior
    );
    assert!(
        query
            .covers_bounds(Bounds::new_raw(-180.0, -0.5, 180.0, 0.5))
            .unwrap()
    );
    assert!(!query.covers(Point::new_raw_xy(0.0, 21.0)).unwrap());
    let mut hole_interfaces = 0;
    for curve in query.curves() {
        let [a, b] = curve.points().unwrap();
        if a[0].try_cmp(&b[0]).unwrap().is_eq()
            && (a[0] == ExactRational::from_f64(-1.0) || a[0] == ExactRational::from_f64(1.0))
        {
            hole_interfaces += 1;
            assert_eq!(
                query
                    .activity(&curve, &[
                        ExactRational::from_f64(0.25),
                        ExactRational::from_f64(0.75),
                    ])
                    .unwrap(),
                PlanarImageActivity::AllAbsorbed
            );
        }
    }
    assert_eq!(hole_interfaces, 2);
}

#[test]
fn a_midpoint_germ_does_not_discharge_a_whole_contact_interval() {
    let source = source(
        "GEOMETRYCOLLECTION(\
         POLYGON((0 0,1 0,1 10,0 10,0 0)),\
         POLYGON((359 4,361 4,361 6,359 6,359 4)))",
    );
    let query = source.query().unwrap();
    let mut checked = false;
    for curve in query.curves() {
        let [a, b] = curve.points().unwrap();
        if a[0].is_zero() && b[0].is_zero() {
            checked = true;
            assert_eq!(
                query
                    .activity(&curve, &[
                        ExactRational::from_f64(0.5),
                        ExactRational::from_f64(0.5),
                    ])
                    .unwrap(),
                PlanarImageActivity::AllAbsorbed
            );
            assert_eq!(
                query
                    .activity(&curve, &[
                        ExactRational::from_f64(0.1),
                        ExactRational::from_f64(0.9),
                    ])
                    .unwrap(),
                PlanarImageActivity::Mixed
            );
        }
    }
    assert!(checked);
}

#[test]
fn huge_slope_narrow_strips_keep_implicit_active_interfaces() {
    let source = source("POLYGON((0 0,1 0,10000000001 1,10000000000 1,0 0))");
    let query = source.query().unwrap();
    assert!(query.covers(Point::new_raw_xy(-39.5, 0.5)).unwrap());
    assert!(!query.covers(Point::new_raw_xy(-37.5, 0.5)).unwrap());
    assert!(
        !query
            .covers_bounds(Bounds::new_raw(-180.0, 0.4, 180.0, 0.6))
            .unwrap()
    );
    let mut checked = 0;
    for curve in query.curves() {
        let [a, b] = curve.points().unwrap();
        if a[1] != b[1] {
            checked += 1;
            assert_eq!(
                query
                    .activity(&curve, &[
                        ExactRational::from_f64(0.25),
                        ExactRational::from_f64(0.75),
                    ])
                    .unwrap(),
                PlanarImageActivity::AllActive
            );
        }
    }
    assert_eq!(checked, 2);
}

#[rstest::rstest]
#[case::wedge("POLYGON((0 80,90 80,90 90,0 90,0 80))", Loc::Boundary)]
#[case::full_band("POLYGON((0 80,360 80,360 90,0 90,0 80))", Loc::Interior)]
#[case::widening_near_pole("POLYGON((0 80,180 80,400 90,0 90,0 80))", Loc::Interior)]
#[case::only_pole_width_is_full("POLYGON((0 80,180 80,360 90,0 90,0 80))", Loc::Boundary)]
fn pole_closed_support_and_one_sided_interior_are_distinct(
    #[case] wkt: &str,
    #[case] location: Loc,
) {
    let source = source(wkt);
    let query = source.query().unwrap();
    for longitude in [-170.0, 0.0, 170.0] {
        let point = Point::new_raw_xy(longitude, 90.0);
        assert!(query.covers(point).unwrap());
        assert_eq!(query.area_location(point).unwrap(), location);
    }
}

#[test]
fn exact_phase_queries_do_not_narrow_large_turn_counts_to_machine_integers() {
    let shape = Shape::Point(Point::new_raw_xy(2.0_f64.powi(100), 7.0));
    let source = PlanarImageSource::build(&shape, GeographicFrame::crs84()).unwrap();
    let query = source.query().unwrap();
    // 2^100 mod 360 is 16, independent of the periodic-query implementation.
    assert!(query.covers(Point::new_raw_xy(16.0, 7.0)).unwrap());
    assert!(!query.covers(Point::new_raw_xy(0.0, 7.0)).unwrap());
}
