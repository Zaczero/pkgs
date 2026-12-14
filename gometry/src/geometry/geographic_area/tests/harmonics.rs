//! Assert fast-path admission as well as area: falling back on a single
//! polar vertex can dominate the cost of measuring a whole orbit.

use std::f64::consts::TAU;

use super::*;
use crate::geometry::Point;
use crate::geometry::types::{SurfaceRing, SurfaceSide};

fn ring(points: &[(f64, f64)]) -> Ring {
    Ring::closed(
        points
            .iter()
            .map(|&(x, y)| Point::new_raw_xy(x, y))
            .collect(),
    )
    .unwrap()
}

fn fast_area(polygon: &Polygon, curve: GeographicAreaCurve) -> Option<f64> {
    let frame = GeographicFrame::crs84();
    let sphere = geographiclib_rs::Geodesic::new(1.0, 0.0);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    try_fast_harmonic_area(&metric, polygon, frame, curve, AreaSelection::Stored).unwrap()
}

#[test]
fn thin_literal_strip_across_both_hemispheres() {
    // The width at every latitude is exactly 2^-10 degrees, even though
    // integrating either long edge alone sweeps a much larger region.
    let width = 1.0 / 1024.0_f64;
    let mut vertices = [
        (-70.0, -80.0),
        (-70.0 + width, -80.0),
        (12.0 + width, -8.0),
        (70.0 + width, 80.0),
        (70.0, 80.0),
        (12.0, -8.0),
    ];
    let expected = 2.0 * width.to_radians() * 80_f64.to_radians().sin();
    for side in [SurfaceSide::Left, SurfaceSide::Right] {
        let polygon = Polygon::new(ring(&vertices), Vec::new());
        let area = fast_area(&polygon, GeographicAreaCurve::Planar).unwrap();
        approx::assert_relative_eq!(area, expected, max_relative = 1e-14);
        let chart = Polygon::surface(SurfaceRing::new(ring(&vertices), side), Vec::new());
        let area = fast_area(&chart, GeographicAreaCurve::Chart).unwrap();
        approx::assert_relative_eq!(area, expected, max_relative = 1e-14);
        vertices.reverse();
        vertices.rotate_left(2);
    }
}

#[rstest::rstest]
#[case::southern_track(&[
        (-80.0, -90.0), (-79.999, -90.0), (10.001, 20.0),
        (70.001, 80.0), (70.0, 80.0), (10.0, 20.0),
    ], 1_405_991_802.675_032_9)]
#[case::northern_wedge(&[(0.0, 90.0), (100.0, 88.84), (100.001, 88.84)], 97_659.024_025_546_72)]
fn wgs84_thin_strip_with_polar_vertex(#[case] vertices: &[(f64, f64)], #[case] expected: f64) {
    let polygon = Polygon::new(ring(vertices), Vec::new());
    let frame = GeographicFrame::crs84();
    let geodesic = geographiclib_rs::Geodesic::wgs84();
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&geodesic, 0, frame);
    let area = try_fast_harmonic_area(
        &metric,
        &polygon,
        frame,
        GeographicAreaCurve::Planar,
        AreaSelection::Stored,
    )
    .unwrap()
    .unwrap();
    // Independent 65-digit integration of the WGS84 Jacobian on the
    // stored binary64 vertices, including the unequal longitude widths.
    approx::assert_relative_eq!(area, expected, max_relative = 1e-14);
}

#[test]
fn narrow_polar_band_and_full_chart_turn_agree() {
    let latitude = 89.999_999_9_f64;
    let expected = 2.0 * TAU * (0.5 * (90.0 - latitude).to_radians()).sin().powi(2);
    for sign in [-1.0, 1.0] {
        let y = sign * latitude;
        let pole = sign * 90.0;
        let band = Polygon::new(
            ring(&[(-180.0, y), (180.0, y), (180.0, pole), (-180.0, pole)]),
            Vec::new(),
        );
        let cap = Polygon::surface(
            SurfaceRing::new(
                ring(&[
                    (-135.0 * sign, y),
                    (-45.0 * sign, y),
                    (45.0 * sign, y),
                    (135.0 * sign, y),
                ]),
                SurfaceSide::Left,
            ),
            Vec::new(),
        );
        for area in [
            fast_area(&band, GeographicAreaCurve::Planar),
            fast_area(&cap, GeographicAreaCurve::Chart),
        ] {
            approx::assert_relative_eq!(
                area.unwrap(),
                expected,
                epsilon = 0.0,
                max_relative = 1e-14
            );
        }
    }
}

#[test]
fn thin_southern_annulus_and_its_cut_share_one_zone_difference() {
    let a = -89.9_f64;
    let b = -89.900_001_f64;
    let parallel = |y, sign| ring(&[(-120.0 * sign, y), (0.0, y), (120.0 * sign, y)]);
    let drawing = Polygon::new(
        ring(&[(-180.0, b), (0.0, b), (180.0, b), (180.0, a), (-180.0, a)]),
        Vec::new(),
    );
    let area = fast_area(&drawing, GeographicAreaCurve::Planar).unwrap();
    let expected = 2.0
        * TAU
        * (0.5 * (a - b).to_radians()).sin()
        * (0.5 * ((90.0 + a) + (90.0 + b)).to_radians()).sin();
    approx::assert_relative_eq!(area, expected, epsilon = 0.0, max_relative = 1e-14);
    for (side, east) in [(SurfaceSide::Left, -1.0), (SurfaceSide::Right, 1.0)] {
        let annulus = Polygon::surface(SurfaceRing::new(parallel(a, east), side), vec![
            SurfaceRing::new(parallel(b, -east), side),
        ]);
        assert_eq!(
            fast_area(&annulus, GeographicAreaCurve::Chart)
                .unwrap()
                .to_bits(),
            area.to_bits()
        );
    }
    // Two full turns are insufficient if the retained sides disagree.
    let wrong_side = Polygon::surface(
        SurfaceRing::new(parallel(a, -1.0), SurfaceSide::Left),
        vec![SurfaceRing::new(parallel(b, 1.0), SurfaceSide::Right)],
    );
    assert!(
        full_zone_latitudes(
            &wrong_side,
            GeographicFrame::crs84(),
            GeographicAreaCurve::Chart
        )
        .is_none()
    );
}

#[test]
fn wgs84_sloping_polar_edges_seam_alias_and_hole() {
    let shell = ring(&[
        (-180.0, 89.999_999_9),
        (175.0, 70.0),
        (175.0, 60.0),
        (180.0, 60.0),
        (-180.0, 60.0),
        (-175.0, 60.0),
        (-175.0, 70.0),
    ]);
    let hole = ring(&[(176.0, 61.0), (176.0, 64.0), (178.0, 64.0), (178.0, 61.0)]);
    let polygon = Polygon::surface(SurfaceRing::new(shell, SurfaceSide::Left), vec![
        SurfaceRing::new(hole, SurfaceSide::Left),
    ]);
    let frame = GeographicFrame::crs84();
    let geodesic = geographiclib_rs::Geodesic::wgs84();
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&geodesic, 0, frame);
    let area = try_fast_harmonic_area(
        &metric,
        &polygon,
        frame,
        GeographicAreaCurve::Chart,
        AreaSelection::Stored,
    )
    .unwrap()
    .unwrap();
    // Independent 65-digit integration of the WGS84 Jacobian on the stored
    // binary64 latitudes. Expand (1 - e² sin²(phi))^-2 through (e²)^23,
    // then integrate the resulting odd sine powers along each affine edge.
    approx::assert_relative_eq!(area, 777_327_416_087.597_8, max_relative = 1e-14);
}

#[test]
fn opposite_side_of_a_wide_lift_retains_both_poles() {
    // A clockwise 270-degree-wide rectangle excludes most of the world.
    let boundary = ring(&[
        (-135.0, -60.0),
        (-135.0, 60.0),
        (0.0, 60.0),
        (135.0, 60.0),
        (135.0, -60.0),
        (0.0, -60.0),
    ]);
    let polygon = Polygon::surface(SurfaceRing::new(boundary, SurfaceSide::Left), Vec::new());
    let area = fast_area(&polygon, GeographicAreaCurve::Chart).unwrap();
    let expected = 2.0 * TAU * (1.0 - 0.75 * 60.0_f64.to_radians().sin());
    approx::assert_relative_eq!(area, expected, max_relative = 1e-14);
}

#[test]
fn hemisphere_ranking_refines_ties_and_close_complements() {
    // Width 360/sqrt(3) times the sine difference sqrt(3) is a hemisphere.
    // The complement subtracts this lift from the whole surface: even a
    // gap twice the relative tie guard is small compared to its operands.
    for (side, gap) in [(SurfaceSide::Left, 0.0), (SurfaceSide::Right, 2e-12)] {
        let x = 180.0 / 3.0_f64.sqrt() * (1.0 + gap);
        let boundary = ring(&[
            (-x, -60.0),
            (0.0, -60.0),
            (x, -60.0),
            (x, 60.0),
            (0.0, 60.0),
            (-x, 60.0),
        ]);
        let polygon = Polygon::surface(SurfaceRing::new(boundary, side), Vec::new());
        assert!(fast_area(&polygon, GeographicAreaCurve::Chart).is_none());
    }
}

#[test]
fn tiny_and_cancelling_polar_regions_keep_the_shared_moments() {
    let band = |y| ring(&[(0.0, y), (20.0, y), (20.0, 90.0), (0.0, 90.0)]);
    let tiny = Polygon::new(band(90.0_f64.next_down()), Vec::new());
    let cancelling = Polygon::new(band(89.999), vec![band(89.999_f64.next_up())]);
    for polygon in [tiny, cancelling] {
        assert!(fast_area(&polygon, GeographicAreaCurve::Planar).is_none());
    }
}
