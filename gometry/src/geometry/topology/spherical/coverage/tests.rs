//! Known-region controls for whole gaps, recipient ownership and interface views.

use super::*;
use crate::geometry::space::{DirectedRegionAdmission, Space};
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{Polygon, Ring};

fn surface(a: f64, b: f64) -> crate::crs::ResolvedMetric {
    crate::crs::ResolvedMetric::Geodesic(
        crate::crs::GeodesicMetric::from_model(
            &crate::crs::metric_model(Some(&format!("+proj=longlat +a={a} +b={b} +type=crs")))
                .unwrap(),
        )
        .unwrap(),
    )
}

fn ring(wkt: &str) -> Ring {
    let Shape::Polygon(polygon) = crate::io::parse_wkt(wkt).unwrap() else {
        unreachable!()
    };
    polygon.shell().unwrap().clone()
}

fn domain() -> TopologyDomain {
    TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84())
}

/// Admit the written ring directions as the geographic source regions.
fn directed_rows(rows: &[Shape]) -> Vec<Shape> {
    DirectedRegionAdmission::default()
        .admit_shapes(rows, |_| true)
        .unwrap_or_else(|| rows.to_vec())
}

#[test]
fn original_coverage_matches_meridian_endpoints_before_publication() {
    let polygon = |wkt| {
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(ring(wkt), SurfaceSide::Left),
            Vec::new(),
        ))
    };
    let west = polygon("POLYGON((34 1,37 1,37 9,34 9,34 1))");
    let east = polygon("POLYGON((37 1,40 1,40 9,37 9,37 1))");
    let split = polygon("POLYGON((37 1,40 1,40 9,37 9,37 5,37 1))");
    let valid =
        |rows: &[&Shape]| coverage::coverage_is_valid_with_domain(rows, domain(), None).unwrap();
    assert!(valid(&[&west, &east]));
    assert!(!valid(&[&west, &split]));
    // Cleaning may repair interfaces, but only after admitting each member.
    assert!(spherical_coverage_members_are_valid(&[&west, &split], domain()).unwrap());
    let full = Shape::Polygon(Polygon::full());
    assert!(valid(&[&full]));
    assert!(!valid(&[&full, &east]));
    assert!(spherical_coverage_members_are_valid(&[&full, &east], domain()).unwrap());
    let crossing = polygon("POLYGON((0 0,20 20,0 20,20 0,0 0))");
    assert!(!spherical_coverage_members_are_valid(&[&crossing], domain()).unwrap());
    let context: SourceArcContext<'_, '_> = SourceArcContext::new(domain(), None);
    let empty = Shape::typed_empty(crate::geometry::GeometryKind::Polygon, CoordinateAxes::XYZM);
    assert!(matches!(
        crate::geometry::coverage_union_topo(&[empty], &context).unwrap(),
        Shape::Empty(crate::geometry::GeometryKind::Polygon, CoordinateAxes::XYZM)
    ));
    assert!(matches!(
        crate::geometry::coverage_union_topo(&[full], &context).unwrap(),
        Shape::Polygon(polygon) if polygon.is_full()
    ));
}

#[test]
fn spherical_coverage_dissolve_keeps_boundary_records_and_checks_original_interfaces() {
    let polygon = |wkt| {
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(ring(wkt), SurfaceSide::Left),
            Vec::new(),
        ))
    };
    let west = polygon("POLYGON ZM ((0 0 1 10,20 20 3 30,0 20 4 40,0 0 1 10))");
    let east = polygon("POLYGON ZM ((0 0 1 10,20 0 2 20,20 20 3 30,0 0 1 10))");
    let expected = polygon("POLYGON ZM ((0 0 1 10,20 0 2 20,20 20 3 30,0 20 4 40,0 0 1 10))");
    let context: SourceArcContext<'_, '_> = SourceArcContext::new(domain(), None);
    for rows in [[&west, &east], [&east, &west]] {
        let output = crate::geometry::coverage_union_topo(&rows, &context).unwrap();
        let Shape::Polygon(output) = output else {
            panic!("the two occupied cells dissolve into one polygon");
        };
        assert_eq!(output.holes().len(), 0);
        let records = |ring: &Ring| {
            let mut values = ring
                .coords()
                .iter()
                .take(4)
                .map(|point| [point.x, point.y, point.z().unwrap(), point.m().unwrap()])
                .map(|record| record.map(f64::to_bits))
                .collect::<Vec<_>>();
            values.sort_unstable();
            values
        };
        let Shape::Polygon(expected) = &expected else {
            unreachable!()
        };
        let shell = output.shell().unwrap();
        assert_eq!(shell.coords().len(), 5);
        assert_eq!(records(shell), records(expected.shell().unwrap()));
        let shape = Shape::Polygon(output);
        let TopologyDomain::Spherical(frame) = domain() else {
            unreachable!()
        };
        for (point, inside) in [
            ([5.0, 15.0], true),
            ([15.0, 5.0], true),
            ([-5.0, 5.0], false),
        ] {
            assert_eq!(
                super::super::spherical_relate(
                    &shape,
                    &Shape::Point(Point::new_raw_xy(point[0], point[1])),
                    frame,
                )
                .unwrap()
                .is_intersects(),
                inside,
            );
        }
    }
    // A genuine stored T-junction on the shared meridian must be rejected.
    let west = polygon("POLYGON((0 0,0 10,0 20,-20 0,0 0))");
    let east = polygon("POLYGON((0 0,20 0,0 20,0 0))");
    let error = crate::geometry::coverage_union_topo(&[&west, &east], &context).unwrap_err();
    assert!(matches!(
        error.kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::InvalidCoverage {
            operation: "coverage_union_all"
        })
    ));
    let linework = coverage::coverage_invalid_edges_measured(
        &[west, east],
        0.0,
        domain(),
        &|| panic!("zero-gap diagnostics have no measurement duty"),
        &context,
    )
    .unwrap();
    assert_eq!(linework.len(), 2);
    for row in linework {
        assert!(matches!(row, Shape::LineString(_)));
        let mut coordinates = Vec::new();
        row.for_each_point(|point| coordinates.push([point.x.to_bits(), point.y.to_bits()]));
        coordinates.sort_unstable();
        assert_eq!(
            coordinates,
            [0.0_f64, 10.0, 20.0].map(|latitude| [0.0_f64.to_bits(), latitude.to_bits()]),
        );
    }
}

#[test]
fn spherical_first_owner_clean_keeps_a_boundary_free_winner() {
    let full = Shape::Polygon(Polygon::full());
    let island = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(ring("POLYGON((0 0,45 0,0 45,0 0))"), SurfaceSide::Left),
        Vec::new(),
    ));
    let context: SourceArcContext<'_, '_> = SourceArcContext::new(domain(), None);
    let clean = |rows: &[&Shape]| {
        crate::geometry::coverage_clean(rows, 0.0, 0.0, CoverageOverlapRule::MinIndex, &context)
            .unwrap()
    };
    let full_first = clean(&[&full, &island]);
    assert!(matches!(&full_first[..], [
        Shape::Polygon(polygon),
        Shape::Empty(crate::geometry::GeometryKind::Polygon, CoordinateAxes::XY)
    ] if polygon.is_full()));
    let island_first = clean(&[&island, &full]);
    assert_eq!(island_first.len(), 2);
    let TopologyDomain::Spherical(frame) = domain() else {
        unreachable!()
    };
    for (index, row) in island_first.iter().enumerate() {
        for (point, owner) in [([10.0, 10.0], 0), ([-45.0, 0.0], 1)] {
            let query = Shape::Point(Point::new_raw_xy(point[0], point[1]));
            assert_eq!(
                super::super::spherical_relate(row, &query, frame)
                    .unwrap()
                    .is_intersects(),
                index == owner,
            );
        }
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot construct the selected CRS metric")]
fn spherical_longest_border_keeps_the_nested_row_and_skips_a_full_tie() {
    let full = Shape::Polygon(Polygon::full());
    let island = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(ring("POLYGON((0 0,45 0,0 45,0 0))"), SurfaceSide::Left),
        Vec::new(),
    ));
    let context: SourceArcContext<'_, '_> = SourceArcContext::new(domain(), None);
    let clean = |rows: &[&Shape], metric: &coverage::CoverageMetricAccess<'_>| {
        let crate::geometry::CoverageCleanOutput::Shapes(output) =
            crate::geometry::coverage_clean_output(
                rows,
                0.0,
                0.0,
                CoverageOverlapRule::LongestBorder,
                metric,
                &context,
                Space::default(),
            )
            .unwrap()
        else {
            panic!("spherical cleaning publishes recipient shapes");
        };
        output
    };
    let tied = clean(&[&full, &full], &|| {
        panic!("Full tie has no physical border")
    });
    assert!(matches!(&tied[..], [
        Shape::Polygon(polygon),
        Shape::Empty(crate::geometry::GeometryKind::Polygon, CoordinateAxes::XY)
    ] if polygon.is_full()));

    // Only the island ends at the overlap perimeter. The earlier Full row
    // continues on the far side of every span and wins none of that border.
    let selected = surface(7.0, 6.9);
    let output = clean(&[&full, &island], &|| Ok(&selected));
    let TopologyDomain::Spherical(frame) = domain() else {
        unreachable!()
    };
    for (point, owner) in [([10.0, 10.0], 1), ([-45.0, 0.0], 0)] {
        let query = Shape::Point(Point::new_raw_xy(point[0], point[1]));
        for (index, row) in output.iter().enumerate() {
            assert_eq!(
                super::super::spherical_relate(row, &query, frame)
                    .unwrap()
                    .is_intersects(),
                index == owner,
            );
        }
    }
}

#[rstest::rstest]
#[case::unit_sphere(1.0, 1.0, 0.025, true)]
#[case::larger_sphere(2.0, 2.0, 0.025, false)]
#[case::oblate(7.0, 6.9, 0.2, true)]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute native spherical and CRS construction"
)]
fn opposite_small_gaps_use_the_selected_surface(
    #[case] a: f64,
    #[case] b: f64,
    #[case] width: f64,
    #[case] filled: bool,
) {
    let source = surface(1.0, 1.0);
    let crate::crs::ResolvedMetric::Geodesic(source) = source else {
        unreachable!()
    };
    let access = || Ok(&source);
    let context = SourceArcContext::new(domain(), Some(&access));
    let selected = surface(a, b);
    // Complement of one one-degree square, with its opposite square removed:
    // two disconnected gaps, neither privileged as an exterior.
    let shape = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(ring("POLYGON((0 0,1 0,1 1,0 1,0 0))"), SurfaceSide::Right),
        vec![SurfaceRing::new(
            ring("POLYGON((180 -1,181 -1,181 0,180 0,180 -1))"),
            SurfaceSide::Right,
        )],
    ));
    let coverage = SphericalCoverage::build(&[shape], domain()).unwrap();
    let output = coverage
        .clean(
            CoverageOverlapRule::MinIndex,
            width,
            &|| Ok(&selected),
            &context,
        )
        .unwrap();
    // A one-degree square has diameter below .018 on the unit sphere, but its
    // center has clearance above .008 radians. Doubling radius therefore moves
    // the diameter from below .025 to above .025. The oblate a=7 case has an
    // enclosing meridian diameter below .13, so .2 admits both complete gaps.
    assert_eq!(
        matches!(&output[0], Shape::Polygon(polygon) if polygon.is_full()),
        filled
    );
    for point in [(0.5, 0.5), (180.5, -0.5)] {
        assert_eq!(
            super::super::spherical_relate(
                &output[0],
                &Shape::Point(Point::new_raw_xy(point.0, point.1)),
                crate::geographic::GeographicFrame::crs84(),
            )
            .unwrap()
            .is_intersects(),
            filled
        );
    }
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute native spherical and CRS construction"
)]
fn area_ownership_uses_the_selected_surface() {
    let rows = [
        crate::io::parse_wkt(
            "MULTIPOLYGON(((0 60,10 60,10 70,0 70,0 60)),((40 0,41 0,41 1,40 1,40 0)))",
        )
        .unwrap(),
        crate::io::parse_wkt(
            "MULTIPOLYGON(((0 0,10 0,10 4.3,0 4.3,0 0)),((40 0,41 0,41 1,40 1,40 0)))",
        )
        .unwrap(),
    ];
    let dot = |a: [f64; 3], b: [f64; 3]| a.into_iter().zip(b).map(|(a, b)| a * b).sum::<f64>();
    let cross =
        |[a, b, c]: [f64; 3], [d, e, f]: [f64; 3]| [b * f - c * e, c * d - a * f, a * e - b * d];
    let normal = |longitude: f64, latitude: f64| {
        let (s, c) = latitude.to_radians().sin_cos();
        let (y, x) = longitude.to_radians().sin_cos();
        [c * x, c * y, s]
    };
    let rectangle_angle = |south, north| {
        let [a, b, c, d] = [
            normal(0.0, south),
            normal(10.0, south),
            normal(10.0, north),
            normal(0.0, north),
        ];
        [[a, b, c], [a, c, d]]
            .into_iter()
            .map(|[a, b, c]| {
                2.0 * dot(a, cross(b, c))
                    .abs()
                    .atan2(1.0 + dot(a, b) + dot(b, c) + dot(c, a))
            })
            .sum::<f64>()
    };
    let high = rectangle_angle(60.0, 70.0);
    let low = rectangle_angle(0.0, 4.3);
    assert!(low > high);
    // The low patch stays below five degrees; the high patch stays above sixty.
    // Their normal-sphere solid angles and independent Gauss area-density
    // bounds separate the choices. The identical common patch cancels.
    assert!(
        (4.3_f64.to_radians().tan() / 5.0_f64.to_radians().cos()).atan() < 5.0_f64.to_radians()
    );
    let ratio = 6.9 / 7.0;
    let density = |latitude: f64| {
        ratio * ratio / (1.0 - (1.0 - ratio * ratio) * latitude.to_radians().sin().powi(2)).powi(2)
    };
    assert!(high * density(60.0) > low * density(5.0));
    let rows = directed_rows(&rows);
    let context: SourceArcContext<'_, '_> = SourceArcContext::new(domain(), None);
    for (selected, owner) in [(surface(1.0, 1.0), 1), (surface(7.0, 6.9), 0)] {
        let crate::geometry::CoverageCleanOutput::Shapes(output) =
            crate::geometry::coverage_clean_output(
                &rows,
                0.0,
                0.0,
                CoverageOverlapRule::MaxArea,
                &|| Ok(&selected),
                &context,
                Space::default(),
            )
            .unwrap()
        else {
            panic!("spherical cleaning publishes recipient shapes");
        };
        for (row, shape) in output.iter().enumerate() {
            assert_eq!(
                super::super::spherical_relate(
                    shape,
                    &Shape::Point(Point::new_raw_xy(40.5, 0.5)),
                    crate::geographic::GeographicFrame::crs84()
                )
                .unwrap()
                .is_intersects(),
                row == owner
            );
        }
    }
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute native spherical and CRS construction"
)]
fn a_narrow_neck_does_not_fill_part_of_a_wide_gap() {
    let selected = surface(1.0, 1.0);
    let crate::crs::ResolvedMetric::Geodesic(metric) = &selected else {
        unreachable!()
    };
    let access = || Ok(metric);
    let context = SourceArcContext::new(domain(), Some(&access));
    let gap = ring("POLYGON((0 0,4 0,4 1.9,8 1.9,8 0,12 0,12 4,8 4,8 2.1,4 2.1,4 4,0 4,0 0))");
    let occupied = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(gap, SurfaceSide::Right),
        Vec::new(),
    ));
    let coverage = SphericalCoverage::build(&[occupied], domain()).unwrap();
    // The neck is about .0035 radians wide. A chamber contains a disk with
    // radius above .03 radians, so a .02 diameter cannot admit the component.
    let output = coverage
        .clean(
            CoverageOverlapRule::MinIndex,
            0.02,
            &|| Ok(&selected),
            &context,
        )
        .unwrap();
    for (x, y) in [(6.0, 2.0), (2.0, 2.0)] {
        assert!(
            !super::super::spherical_relate(
                &output[0],
                &Shape::Point(Point::new_raw_xy(x, y)),
                crate::geographic::GeographicFrame::crs84(),
            )
            .unwrap()
            .is_intersects()
        );
    }
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute native spherical and CRS construction"
)]
fn gap_recipient_is_the_row_remaining_after_overlap_ownership() {
    let selected = surface(1.0, 1.0);
    let crate::crs::ResolvedMetric::Geodesic(metric) = &selected else {
        unreachable!()
    };
    let access = || Ok(metric);
    let context = SourceArcContext::new(domain(), Some(&access));
    let rows = [
        crate::io::parse_wkt("POLYGON ZM((0 0 1 10,10 0 1 10,10 10 1 10,0 10 1 10,0 0 1 10),(3 3 1 10,3 4 1 10,4 4 1 10,4 3 1 10,3 3 1 10))").unwrap(),
        crate::io::parse_wkt("MULTIPOLYGON ZM(((0 0 11 101,10 0 11 101,10 10 11 101,0 10 11 101,0 0 11 101),(3 3 11 101,3 4 11 101,4 4 11 101,4 3 11 101,3 3 11 101)),((20 0 11 101,21 0 11 101,21 1 11 101,20 1 11 101,20 0 11 101)))").unwrap(),
    ];
    let coverage = SphericalCoverage::build(&directed_rows(&rows), domain()).unwrap();
    let output = coverage
        .clean(
            CoverageOverlapRule::MaxArea,
            0.03,
            &|| Ok(&selected),
            &context,
        )
        .unwrap();
    assert!(output[0].is_empty());
    assert_eq!(output[0].axes(), CoordinateAxes::XYZM);
    assert_eq!(output[1].axes(), CoordinateAxes::XYZM);
    assert!(
        super::super::spherical_relate(
            &output[1],
            &Shape::Point(Point::new_raw_xy(3.5, 3.5)),
            crate::geographic::GeographicFrame::crs84(),
        )
        .unwrap()
        .is_intersects()
    );
    output[1]
        .try_for_each_point(|point| {
            assert_eq!(point.z(), Some(11.0));
            assert_eq!(point.m(), Some(101.0));
            Ok::<_, crate::error::Error>(())
        })
        .unwrap();
}
