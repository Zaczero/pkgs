//! Joint interface edits and original-recipient field preservation.

use crate::crs::{GeodesicMetric, MetricModel, ResolvedMetric, SelectedSphere, SphereRadius};
use crate::geographic::GeographicFrame;
use crate::geometry::coverage::coverage_simplify_with_context;
use crate::geometry::graph::ArealLayout;
use crate::geometry::topology::SphericalCoverage;
use crate::geometry::types::SurfaceSide;
use crate::geometry::{
    Coordinates as _, Polygon, Shape, SimplifyMethod, SourceArcContext, TopologyDomain,
};

fn metric(radius: f64) -> GeodesicMetric {
    let mut model = crate::crs::metric_model(Some("EPSG:4326")).unwrap();
    let MetricModel::Geodesic { sphere, .. } = &mut model else {
        panic!("the measuring CRS is geographic")
    };
    *sphere = Some(SelectedSphere::Radius(SphereRadius::new(radius).unwrap()));
    GeodesicMetric::from_model(&model).unwrap()
}

fn polygon(wkt: &str, side: SurfaceSide) -> Shape {
    let Shape::Polygon(polygon) = crate::io::parse_wkt(wkt).unwrap() else {
        panic!("the fixture is polygonal")
    };
    let sides = vec![side; polygon.rings().len()];
    Shape::Polygon(polygon.with_surface_sides(sides).unwrap())
}

#[rstest::rstest]
#[case::dp(SimplifyMethod::Dp)]
#[case::vw(SimplifyMethod::Vw)]
#[cfg_attr(miri, ignore = "native spherical construction and PROJ")]
fn complementary_rows_share_one_edit_and_keep_their_own_fields(#[case] method: SimplifyMethod) {
    let rows = [
        polygon(
            "POLYGON ZM((0 0 11 1,1 0.05 22 2,2 0 33 3,2 2 44 4,1 2.05 55 5,0 2 66 6,0 0 11 1))",
            SurfaceSide::Left,
        ),
        polygon(
            "POLYGON ZM((0 0 111 101,1 0.05 122 102,2 0 133 103,2 2 144 104,1 2.05 155 105,0 2 166 106,0 0 111 101))",
            SurfaceSide::Right,
        ),
    ];
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    let context = SourceArcContext::new(domain, None);
    assert!(SphericalCoverage::build(&rows, domain).unwrap().is_valid());
    // All interfaces are shared even though the occupied union has no boundary.
    let output = coverage_simplify_with_context(
        &rows,
        0.05,
        method,
        false,
        &ResolvedMetric::Geodesic(metric(7.0)),
        &context,
    )
    .unwrap();
    assert_eq!(output.len(), 2);
    let simplified = SphericalCoverage::build(&output, domain).unwrap();
    assert!(simplified.is_valid());
    assert!(matches!(
        &simplified.union_support().layout().areal,
        ArealLayout::Full
    ));
    for (row, shape) in output.iter().enumerate() {
        let Shape::Polygon(polygon) = shape else {
            panic!("the row remains polygonal")
        };
        let coordinates = polygon.shell().unwrap().coords();
        // Two removable bends make the result independent of the cycle anchor.
        assert!(coordinates.coord_count() < 7, "a small bend is removed");
        assert!(
            coordinates.coord_count() >= 5,
            "the four large corners survive"
        );
        let (z, m) = if row == 0 {
            ([11.0, 22.0, 33.0, 44.0, 55.0, 66.0], [
                1.0, 2.0, 3.0, 4.0, 5.0, 6.0,
            ])
        } else {
            ([111.0, 122.0, 133.0, 144.0, 155.0, 166.0], [
                101.0, 102.0, 103.0, 104.0, 105.0, 106.0,
            ])
        };
        for point in coordinates {
            assert!(
                z.contains(&point.z().unwrap()),
                "Z comes from the original recipient"
            );
            assert!(
                m.contains(&point.m().unwrap()),
                "M comes from the original recipient"
            );
        }
    }
}

#[rstest::rstest]
#[case::dp(SimplifyMethod::Dp)]
#[case::vw(SimplifyMethod::Vw)]
#[cfg_attr(miri, ignore = "native spherical construction and PROJ")]
fn a_shared_hole_keeps_its_role_while_the_exterior_is_pinned(#[case] method: SimplifyMethod) {
    let rows = [
        polygon(
            "POLYGON((-5 -5,5 -5,5 5,-5 5,-5 -5),(0 0,0 2,1 2.05,2 2,2 0,1 0.05,0 0))",
            SurfaceSide::Left,
        ),
        polygon(
            "POLYGON((0 0,0 2,1 2.05,2 2,2 0,1 0.05,0 0))",
            SurfaceSide::Right,
        ),
    ];
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    assert!(SphericalCoverage::build(&rows, domain).unwrap().is_valid());
    let output = coverage_simplify_with_context(
        &rows,
        0.05,
        method,
        false,
        &ResolvedMetric::Geodesic(metric(7.0)),
        &SourceArcContext::new(domain, None),
    )
    .unwrap();
    assert!(
        SphericalCoverage::build(&output, domain)
            .unwrap()
            .is_valid()
    );
    let Shape::Polygon(donut) = &output[0] else {
        panic!("the donut stays polygonal")
    };
    assert_eq!(
        donut.shell().unwrap().coord_count(),
        5,
        "the unshared exterior is pinned"
    );
    assert_eq!(donut.holes().len(), 1);
    assert_eq!(donut.ring_interior(1), Some(SurfaceSide::Left));
    assert!(
        donut.holes().next().unwrap().coord_count() < 7,
        "the shared hole is simplified"
    );
}

#[test]
#[cfg_attr(miri, ignore = "native spherical construction and PROJ")]
fn unshared_exterior_is_pinned_and_full_has_no_invented_boundary() {
    let row = polygon("POLYGON((0 0,1 0.05,2 0,2 2,0 2,0 0))", SurfaceSide::Left);
    let context = SourceArcContext::new(TopologyDomain::Spherical(GeographicFrame::crs84()), None);
    let metric = ResolvedMetric::Geodesic(metric(7.0));
    let pinned = coverage_simplify_with_context(
        std::slice::from_ref(&row),
        0.05,
        SimplifyMethod::Dp,
        false,
        &metric,
        &context,
    )
    .unwrap();
    assert_eq!(pinned, vec![row]);
    let full = Shape::Polygon(Polygon::full());
    let output = coverage_simplify_with_context(
        std::slice::from_ref(&full),
        1.0,
        SimplifyMethod::Vw,
        true,
        &metric,
        &context,
    )
    .unwrap();
    assert_eq!(output, vec![full]);
}
