//! Native Chart source-window, recipient and seam-preservation controls.

use crate::crs::{MetricModel, ResolvedMetric, SelectedSphere, SphereRadius};
use crate::geographic::GeographicFrame;
use crate::geometry::types::SurfaceSide;
use crate::geometry::{
    Coordinates as _, NativeChartSource, Shape, SimplifyMethod, SourceArcContext, TopologyDomain,
    coverage_simplify_with_context,
};

fn metric() -> ResolvedMetric {
    let mut model = crate::crs::metric_model(Some("EPSG:4326")).unwrap();
    let MetricModel::Geodesic { sphere, .. } = &mut model else {
        panic!("geographic measuring CRS")
    };
    *sphere = Some(SelectedSphere::Radius(SphereRadius::new(7.0).unwrap()));
    ResolvedMetric::from_model(&model).unwrap()
}

fn polygon(wkt: &str, side: SurfaceSide) -> Shape {
    let Shape::Polygon(polygon) = crate::io::parse_wkt(wkt).unwrap() else {
        panic!("polygon fixture")
    };
    let sides = vec![side; polygon.rings().len()];
    Shape::Polygon(polygon.with_surface_sides(sides).unwrap())
}

#[rstest::rstest]
#[case::dp(SimplifyMethod::Dp)]
#[case::vw(SimplifyMethod::Vw)]
#[cfg_attr(miri, ignore = "native PROJ metric resolution")]
fn full_union_interfaces_simplify_once_with_original_recipient_fields(
    #[case] method: SimplifyMethod,
) {
    let rows = [
        polygon(
            "POLYGON ZM((10 10 11 1,11 10.05 22 2,12 10 33 3,12 12 44 4,11 12.05 55 5,10 12 66 6,10 10 11 1))",
            SurfaceSide::Left,
        ),
        polygon(
            "POLYGON ZM((10 10 111 101,11 10.05 122 102,12 10 133 103,12 12 144 104,11 12.05 155 105,10 12 166 106,10 10 111 101))",
            SurfaceSide::Right,
        ),
    ];
    let frame = GeographicFrame::crs84();
    let output = coverage_simplify_with_context(
        &rows,
        0.05,
        method,
        false,
        &metric(),
        &SourceArcContext::new(TopologyDomain::Chart(frame), None),
    )
    .unwrap();
    assert!(
        crate::geometry::coverage_is_valid_with_domain(&output, TopologyDomain::Chart(frame), None)
            .unwrap()
    );
    let union = Shape::geometry_collection(output.clone()).unwrap();
    let source = NativeChartSource::build(&union, frame).unwrap();
    assert!(
        source.query().unwrap().is_full(),
        "the complementary selections still fill the surface"
    );
    for (row, shape) in output.iter().enumerate() {
        let Shape::Polygon(polygon) = shape else {
            panic!("one polygonal recipient")
        };
        let coordinates = polygon.shell().unwrap().coords();
        assert!(
            coordinates.coord_count() < 7,
            "a small bend survives neither cycle anchor"
        );
        for point in coordinates {
            if row == 0 {
                assert!([11.0, 22.0, 33.0, 44.0, 55.0, 66.0].contains(&point.z().unwrap()));
                assert!([1.0, 2.0, 3.0, 4.0, 5.0, 6.0].contains(&point.m().unwrap()));
            } else {
                assert!([111.0, 122.0, 133.0, 144.0, 155.0, 166.0].contains(&point.z().unwrap()));
                assert!([101.0, 102.0, 103.0, 104.0, 105.0, 106.0].contains(&point.m().unwrap()));
            }
        }
    }
}

#[test]
#[cfg_attr(miri, ignore = "native PROJ metric resolution")]
fn seam_crossing_support_keeps_its_branches_and_reduces_local_detail() {
    let row = polygon(
        "POLYGON((170 0,175 0,180 0,-175 0,-170 0,-170 4,-175 4,180 4,175 4,170 4,170 3,169.95 2,170 1,170 0))",
        SurfaceSide::Left,
    );
    let frame = GeographicFrame::crs84();
    let output = coverage_simplify_with_context(
        std::slice::from_ref(&row),
        0.05,
        SimplifyMethod::Dp,
        true,
        &metric(),
        &SourceArcContext::new(TopologyDomain::Chart(frame), None),
    )
    .unwrap();
    assert!(
        crate::geometry::coverage_is_valid_with_domain(&output, TopologyDomain::Chart(frame), None)
            .unwrap()
    );
    let Shape::Polygon(polygon) = &output[0] else {
        panic!("the seam recipient stays polygonal")
    };
    assert!(
        polygon.shell().unwrap().coord_count() < 14,
        "local detail can simplify away from the cut"
    );
    let source = NativeChartSource::build(&output[0], frame).unwrap();
    let query = source.query().unwrap();
    assert!(
        query
            .covers(crate::geometry::Point::new_raw_xy(179.0, 2.0))
            .unwrap()
    );
    assert!(
        query
            .covers(crate::geometry::Point::new_raw_xy(-179.0, 2.0))
            .unwrap()
    );
    assert!(
        !query
            .covers(crate::geometry::Point::new_raw_xy(0.0, 2.0))
            .unwrap()
    );
}

#[test]
#[cfg_attr(miri, ignore = "native PROJ metric resolution")]
#[expect(
    clippy::float_cmp,
    reason = "source seam stations have exact literal coordinates"
)]
fn shared_seam_stations_simplify_with_recipient_fields() {
    let rows = [
        polygon(
            "POLYGON ZM((170 0 1 10,180 0 2 20,180 4 3 30,180 6 4 40,180 7 4.5 45,180 10 5 50,170 10 6 60,170 0 1 10))",
            SurfaceSide::Left,
        ),
        polygon(
            "POLYGON ZM((-180 0 102 120,-170 0 7 70,-170 10 8 80,-180 10 105 150,-180 7 104.5 145,-180 6 104 140,-180 4 103 130,-180 0 102 120))",
            SurfaceSide::Left,
        ),
    ];
    let frame = GeographicFrame::crs84();
    let output = coverage_simplify_with_context(
        &rows,
        0.001,
        SimplifyMethod::Dp,
        true,
        &metric(),
        &SourceArcContext::new(TopologyDomain::Chart(frame), None),
    )
    .unwrap();
    assert!(
        crate::geometry::coverage_is_valid_with_domain(&output, TopologyDomain::Chart(frame), None)
            .unwrap()
    );
    for (row, expected) in output.iter().zip([
        [
            (2.0, 20.0),
            (3.0, 30.0),
            (4.0, 40.0),
            (4.5, 45.0),
            (5.0, 50.0),
        ],
        [
            (102.0, 120.0),
            (103.0, 130.0),
            (104.0, 140.0),
            (104.5, 145.0),
            (105.0, 150.0),
        ],
    ]) {
        let Shape::Polygon(polygon) = row else {
            panic!("polygonal row")
        };
        let mut seam = polygon
            .shell()
            .unwrap()
            .coords()
            .iter()
            .filter(|point| point.x.abs() == 180.0)
            .collect::<Vec<_>>();
        seam.sort_unstable_by(|a, b| a.y.total_cmp(&b.y));
        seam.dedup_by(|a, b| a.y.to_bits() == b.y.to_bits());
        assert!(seam.len() >= 2);
        assert!(seam.len() < 5, "at least one through-station is removed");
        for point in seam {
            let index = [0.0, 4.0, 6.0, 7.0, 10.0]
                .iter()
                .position(|latitude| *latitude == point.y)
                .expect("retained seam point belongs to its source");
            assert_eq!((point.z().unwrap(), point.m().unwrap()), expected[index]);
        }
    }
}

#[test]
#[cfg_attr(miri, ignore = "native PROJ metric resolution")]
fn cyclic_chart_simplification_considers_each_source_anchor() {
    let cases = [
        (
            "POLYGON((0 1.2,-5 1,-5 -1,5 -1,5 1,0 1.2))",
            SurfaceSide::Left,
        ),
        (
            "POLYGON((5 -1,5 1,0 1.2,-5 1,-5 -1,5 -1))",
            SurfaceSide::Left,
        ),
        (
            "POLYGON((0 1.2,5 1,5 -1,-5 -1,-5 1,0 1.2))",
            SurfaceSide::Right,
        ),
    ];
    let frame = GeographicFrame::crs84();
    for (wkt, side) in cases {
        let row = polygon(wkt, side);
        let output = coverage_simplify_with_context(
            std::slice::from_ref(&row),
            0.05,
            SimplifyMethod::Dp,
            true,
            &metric(),
            &SourceArcContext::new(TopologyDomain::Chart(frame), None),
        )
        .unwrap();
        assert!(
            crate::geometry::coverage_is_valid_with_domain(
                &output,
                TopologyDomain::Chart(frame),
                None,
            )
            .unwrap()
        );
        let Shape::Polygon(polygon) = &output[0] else {
            panic!("polygonal row")
        };
        let coords = polygon.shell().unwrap().coords();
        assert!(coords.coord_count() < 6, "the small bend is removed");
        assert!(coords.iter().all(|point| !crate::geometry::same_point(
            point,
            crate::geometry::Point::new_raw_xy(0.0, 1.2),
        )));
    }
}
