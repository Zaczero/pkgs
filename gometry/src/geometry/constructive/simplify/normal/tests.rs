//! Model, whole-member topology and source-field controls for spherical edits.

use super::{deviation_area, simplify};
use crate::crs::{GeodesicMetric, MetricModel, SelectedSphere, SphereRadius};
use crate::geographic::GeographicFrame;
use crate::geometry::topology::SphericalCoverage;
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{
    CoordSeq, CoordinateAxes, Coordinates as _, LineSeq, Point, Polygon, Ring, Shape,
    SimplifyMethod,
};

fn metric(radius: f64) -> GeodesicMetric {
    let mut model = crate::crs::metric_model(Some("EPSG:4326")).unwrap();
    let MetricModel::Geodesic { sphere, .. } = &mut model else {
        panic!("the measuring CRS is geographic")
    };
    *sphere = Some(SelectedSphere::Radius(SphereRadius::new(radius).unwrap()));
    GeodesicMetric::from_model(&model).unwrap()
}

#[rstest::rstest]
#[case::dp(SimplifyMethod::Dp)]
#[case::vw(SimplifyMethod::Vw)]
#[cfg_attr(miri, ignore = "native spherical construction and PROJ")]
fn useful_reduction_keeps_endpoint_fields_and_boundary_free_full(#[case] method: SimplifyMethod) {
    let line =
        crate::io::parse_wkt("LINESTRING ZM(0 0 11 1,1 0.1 22 3,2 0 33 7,3 0 44 15)").unwrap();
    let input = Shape::geometry_collection(vec![Shape::Polygon(Polygon::full()), line]).unwrap();
    let output = simplify(
        &input,
        GeographicFrame::crs84(),
        &metric(7.0),
        0.7,
        method,
        true,
    )
    .unwrap();
    let Shape::GeometryCollection(members) = output else {
        panic!("member scope is retained")
    };
    let [surface, Shape::LineString(line), ..] = members.as_slice() else {
        panic!("the second member remains a line")
    };
    assert_eq!(*surface, Shape::Polygon(Polygon::full()));
    assert_eq!(line.coord_count(), 2);
    assert_eq!(line.point_at(0).z(), Some(11.0));
    assert_eq!(line.point_at(0).m(), Some(1.0));
    assert_eq!(line.point_at(1).z(), Some(44.0));
    assert_eq!(line.point_at(1).m(), Some(15.0));
}

#[rstest::rstest]
#[case::dp_point(SimplifyMethod::Dp, "POINT(2 0)")]
#[case::vw_point(SimplifyMethod::Vw, "POINT(2 0)")]
#[case::dp_route(SimplifyMethod::Dp, "LINESTRING(2 -1,2 1)")]
#[case::vw_route(SimplifyMethod::Vw, "LINESTRING(2 -1,2 1)")]
#[cfg_attr(miri, ignore = "native spherical construction and PROJ")]
fn a_nested_member_prevents_a_new_route_contact(
    #[case] method: SimplifyMethod,
    #[case] constraint: &str,
) {
    let input = crate::io::parse_wkt(&format!(
        "GEOMETRYCOLLECTION(GEOMETRYCOLLECTION(LINESTRING(0 0,0 3,4 3,4 0)),{constraint})",
    ))
    .unwrap();
    let metric = metric(7.0);
    let unrestricted = simplify(
        &input,
        GeographicFrame::crs84(),
        &metric,
        1.4,
        method,
        false,
    )
    .unwrap();
    let Shape::GeometryCollection(unrestricted) = unrestricted else {
        panic!("outer scope retained")
    };
    let [Shape::GeometryCollection(unrestricted), ..] = unrestricted.as_slice() else {
        panic!("nested scope retained")
    };
    let [Shape::LineString(unrestricted), ..] = unrestricted.as_slice() else {
        panic!("the unconstrained route remains a line")
    };
    assert_eq!(
        unrestricted.coord_count(),
        2,
        "the metric permits the endpoint shortcut"
    );
    let output = simplify(&input, GeographicFrame::crs84(), &metric, 1.4, method, true).unwrap();
    let Shape::GeometryCollection(outer) = output else {
        panic!("outer scope retained")
    };
    let [Shape::GeometryCollection(inner), obstacle, ..] = outer.as_slice() else {
        panic!("nested scope retained")
    };
    let [Shape::LineString(route), ..] = inner.as_slice() else {
        panic!("the constrained route remains a line")
    };
    assert!(
        route.coord_count() > 2,
        "the endpoint shortcut touches the point"
    );
    match obstacle {
        Shape::Point(point) => {
            // The canonical codec may round its ordinary angular spelling.
            assert!((point.x - 2.0).abs() < 1e-10 && point.y.abs() < 1e-10);
        },
        Shape::LineString(line) => assert_eq!(line.coord_count(), 2),
        other @ (Shape::MultiPoint(_)
        | Shape::MultiLineString(_)
        | Shape::Polygon(_)
        | Shape::MultiPolygon(_)
        | Shape::GeometryCollection(_)
        | Shape::Empty(..)) => {
            panic!("the constrained point or route changed kind: {other:?}")
        },
        Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
    }
}

#[rstest::rstest]
#[case::dp(SimplifyMethod::Dp)]
#[case::vw(SimplifyMethod::Vw)]
#[cfg_attr(miri, ignore = "native spherical construction and PROJ")]
fn shared_coordinate_columns_do_not_turn_a_multipoint_into_a_path(#[case] method: SimplifyMethod) {
    let coordinates = CoordSeq::try_from_xy(&[
        Point::new_raw_xy(0.0, 0.0).xy(),
        Point::new_raw_xy(1.0, 0.0).xy(),
        Point::new_raw_xy(2.0, 0.0).xy(),
        Point::new_raw_xy(3.0, 0.0).xy(),
    ])
    .unwrap();
    let points = Shape::multi_point(CoordinateAxes::XY, coordinates.clone());
    let input = Shape::geometry_collection(vec![
        Shape::LineString(LineSeq::try_new(coordinates).unwrap()),
        points,
    ])
    .unwrap();
    let output = simplify(
        &input,
        GeographicFrame::crs84(),
        &metric(7.0),
        0.7,
        method,
        true,
    )
    .unwrap();
    let Shape::GeometryCollection(members) = output else {
        panic!("member scope retained")
    };
    let [Shape::LineString(line), Shape::MultiPoint(points), ..] = members.as_slice() else {
        panic!("the line and multipoint retain their member slots")
    };
    assert_eq!(line.coord_count(), 2);
    assert_eq!(points.coord_count(), 4);
}

#[rstest::rstest]
#[case::octant([[0.0,0.0], [90.0,0.0], [0.0,90.0]], std::f64::consts::FRAC_PI_2)]
#[case::hemisphere([[0.0,0.0], [120.0,0.0], [240.0,0.0]], std::f64::consts::TAU)]
#[case::backtrack([[0.0,0.0], [30.0,0.0], [15.0,0.0]], 0.0)]
#[cfg_attr(
    miri,
    ignore = "the measuring surface resolves CRS metadata through PROJ"
)]
fn vw_deviation_uses_normal_edges_and_the_smaller_filling(
    #[case] xy: [[f64; 2]; 3],
    #[case] expected: f64,
) {
    let points = xy.map(|[x, y]| Point::new_raw_xy(x, y));
    let metric = metric(1.0);
    for points in [points, [points[2], points[1], points[0]]] {
        let score =
            deviation_area(&metric, GeographicFrame::crs84(), points, f64::INFINITY).unwrap();
        let score = score.expect("the shortcut is an admitted minor arc");
        assert!((score - expected).abs() < 1e-12, "{score} vs {expected}");
    }
}

#[test]
#[cfg_attr(miri, ignore = "native spherical construction and PROJ")]
fn dp_keeps_the_original_arc_excursion_after_greedy_removals() {
    let input = crate::io::parse_wkt("LINESTRING(-80 0,-60 10,60 10,80 0)").unwrap();
    let output = simplify(
        &input,
        GeographicFrame::crs84(),
        &metric(7.0),
        7.0 * 15.0_f64.to_radians(),
        SimplifyMethod::Dp,
        false,
    )
    .unwrap();
    let Shape::LineString(line) = output else {
        panic!("the retained route remains a line")
    };
    // Disable topology preservation so only the complete-original-window
    // distance test can reject the vertex-only endpoint replacement.
    assert!(line.coord_count() > 2);
}

#[rstest::rstest]
#[case::dp(SimplifyMethod::Dp)]
#[case::vw(SimplifyMethod::Vw)]
#[cfg_attr(miri, ignore = "native spherical construction and PROJ")]
fn closed_line_and_surface_ring_keep_distinct_roles_on_shared_columns(
    #[case] method: SimplifyMethod,
) {
    let coordinates = CoordSeq::try_from_xy(&[
        Point::new_raw_xy(0.0, 0.0).xy(),
        Point::new_raw_xy(0.0, 3.0).xy(),
        Point::new_raw_xy(4.0, 3.0).xy(),
        Point::new_raw_xy(4.0, 0.0).xy(),
        Point::new_raw_xy(0.0, 0.0).xy(),
    ])
    .unwrap();
    let line = Shape::LineString(LineSeq::try_new(coordinates.clone()).unwrap());
    let polygon = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(
            Ring::try_from_closed(coordinates).unwrap(),
            SurfaceSide::Right,
        ),
        Vec::new(),
    ));
    let input = Shape::geometry_collection(vec![line, polygon]).unwrap();
    let output = simplify(
        &input,
        GeographicFrame::crs84(),
        &metric(7.0),
        1.4,
        method,
        false,
    )
    .unwrap();
    let Shape::GeometryCollection(members) = output else {
        panic!("member scope retained")
    };
    let [Shape::LineString(line), Shape::Polygon(polygon), ..] = members.as_slice() else {
        panic!("the closed line and selected surface retain their member slots")
    };
    assert_eq!(line.coord_count(), 3);
    assert_eq!(polygon.shell().unwrap().coord_count(), 4);
    assert_eq!(polygon.ring_interior(0), Some(SurfaceSide::Right));
}

#[rstest::rstest]
#[case::dp_left(SimplifyMethod::Dp, SurfaceSide::Left)]
#[case::dp_right(SimplifyMethod::Dp, SurfaceSide::Right)]
#[case::vw_left(SimplifyMethod::Vw, SurfaceSide::Left)]
#[case::vw_right(SimplifyMethod::Vw, SurfaceSide::Right)]
#[cfg_attr(miri, ignore = "native spherical construction and PROJ")]
fn a_point_absorbed_by_area_still_constrains_selected_side(
    #[case] method: SimplifyMethod,
    #[case] side: SurfaceSide,
) {
    use crate::geometry::topology::SelectedSphericalComplex;

    let Shape::Polygon(raw) = crate::io::parse_wkt("POLYGON((0 0,0 3,4 3,4 0,0 0))").unwrap()
    else {
        panic!("the input is polygonal")
    };
    let polygon = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(raw.shell().unwrap().clone(), side),
        Vec::new(),
    ));
    let point = Point::new_raw_xy(0.5, 2.5);
    let input = Shape::geometry_collection(vec![polygon, Shape::Point(point)]).unwrap();
    let output = simplify(
        &input,
        GeographicFrame::crs84(),
        &metric(7.0),
        1.4,
        method,
        true,
    )
    .unwrap();
    let Shape::GeometryCollection(members) = output else {
        panic!("member scope retained")
    };
    let [surface @ Shape::Polygon(polygon), ..] = members.as_slice() else {
        panic!("the selected surface remains polygonal")
    };
    assert_eq!(polygon.ring_interior(0), Some(side));
    let complex = SelectedSphericalComplex::build(surface, GeographicFrame::crs84()).unwrap();
    let ray = gometry_spherical_sys::Ray {
        coordinates: complex.site_ray(point).unwrap(),
    };
    let mut query = complex.selected_query().unwrap();
    // SAFETY: the admitted source codec supplies this finite unit direction,
    // and the query keeps the same canonical source owner borrowed.
    let covered = unsafe { query.covers_point(ray) }.unwrap();
    assert_eq!(covered, side == SurfaceSide::Right);
}

#[rstest::rstest]
#[case::dp(SimplifyMethod::Dp)]
#[case::vw(SimplifyMethod::Vw)]
#[cfg_attr(miri, ignore = "native spherical construction and PROJ")]
fn holes_retain_their_original_selected_sides(#[case] method: SimplifyMethod) {
    let Shape::Polygon(raw) =
        crate::io::parse_wkt("POLYGON((0 0,0 3,4 3,4 0,0 0),(1 1,1 1.5,1.5 1.5,1.5 1,1 1))")
            .unwrap()
    else {
        panic!("polygonal input")
    };
    let input = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Right),
        raw.holes()
            // A hole excludes the side opposite its polygon-interior side.
            // This clockwise hole keeps the polygon on its exterior (left).
            .map(|ring| SurfaceRing::new(ring.clone(), SurfaceSide::Left))
            .collect(),
    ));
    assert!(
        SphericalCoverage::build(
            std::slice::from_ref(&input),
            crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84()),
        )
        .unwrap()
        .is_valid(),
        "the selected shell and excluded hole form a valid input surface"
    );
    let output = simplify(
        &input,
        GeographicFrame::crs84(),
        &metric(7.0),
        1.4,
        method,
        true,
    )
    .unwrap();
    let Shape::Polygon(output) = output else {
        panic!("the holed surface remains polygonal")
    };
    assert_eq!(output.holes().len(), 1);
    assert_eq!(output.ring_interior(0), Some(SurfaceSide::Right));
    assert_eq!(output.ring_interior(1), Some(SurfaceSide::Left));
}
