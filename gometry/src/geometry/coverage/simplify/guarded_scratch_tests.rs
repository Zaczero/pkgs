use super::TopologyGuard;
use crate::geometry::coverage::simplify_chain_guarded;
use crate::geometry::{Segment, XY};

fn dummy_guard() -> TopologyGuard<'static> {
    TopologyGuard::new(&[], Vec::new())
}

fn collinear_x(index: usize) -> XY {
    XY::new(index as f64, 0.0)
}

#[test]
fn vertex_index_is_lazy_and_adds_no_staging_allocation() {
    use crate::geometry::BulkRTree;
    use crate::test_support::{allocation_count, assert_no_allocations};

    for count in [1, 16, 33] {
        let cloud: Vec<_> = (0..count).map(|index| [f64::from(index), 1.0]).collect();
        let direct_cloud = cloud.clone();
        let mut guard = assert_no_allocations(|| TopologyGuard::new(&[], cloud));
        assert_no_allocations(|| {
            assert!(guard.try_remove(collinear_x(0), collinear_x(1), collinear_x(2), &[]));
        });
        let (direct, direct_allocations) =
            allocation_count(|| BulkRTree::bulk_load_with_params(direct_cloud));
        let (indexed, lazy_allocations) = allocation_count(|| guard.vertex_tree());
        assert_eq!(indexed.size(), direct.size());
        assert_eq!(lazy_allocations, direct_allocations, "vertex count {count}");
        assert_no_allocations(|| {
            assert!(std::ptr::eq(indexed, guard.vertex_tree()));
        });
    }
}

#[test]
fn short_chain_keeps_both_endpoints() {
    let mut guard = dummy_guard();
    let kept =
        simplify_chain_guarded(2, collinear_x, false, &|_, _, _| Ok(None), &mut guard).unwrap();
    assert_eq!(kept, [0, 1]);
}

#[test]
fn declined_candidates_keep_every_vertex() {
    let mut guard = dummy_guard();
    let never = |_: usize, _: usize, _: usize| Ok(None);
    let kept = simplify_chain_guarded(6, collinear_x, false, &never, &mut guard).unwrap();
    assert_eq!(kept, vec![0, 1, 2, 3, 4, 5]);
}

#[test]
fn collinear_removal_keeps_only_endpoints() {
    let mut guard = dummy_guard();
    let drop_all = |_: usize, _: usize, _: usize| Ok(Some(0.0));
    let kept = simplify_chain_guarded(8, collinear_x, false, &drop_all, &mut guard).unwrap();
    assert_eq!(kept, vec![0, 7]);
}

#[test]
fn collinear_removal_keeps_endpoints_in_order() {
    let mut guard = dummy_guard();
    let drop_all = |_: usize, _: usize, _: usize| Ok(Some(0.0));
    let kept = simplify_chain_guarded(5, collinear_x, false, &drop_all, &mut guard).unwrap();
    assert_eq!(kept, vec![0, 4]);
    let ring = [
        XY::new(0.0, 0.0),
        XY::new(1.0, 0.0),
        XY::new(2.0, 1.0),
        XY::new(1.0, 2.0),
        XY::new(0.0, 1.0),
        XY::new(0.0, 0.0),
    ];
    let cyclic =
        simplify_chain_guarded(6, |index| ring[index], true, &drop_all, &mut guard).unwrap();
    assert_eq!(cyclic.first(), cyclic.last());
    assert_eq!(cyclic.len(), 4);
}

#[test]
fn coverage_contact_guard_rejects_a_foreign_collinear_collapse() {
    let previous = XY::new(0.0, 0.0);
    let vertex = XY::new(1.0, 1.0);
    let next = XY::new(2.0, 0.0);
    let chain_segments = [
        Segment {
            start: previous,
            end: vertex,
        },
        Segment {
            start: vertex,
            end: next,
        },
    ];
    let segments = [chain_segments[0], chain_segments[1], Segment {
        start: previous,
        end: next,
    }];
    let mut guard = TopologyGuard::new(&segments, Vec::new());
    let mut chain_edges = chain_segments.map(crate::geometry::undirected_segment_edge_key);
    chain_edges.sort_unstable();
    assert!(!guard.try_remove(previous, vertex, next, &chain_edges));
}

#[rstest::rstest]
#[case::dp(crate::geometry::SimplifyMethod::Dp)]
#[case::vw(crate::geometry::SimplifyMethod::Vw)]
fn different_shared_chains_cannot_collapse_the_face_between_them(
    #[case] method: crate::geometry::SimplifyMethod,
) {
    use crate::geometry::{SourceArcContext, TopologyDomain, coverage_simplify_with_context};

    let rows = [
        "POLYGON((0 0,1 -0.1,2 0,1 0.1,0 0))",
        "POLYGON((0 0,1 0.1,2 0,3 0,3 2,-1 2,-1 0,0 0))",
        "POLYGON((0 0,-1 0,-1 -2,3 -2,3 0,2 0,1 -0.1,0 0))",
    ]
    .map(|wkt| crate::io::parse_wkt(wkt).unwrap());
    assert!(
        crate::geometry::coverage_is_valid_with_domain(&rows, TopologyDomain::Cartesian, None)
            .unwrap()
    );
    let output = coverage_simplify_with_context(
        &rows,
        1.0,
        method,
        false,
        &crate::crs::ResolvedMetric::COORDINATE,
        &SourceArcContext::new(TopologyDomain::Cartesian, None),
    )
    .unwrap();
    assert!(
        crate::geometry::coverage_is_valid_with_domain(&output, TopologyDomain::Cartesian, None)
            .unwrap()
    );
    assert!(output[0].area() > 0.0, "the lens retains an occupied face");
    assert!(
        output[0].area() < rows[0].area(),
        "rejecting the second collapse still permits a useful first shortcut"
    );
}

#[rstest::rstest]
#[case::conflicting_measures(100, None)]
#[case::agreeing_measures(20, Some(20.0))]
fn cartesian_ring_contacts_resolve_fields_in_the_original_recipient(
    #[case] hole_contact_m: u32,
    #[case] expected_m: Option<f64>,
) {
    use crate::geometry::{
        CoordinateAxes, Shape, SimplifyMethod, SourceArcContext, TopologyDomain,
        coverage_simplify_with_context,
    };
    let row=crate::io::parse_wkt(&format!(
        "POLYGON ZM((0 0 10 0,4 0 40 40,4 4 50 50,2 4.01 55 55,0 4 60 60,0 0 10 0),(2 0 100 {hole_contact_m},1 1 110 110,3 1 120 120,2 0 100 {hole_contact_m}))"),
    ).unwrap();
    assert!(
        crate::geometry::coverage_is_valid_with_domain(
            std::slice::from_ref(&row),
            TopologyDomain::Cartesian,
            None,
        )
        .unwrap()
    );
    let output = coverage_simplify_with_context(
        std::slice::from_ref(&row),
        0.05,
        SimplifyMethod::Dp,
        true,
        &crate::crs::ResolvedMetric::COORDINATE,
        &SourceArcContext::new(TopologyDomain::Cartesian, None),
    )
    .unwrap();
    assert_eq!(output.len(), 1);
    assert!(
        crate::geometry::coverage_is_valid_with_domain(&output, TopologyDomain::Cartesian, None)
            .unwrap()
    );
    assert_eq!(
        output[0].axes(),
        if expected_m.is_some() {
            CoordinateAxes::XYZM
        } else {
            CoordinateAxes::XYZ
        }
    );
    let Shape::Polygon(polygon) = &output[0] else {
        panic!("the recipient stays polygonal")
    };
    let shell = polygon.shell().unwrap();
    assert!(
        !shell
            .coords()
            .iter()
            .any(|p| matches!((p.x, p.y), (2.0, 4.01)))
    );
    assert_eq!(polygon.holes().len(), 1);
    let hole = polygon.holes().next().unwrap();
    // The shell can publish one straight edge through the junction without
    // a separate coordinate record. The hole has an actual corner there.
    let mut shell_points = shell.coords().iter();
    let mut reaches_contact = false;
    let mut previous = shell_points.next().unwrap();
    for point in shell_points {
        reaches_contact |= previous.y == 0.0
            && point.y == 0.0
            && previous.x.min(point.x) <= 2.0
            && previous.x.max(point.x) >= 2.0;
        previous = point;
    }
    assert!(reaches_contact, "the shell still passes through (2, 0)");
    let contact = hole
        .coords()
        .iter()
        .find(|point| matches!(point.x, 2.0) && point.y == 0.0)
        .expect("the hole retains its corner at the shell contact");
    // The shell contributes (Z=25, M=20) at its midpoint. The
    // separately stored hole vertex contributes Z=100 exactly once.
    assert_eq!(contact.z(), Some(62.5));
    assert_eq!(contact.m(), expected_m);
}

#[rstest::rstest]
#[case::dp(crate::geometry::SimplifyMethod::Dp)]
#[case::vw(crate::geometry::SimplifyMethod::Vw)]
fn cartesian_shared_sites_keep_each_rows_original_fields(
    #[case] method: crate::geometry::SimplifyMethod,
) {
    use crate::geometry::{
        Shape, SourceArcContext, TopologyDomain, coverage_simplify_with_context,
    };
    let rows=[
        "POLYGON ZM((0 0 11 1,1 0 22 2,1.05 0.5 33 3,1 1 44 4,0 1 55 5,0 0 11 1))",
        "POLYGON ZM((1 0 122 102,2 0 166 106,2 1 155 105,1 1 144 104,1.05 0.5 133 103,1 0 122 102))",
    ].map(|wkt|crate::io::parse_wkt(wkt).unwrap());
    let output = coverage_simplify_with_context(
        &rows,
        0.5,
        method,
        false,
        &crate::crs::ResolvedMetric::COORDINATE,
        &SourceArcContext::new(TopologyDomain::Cartesian, None),
    )
    .unwrap();
    for (row, shape) in output.iter().enumerate() {
        let Shape::Polygon(polygon) = shape else {
            panic!("a polygonal recipient remains")
        };
        for point in polygon.shell().unwrap().coords() {
            if row == 0 {
                assert!([11.0, 22.0, 44.0, 55.0].contains(&point.z().unwrap()));
                assert!([1.0, 2.0, 4.0, 5.0].contains(&point.m().unwrap()));
            } else {
                assert!([122.0, 166.0, 155.0, 144.0].contains(&point.z().unwrap()));
                assert!([102.0, 106.0, 105.0, 104.0].contains(&point.m().unwrap()));
            }
        }
    }
}
