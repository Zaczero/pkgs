//! A signed original root re-enters both rounded caps; an asymmetric lattice cannot sew both aliases.

use super::*;
use crate::geometry::Strictness;
use crate::geometry::relate::Loc;

const A: &str = "POLYGON((-150 77,-60 77,60 82,150 82,-150 77))";
const B: &str = "POLYGON((-135 79.5,-45 79.5,45 79.5,135 79.5,-135 79.5))";
const REV_A: &str = "POLYGON((-150 77,150 82,60 82,-60 77,-150 77))";
const REV_B: &str = "POLYGON((-135 79.5,135 79.5,45 79.5,-45 79.5,-135 79.5))";

#[rstest::rstest]
#[case::authored_positive(false)]
#[case::reversed_negative(true)]
fn original_alias_reenters_each_rounded_cap(#[case] reverse: bool) {
    let grid = ChartGridFixture::new("Chart moved periodic seam incidence");
    let unit = |shapes, op| ready(grid.run(shapes, op, 750_000).unwrap());
    let (a, b, root) = if reverse {
        (REV_B, REV_A, "POINT(-180 79.5)")
    } else {
        (A, B, "POINT(180 79.5)")
    };
    let left = parse(a);
    let right = parse(b);
    // The three source rows do not depend on the area operation below.
    let selected = unit(
        vec![parse(root), left.clone(), right.clone()],
        OverlayOp::Intersection,
    );
    let Shape::Point(p) = &selected else {
        panic!("expected the original seam root");
    };
    assert_eq!((p.x, p.y), (-180., 80.));
    let [inside, outside, boundary] = [Loc::Interior, Loc::Exterior, Loc::Boundary];
    let probes = [(-150., 78.), (150., 81.), (0., 85.), (0., 76.)];
    let intersection = OverlayOp::Intersection;
    let union = OverlayOp::Union;
    for (op, expected) in [
        (union, [inside, inside, inside, outside]),
        (intersection, [outside, outside, inside, outside]),
    ] {
        if !reverse {
            let oracle = overlay::overlay_all(
                &[left.clone(), right.clone()],
                grid.domain(),
                op,
                Strictness::Strict,
            )
            .unwrap();
            let locate = set_area_locations(&oracle);
            assert_eq!(locate(&probes), expected);
            assert_eq!(
                locate(&[(180., 79.5), (-180., 79.5), (0., 79.5)]),
                [boundary; 3]
            );
            assert_eq!(locate(&[(180., 80.)]), [inside]);
        }
        let shape = unit(vec![left.clone(), right.clone()], op);
        {
            let locate = set_area_locations(&shape);
            assert_eq!(locate(&probes), expected);
            assert_eq!(
                locate(&[(180., 80.), (-180., 80.), (0., 80.)]),
                [boundary; 3]
            );
        }
        let Shape::Polygon(poly) = &shape else {
            panic!("expected a cap across the signed seam");
        };
        let coords = poly.shell().unwrap().coords();
        assert_eq!(
            coords
                .points()
                .skip(1)
                .filter(|p| p.x.abs() == 180. && p.y == 80.)
                .count(),
            1
        );
        assert!(
            coords
                .points()
                .all(|p| p.x.fract() == 0. && p.y.fract() == 0.)
        );
        let reused = unit(vec![shape, selected.clone()], intersection);
        let Shape::Point(p) = reused else {
            panic!("expected seam point after re-ingress");
        };
        assert_eq!((p.x, p.y), (-180., 80.));
    }
}

#[test]
fn one_sided_longitude_lattice_cannot_represent_both_aliases() {
    let metric = crs84_metric();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(
        crate::geometry::TopologyDomain::Chart(metric.frame),
        Some(&access),
    );
    let mut work = GridWork::new("Chart moved periodic seam incidence", 750_000);
    let result = GeographicGrid {
        size: (7., 1.),
        origin: (-180., 0.),
        context: &context,
        work: &mut work,
    }
    .aggregate(&rows(vec![parse(A), parse(B)], &[]), OverlayOp::Union)
    .unwrap();
    // -180 is a literal on this longitude lattice, but +180 is not.
    assert!(matches!(result, GridOutcome::Unresolved(_)));
}

#[test]
fn interior_root_coincides_with_retained_transverse_crossing() {
    let grid = ChartGridFixture::new("Chart moved periodic seam incidence");
    // The scalar is originally interior to both caps. Its mandatory
    // image coincides with the separately retained transverse crossing.
    assert_eq!(
        ready(
            grid.run(
                vec![parse(A), parse(B), parse("POINT(-180 80)")],
                OverlayOp::Intersection,
                750_000
            )
            .unwrap()
        ),
        parse("POINT(-180 80)")
    );
}
