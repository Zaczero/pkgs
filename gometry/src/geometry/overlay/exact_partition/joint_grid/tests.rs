//! Planar grid overlay contracts: source visits, conflicts, and retained output.

use super::drawing::{ContactRejection, CutCause, authorize_drawn_contacts, link_key};
use super::rim_admission::ring_links_are_fixed;
use super::*;
use crate::geometry::numerics::product::exact_power_of_two;
use crate::geometry::types::CoordIter;
use crate::geometry::{HashMap, same_topological_coordinate};

#[test]
fn shared_lower_wall_places_singleton_before_open_mark() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let points = parse("MULTIPOINT ZM((2 2 30 14),(2.1 1.1 50 14))");
    let reversed_points = parse("MULTIPOINT ZM((2.1 1.1 50 14),(2 2 30 14))");
    let line = parse("LINESTRING ZM(0 3 10 14,3 0 10 14)");
    let reversed_line = parse("LINESTRING ZM(3 0 10 14,0 3 10 14)");
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let edge = Segment {
        start: XY::new(0., 3.),
        end: XY::new(3., 0.),
    };
    let (zero, one) = (ExactRational::zero(), ExactRational::one());
    let bounds = [&zero, &one];
    let [before, singleton, after] = [XY::new(1., 2.), XY::new(2., 2.), XY::new(2., 1.)];
    let fixed = |a, b| fixed_link(grid, edge, bounds, [a, b]).unwrap();
    let singleton_wall = grid
        .literal_interval(edge, bounds, singleton)
        .unwrap()
        .unwrap();
    let after_wall = grid.literal_interval(edge, bounds, after).unwrap().unwrap();
    assert_eq!(singleton_wall[0].value, after_wall[0].value);
    assert!(singleton_wall[0].closed && !after_wall[0].closed);
    // Skipping the singleton in the source upper-bound proof cannot
    // certify the diagonal chord that would precede the wrong order.
    assert!(fixed(before, singleton) && fixed(singleton, after));
    assert!(!fixed(before, after));
    let expected = parse("LINESTRING ZM(0 3 10 14,2 2 20 14,2 1 30 14,3 0 10 14)")
        .normalize()
        .unwrap();
    for (inputs, reversed) in [
        ([&line, &points], false),
        ([&reversed_points, &reversed_line], true),
    ] {
        let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
        let plan = Plan::build(&source, grid, OverlayOp::Union)
            .unwrap()
            .unwrap();
        assert_eq!(
            plan.atoms.len(),
            1,
            "neither original point touches the line"
        );
        let mut sites = [XY::new(0., 3.), singleton, after, XY::new(3., 0.)];
        if reversed {
            sites.reverse();
        }
        assert_eq!(
            plan.atoms[0]
                .knots
                .iter()
                .map(|k| k.site)
                .collect::<Vec<_>>(),
            sites
        );
        assert_eq!(
            overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap(),
            expected
        );
    }
}

#[test]
fn admitted_nested_word_rejects_its_rooted_fan_without_sticky_unknown() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let original = parse(
        "POLYGON((-0.125 0.0625,2.5625 1.125,2.5625 2.5625,-0.125 0.0625,2.2890625 0.8671875,2.0390625 0.8046875,-0.125 0.0625))",
    );
    let aside = parse("POINT(6 6)");
    // This retained member sorts before the interacting member, so the
    // two fan labels cannot accidentally refer to the first two pieces.
    let remote = parse("POLYGON((8 8,10 8,10 10,8 10,8 8))");
    let inputs = [&remote, &original, &aside];
    let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let mut plan = Plan::build(&source, grid, OverlayOp::Union)
        .unwrap()
        .unwrap();
    assert_eq!(plan.pieces().len(), 3);
    let [fan] = plan.layout.as_ref().unwrap().rooted_fans.as_slice() else {
        panic!("only the touching components have a qualified fan");
    };
    assert!(fan.pieces.iter().all(|&id| plan.pieces()[id].polygon == 1));
    assert!(plan.cleaned_ancestry().is_none());
    let a = XY::new(-0.125, 0.0625);
    for (other, site, num, den) in [
        (XY::new(2.5625, 1.125), XY::new(1., 0.), 1., 3.),
        (XY::new(2.5625, 2.5625), XY::new(0., 1.), 1., 5.),
        (XY::new(2.039_062_5, 0.804_687_5), XY::new(1., 1.), 2., 3.),
    ] {
        let atom = plan
            .atoms
            .iter_mut()
            .find(|s| s.carrier.start == a && s.carrier.end == other)
            .unwrap();
        let t = ExactRational::from_f64(num)
            .try_quotient(&ExactRational::from_f64(den))
            .unwrap();
        assert_eq!(grid.source_site(atom.carrier, &t, false).unwrap().0, site);
        let q = t
            .try_subtract(&atom.interval[0])
            .unwrap()
            .try_quotient(&atom.interval[1].try_subtract(&atom.interval[0]).unwrap())
            .unwrap();
        atom.knots.insert(1, Knot {
            site,
            clock: KnotClock::Fixed(q),
            source: KnotSource::Recovery,
        });
    }
    let mut words = ClockWord::new(&plan.atoms, &plan.critical).unwrap();
    let clocks = words.advance().unwrap().unwrap();
    assert!(matches!(
        plan.draw_with_clocks(
            &source,
            OverlayOp::Union,
            CoordinateAxes::XY,
            PieceReview::Conserved,
            clocks
        )
        .unwrap(),
        Err(DrawingConflict::OpposedFan)
    ));
    plan.assert_word_rejected_without_unknown(&source);
    // With no joint receipt the same admitted candidate remains unknown;
    // this is the staged behavior when an unrelated polygon disables fans.
    std::rc::Rc::get_mut(plan.layout.as_mut().unwrap())
        .unwrap()
        .rooted_fans
        .clear();
    assert!(matches!(
        plan.draw_with_clocks(
            &source,
            OverlayOp::Union,
            CoordinateAxes::XY,
            PieceReview::Conserved,
            clocks
        )
        .unwrap(),
        Err(DrawingConflict::Uncertified)
    ));
    let selected = overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XY)
        .unwrap()
        .unwrap();
    let separate = parse(
        "GEOMETRYCOLLECTION(POINT(6 6),MULTIPOLYGON(((0 0,1 0,2 1,0 0)),((0 0,1 1,2 1,3 1,3 3,0 1,0 0)),((8 8,10 8,10 10,8 10,8 8))))",
    );
    assert_eq!(selected.normalize().unwrap(), separate.normalize().unwrap());

    // Unlike the remote member, a coincident original root participates
    // in the local roster. The direct proof has no authority to match it.
    let coincident = parse("LINESTRING(-0.125 0.0625,2.5625 1.125)");
    let shared = ExactSourceInventory::from_shapes(&[&remote, &original, &coincident]).unwrap();
    let shared = Plan::build(&shared, grid, OverlayOp::Union)
        .unwrap()
        .unwrap();
    assert!(shared.layout.as_ref().unwrap().rooted_fans.is_empty());
}

#[test]
fn erased_common_interval_cut_keeps_its_opposed_sides() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let low = parse(
        "POLYGON ZM((0 -0.125 10 14,1 0.875 10 14,1 1.125 10 14,0 0.125 10 14,0 -0.125 10 14))",
    );
    let high = parse(
        "GEOMETRYCOLLECTION ZM(POLYGON ZM((0 0.125 30 14,1 1.125 30 14,1 1.25 30 14,0 0.25 30 14,0 0.125 30 14)),LINESTRING ZM(0.25 0.3125 70 14,0.25 0.4375 70 14))",
    );
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let union = parse("POLYGON ZM((0 0 20 14,1 0 10 14,1 1 20 14,0 1 30 14,0 0 20 14))")
        .normalize()
        .unwrap();
    let edge = parse("LINESTRING ZM(0 0 20 14,1 1 20 14)");
    let source = ExactSourceInventory::from_shapes(&[&low, &high]).unwrap();
    let mut plan = Plan::build(&source, grid, OverlayOp::Intersection)
        .unwrap()
        .unwrap();
    assert!(plan.cleaned_ancestry().is_some());
    // The lower outer edge and the common edge turn on opposite sides
    // of the diagonal, placing the upper polygon on the same side of
    // the common turn as the lower one. Exact original clocks authorize
    // both turns individually, but not that same-side attachment.
    for (start, site, clock) in [
        (XY::new(0., -0.125), XY::new(1., 0.), 0.5),
        (XY::new(0., 0.125), XY::new(0., 1.), 0.4375),
    ] {
        let atom = plan
            .atoms
            .iter_mut()
            .find(|atom| {
                atom.carrier.start == start && same_topological_coordinate(atom.carrier.end.x, 1.0)
            })
            .unwrap();
        let clock = ExactRational::from_f64(clock);
        assert_eq!(
            grid.source_site(atom.carrier, &clock, false).unwrap().0,
            site
        );
        let relative = clock
            .try_subtract(&atom.interval[0])
            .unwrap()
            .try_quotient(&atom.interval[1].try_subtract(&atom.interval[0]).unwrap())
            .unwrap();
        atom.knots.insert(1, Knot {
            site,
            clock: KnotClock::Fixed(relative),
            source: KnotSource::Recovery,
        });
    }
    let mut words = ClockWord::new(&plan.atoms, &plan.critical).unwrap();
    let clocks = words.advance().unwrap().unwrap();
    assert!(matches!(
        plan.draw_with_clocks(
            &source,
            OverlayOp::Intersection,
            CoordinateAxes::XYZM,
            PieceReview::Conserved,
            clocks
        )
        .unwrap(),
        Err(DrawingConflict::OpposedInterval)
    ));
    plan.assert_word_rejected_without_unknown(&source);

    for inputs in [[&low, &high], [&high, &low]] {
        let run = |op| {
            overlay(&inputs, grid, op, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap()
        };
        assert_eq!(run(OverlayOp::Union), union);
        assert_eq!(run(OverlayOp::Intersection), edge);
    }
}

#[test]
fn shared_middle_detour_preserves_opposed_original_sides() {
    let parse = |wkt: &str| crate::io::parse_wkt(wkt).unwrap();
    let low = parse(
        "POLYGON ZM((0 -0.125 10 14,1 0.875 10 14,1 1.125 10 14,0 0.125 10 14,0 -0.125 10 14))",
    );
    let high =
        parse("POLYGON ZM((0 0.125 30 14,1 1.125 30 14,1 1.25 30 14,0 0.25 30 14,0 0.125 30 14))");
    let line = parse("LINESTRING ZM(-1 1 50 14,2 1 50 14)");
    let mark = parse("POINT ZM(0 1 70 14)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let native_union = parse("POLYGON ZM((0 0 20 14,1 0 10 14,1 1 20 14,0 1 30 14,0 0 20 14))")
        .normalize()
        .unwrap();
    let native_intersection = parse("LINESTRING ZM(0 0 20 14,1 1 20 14)");
    // Marking W binds both upper carriers there, so their directed
    // difference vanishes. V is still independently owned by the lower
    // boundary and line. At W the donors are lower/line/point; at V two
    // distinct lower vertices vote together with the line.
    let w = (10.0 + 50.0 + 70.0) / 3.0;
    let v = (10.0 + 10.0 + 50.0) / 3.0;
    let marked_union = parse(&format!("GEOMETRYCOLLECTION ZM(MULTILINESTRING ZM((-1 1 50 14,0 1 {w} 14),(1 1 {v} 14,2 1 50 14)),POLYGON ZM((0 0 10 14,1 1 {v} 14,0 1 {w} 14,0 0 10 14)))")).normalize().unwrap();
    let run = |inputs: &[&Shape], op| {
        overlay(inputs, grid, op, CoordinateAxes::XYZM)
            .unwrap()
            .unwrap()
            .normalize()
            .unwrap()
    };
    let co_carrier = parse("LINESTRING ZM(0.125 0.25 50 14,0.875 1 50 14)");
    let cleaned_line = parse(
        "GEOMETRYCOLLECTION ZM(LINESTRING ZM(0.125 0.25 50 14,0.875 1 50 14),LINESTRING ZM(4 4 70 14,4.125 4 70 14))",
    );
    let cleaned_high = parse(
        "GEOMETRYCOLLECTION ZM(POLYGON ZM((0 0.125 30 14,1 1.125 30 14,1 1.25 30 14,0 0.25 30 14,0 0.125 30 14)),LINESTRING ZM(4 4 70 14,4.125 4 70 14))",
    );
    let co_union = parse("POLYGON ZM((0 0 26 14,1 0 10 14,1 1 26 14,0 1 30 14,0 0 26 14))")
        .normalize()
        .unwrap();
    let co_intersection = parse("LINESTRING ZM(0 0 26 14,1 1 26 14)");
    for [a, b] in [[&low, &cleaned_high], [&cleaned_high, &low]] {
        assert_eq!(run(&[a, b], OverlayOp::Union), native_union);
        assert_eq!(run(&[a, b], OverlayOp::Intersection), native_intersection);
    }
    for probe in [&co_carrier, &cleaned_line] {
        for inputs in [[&low, &high, probe], [probe, &high, &low]] {
            assert_eq!(run(&inputs, OverlayOp::Union), co_union);
            assert_eq!(run(&inputs, OverlayOp::Intersection), co_intersection);
        }
    }
    for (a, b) in [(&low, &high), (&high, &low)] {
        assert_eq!(run(&[a, b], OverlayOp::Union), native_union);
        assert_eq!(run(&[a, b], OverlayOp::Intersection), native_intersection);
        assert_eq!(run(&[a, b, &line, &mark], OverlayOp::Union), marked_union);
        assert!(run(&[a, b, &line, &mark], OverlayOp::Intersection).is_empty());
    }
}

#[test]
fn exhausted_inventory_preserves_an_independent_reciprocal_choice() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let a = parse("LINESTRING ZM(0.375 0 10 14,1 0.625 10 14)");
    let b = parse("LINESTRING ZM(0.375 0.0625 20 14,1 0.6875 20 14)");
    let donor = parse(
        "POLYGON ZM((-2 0 90 900,-1.75 0.125 90 900,-1 0.625 90 900,0 -1 90 900,-2 0 90 900,-2 2 90 900,0.375 2 90 900,0.375 0.125 90 900,1 0.75 90 900,0.375 0.125 90 900,0.375 2 90 900,-2 2 90 900,-2 0 90 900),(-2 0 90 900,-1.625 0 90 900,-1 0.625 90 900,0 -1 90 900,-2 0 90 900))",
    );
    let partly_cleaned = parse(
        "POLYGON ZM((-2 0 90 900,-1.75 0.125 90 900,-1 0.625 90 900,0 -1 90 900,-2 0 90 900,-2 2 90 900,0.375 2 90 900,0.375 0.125 90 900,1 0.75 90 900,0.375 0.125 90 900,0.375 2 90 900,-2 2 90 900,-2 0 90 900),(-2 0 90 900,-1.625 0 90 900,-1 0.625 90 900,0 -1 90 900,-2 0 90 900),(-1.5625 0.1875 80 800,-1.53125 0.1875 80 800,-1.5625 0.21875 80 800,-1.5625 0.1875 80 800))",
    );
    let mark = parse("POINT ZM(-1 0 30 16)");
    let left = parse(
        "POLYGON ZM((5 0 40 17,5.25 0.125 40 17,6 0.625 40 17,7 -1 40 17,5 0 40 17),(5 0 40 17,5.375 0 40 17,6 0.625 40 17,7 -1 40 17,5 0 40 17))",
    );
    let right = parse(
        "POLYGON ZM((8 -1 77 777,7.75 -1.125 77 777,7 -1.625 77 777,6 0 77 777,8 -1 77 777),(8 -1 77 777,7.625 -1 77 777,7 -1.625 77 777,6 0 77 777,8 -1 77 777))",
    );
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let run = |inputs: &[&Shape]| {
        overlay(inputs, grid, OverlayOp::Union, CoordinateAxes::XYZM)
            .unwrap()
            .unwrap()
            .normalize()
            .unwrap()
    };
    let expected = run(&[&a, &b, &mark, &left]);
    expected.assert_exact_ring_area(0.5);
    assert!(
        expected
            .any_point(|p| p.xy() == XY::new(6., 1.) && p.z() == Some(40.) && p.m() == Some(17.))
    );
    assert_eq!(run(&[&a, &b, &mark, &left, &right]), expected);
    assert_eq!(run(&[&a, &b, &donor, &mark, &left, &right]), expected);
    assert_eq!(
        run(&[&a, &b, &partly_cleaned, &mark, &left, &right]),
        expected
    );
}

#[test]
fn exact_retraced_shell_cannot_block_two_measured_roots() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let a = parse("LINESTRING ZM(0.375 0 10 14,1 0.625 10 14)");
    let b = parse("LINESTRING ZM(0.375 0.0625 20 14,1 0.6875 20 14)");
    let donor = parse(
        "POLYGON ZM((0.375 0.1875 90 900,0.375 0.125 90 900,1 0.75 90 900,0.375 0.125 90 900,0.375 0.1875 90 900))",
    );
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let union =
        |inputs: &[&Shape]| overlay(inputs, grid, OverlayOp::Union, CoordinateAxes::XYZM).unwrap();
    let expected = union(&[&a, &b]).unwrap().normalize().unwrap();
    let selected = union(&[&a, &b, &donor])
        .expect("exact opposite original currents cannot block a native result");
    assert_eq!(selected.normalize().unwrap(), expected);
    assert!(
        selected
            .any_point(|p| p.xy() == XY::new(0., 0.) && p.z() == Some(15.) && p.m() == Some(14.))
    );
    assert!(!selected.any_point(|p| p.z() == Some(90.) || p.m() == Some(900.)));
}

#[test]
fn partly_cleaned_zero_supplier_readmits_measured_survivors() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let a = parse("LINESTRING ZM(0.375 0 10 14,1 0.625 10 14)");
    let b = parse("LINESTRING ZM(0.375 0.0625 20 14,1 0.6875 20 14)");
    let donor = parse(
        "POLYGON ZM((-2 0 90 900,-1.75 0.125 90 900,-1 0.625 90 900,0 -1 90 900,-2 0 90 900,-2 2 90 900,0.375 2 90 900,0.375 0.125 90 900,1 0.75 90 900,0.375 0.125 90 900,0.375 2 90 900,-2 2 90 900,-2 0 90 900),(-2 0 90 900,-1.625 0 90 900,-1 0.625 90 900,0 -1 90 900,-2 0 90 900),(-1.5625 0.1875 80 800,-1.53125 0.1875 80 800,-1.5625 0.21875 80 800,-1.5625 0.1875 80 800))",
    );
    let mark = parse("POINT ZM(-1 0 30 16)");
    // Independent nonzero survivor disjoint from the donor and contested lines.
    let square = parse("POLYGON ZM((4 4 40 17,6 4 40 17,6 6 40 17,4 6 40 17,4 4 40 17))");
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let run =
        |inputs: &[&Shape]| overlay(inputs, grid, OverlayOp::Union, CoordinateAxes::XYZM).unwrap();
    let expected = run(&[&a, &b, &mark, &square]).unwrap().normalize().unwrap();
    let candidate = run(&[&a, &b, &donor, &mark, &square]);
    assert!(candidate.is_ok(), "{candidate:?}");
    let selected = candidate.unwrap().normalize().unwrap();
    assert_eq!(selected, expected);
    assert!(
        selected
            .any_point(|p| p.xy() == XY::new(4., 4.) && p.z() == Some(40.) && p.m() == Some(17.))
    );
    assert!(!selected.any_point(|p| p.z() == Some(90.) || p.m() == Some(900.)));
}

#[test]
fn zero_supplier_readmission_keeps_a_wire_through_a_generated_cut() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let a = parse("LINESTRING ZM(0.375 0 10 14,1 0.625 10 14)");
    let b = parse("LINESTRING ZM(0.375 0.0625 20 14,1 0.6875 20 14)");
    let donor = parse(
        "POLYGON ZM((-2 0 90 900,-1.75 0.125 90 900,-1 0.625 90 900,0 -1 90 900,-2 0 90 900,-2 2 90 900,0.375 2 90 900,0.375 0.125 90 900,1 0.75 90 900,0.375 0.125 90 900,0.375 2 90 900,-2 2 90 900,-2 0 90 900),(-2 0 90 900,-1.625 0 90 900,-1 0.625 90 900,0 -1 90 900,-2 0 90 900))",
    );
    let mark = parse("POINT ZM(-1 0 30 16)");
    // Starts strictly inside the lens and crosses its upper boundary at
    // (-3/2, 7/24), clock 1/12. The split is not an authored donor vertex.
    let wire = parse("LINESTRING ZM(-1.5 0.25 60 14,-1.5 0.75 60 14)");
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let run =
        |inputs: &[&Shape]| overlay(inputs, grid, OverlayOp::Union, CoordinateAxes::XYZM).unwrap();
    let expected = run(&[&a, &b, &mark, &wire]).unwrap().normalize().unwrap();
    let candidate = run(&[&a, &b, &donor, &mark, &wire]);
    assert!(candidate.is_ok(), "{candidate:?}");
    let selected = candidate.unwrap().normalize().unwrap();
    assert_eq!(selected, expected);
    for y in [0., 1.] {
        assert!(
            selected.any_point(|p| p.xy() == XY::new(-2., y)
                && p.z() == Some(60.)
                && p.m() == Some(14.))
        );
    }
    assert!(!selected.any_point(|p| p.z() == Some(90.) || p.m() == Some(900.)));
}

#[test]
fn reduced_profile_rebinds_a_live_wire_across_an_erased_original_cut() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let a = parse("LINESTRING ZM(0.375 0 10 14,1 0.625 10 14)");
    let b = parse("LINESTRING ZM(0.375 0.0625 20 14,1 0.6875 20 14)");
    let donor = parse(
        "POLYGON ZM((-2 0 90 900,-1.75 0.125 90 900,-1 0.625 90 900,0 -1 90 900,-2 0 90 900,-2 2 90 900,0.375 2 90 900,0.375 0.125 90 900,1 0.75 90 900,0.375 0.125 90 900,0.375 2 90 900,-2 2 90 900,-2 0 90 900),(-2 0 90 900,-1.625 0 90 900,-1 0.625 90 900,0 -1 90 900,-2 0 90 900))",
    );
    let mark = parse("POINT ZM(-1 0 30 16)");
    // This independent source point occupies the donor's other lens
    // vertex. The donor-only fan disappears, not the point or its vote.
    let pinned = parse("POINT ZM(-1 0.625 70 18)");
    let area = parse("POLYGON ZM((4 4 40 17,6 4 40 17,6 6 40 17,4 6 40 17,4 4 40 17))");
    // The first endpoint is strictly inside the donor lens; this wire
    // exits exactly at the donor's stored (-7/4, 1/8) vertex, at clock 1/11.
    // The authored point preserves that exact clock after the donor withdraws.
    let wire = parse("LINESTRING ZM(-1.75 0.0625 60 14,-1.75 0.75 60 14)");
    let attached = parse("POINT ZM(-1.75 0.125 30 14)");
    let nearby = parse("POINT ZM(-1.734375 0.125 30 14)");
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let union = |inputs: &[&Shape]| {
        overlay(inputs, grid, OverlayOp::Union, CoordinateAxes::XYZM)
            .unwrap()
            .unwrap()
            .normalize()
            .unwrap()
    };
    let expected = union(&[&a, &b, &mark, &pinned, &area, &wire, &attached]);
    HOST_BOUND_READMISSIONS.set(0);
    let selected = union(&[&a, &b, &donor, &mark, &pinned, &area, &wire, &attached]);
    assert_eq!(selected, expected);
    assert!(
        HOST_BOUND_READMISSIONS.get() > 0,
        "the carried hosts must settle the actual profile without a second proof partition"
    );
    // At the authored contact, Z averages the two independent votes and
    // both votes agree on M14.
    assert!(
        selected
            .any_point(|p| p.xy() == XY::new(-2., 0.) && p.z() == Some(45.) && p.m() == Some(14.))
    );
    assert!(
        selected
            .any_point(|p| p.xy() == XY::new(-2., 1.) && p.z() == Some(60.) && p.m() == Some(14.))
    );
    assert!(
        selected
            .any_point(|p| p.xy() == XY::new(4., 4.) && p.z() == Some(40.) && p.m() == Some(17.))
    );
    assert!(
        selected
            .any_point(|p| p.xy() == XY::new(-1., 1.) && p.z() == Some(70.) && p.m() == Some(18.))
    );
    // Same literal, but the nearby point was not incident to the wire
    // at source. Its new native contact is outside this direct binding.
    HOST_BOUND_READMISSIONS.set(0);
    assert_eq!(
        union(&[&a, &b, &donor, &mark, &pinned, &area, &wire, &nearby]),
        expected
    );
    assert_eq!(HOST_BOUND_READMISSIONS.get(), 0);
    assert!(!selected.any_point(|p| p.z() == Some(90.) || p.m() == Some(900.)));
}

#[test]
fn exhausted_inventory_readmits_an_independently_zero_supplier() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let a = parse("LINESTRING ZM(0.375 0 10 14,1 0.625 10 14)");
    let b = parse("LINESTRING ZM(0.375 0.0625 20 14,1 0.6875 20 14)");
    let donor = parse(
        "POLYGON ZM((-2 0 90 900,-1.75 0.125 90 900,-1 0.625 90 900,0 -1 90 900,-2 0 90 900,-2 2 90 900,0.375 2 90 900,0.375 0.125 90 900,1 0.75 90 900,0.375 0.125 90 900,0.375 2 90 900,-2 2 90 900,-2 0 90 900),(-2 0 90 900,-1.625 0 90 900,-1 0.625 90 900,0 -1 90 900,-2 0 90 900))",
    );
    let mark = parse("POINT ZM(-1 0 30 16)");
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let inputs = [&a, &b, &donor, &mark];
    let controls = [&a, &b, &mark];
    let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
    let mut plan = Plan::build(&source, grid, OverlayOp::Union)
        .unwrap()
        .unwrap();
    assert_eq!(plan.active_rings, [true, true]);
    assert_eq!(plan.pieces().len(), 1);
    let piece = &plan.pieces()[0];
    let original = plan.phase.original().unwrap();
    assert!(
        original
            .excludes_label(
                &source,
                grid,
                0,
                piece,
                &plan.authored_mark_sites(&source, piece.polygon).unwrap()
            )
            .unwrap()
    );
    let Err(DrawingConflict::UnbackedRun(work)) = plan
        .draw(&source, OverlayOp::Union, CoordinateAxes::XYZM)
        .unwrap()
    else {
        panic!("the first native word must identify the contested intervals");
    };
    assert!(
        plan.departure_shortage(&source, &work)
            .unwrap()
            .is_some_and(|(_, fixed)| !fixed)
    );
    INITIAL_WORD_ASSESSMENTS.set(0);
    assert!(matches!(
        plan.finite_words(
            &source,
            OverlayOp::Union,
            CoordinateAxes::XYZM,
            &[],
            &mut |_| Ok(None)
        )
        .unwrap(),
        Err(finite_word::InventoryFailure::NoWord(_))
    ));
    let prior_visits = INITIAL_WORD_ASSESSMENTS.get();
    assert!(prior_visits > 1);
    let expected = overlay(&controls, grid, OverlayOp::Union, CoordinateAxes::XYZM)
        .unwrap()
        .unwrap()
        .normalize()
        .unwrap();
    let Shape::GeometryCollection(parts) = &expected else {
        panic!("the point and line cycle must both survive");
    };
    assert_eq!(parts.iter().count(), 2);
    assert!(parts.iter().any(|part| *part == mark));
    let mut edges = std::collections::BTreeSet::new();
    let mut check_line = |points: CoordIter<'_>| {
        let mut previous = None;
        for p in points {
            let site = match (p.x, p.y) {
                (0., 0.) => 0,
                (1., 0.) => 1,
                (1., 1.) => 2,
                _ => panic!("unexpected line station: {p:?}"),
            };
            assert_eq!(p.m(), Some(14.));
            if site == 1 {
                // Only the turning line visits U; its own constant Z wins.
                assert!(matches!(p.z(), Some(10. | 20.)));
            } else {
                assert_eq!(p.z(), Some(15.));
            }
            if let Some(prior) = previous.replace(site) {
                assert!(edges.insert((site.min(prior), site.max(prior))));
            }
        }
    };
    for part in parts {
        match part {
            Shape::Point(_) => {},
            Shape::LineString(line) => check_line(line.points()),
            Shape::MultiLineString(lines) => {
                for line in lines.iter() {
                    check_line(line.points());
                }
            },
            Shape::MultiPoint(_)
            | Shape::Polygon(_)
            | Shape::MultiPolygon(_)
            | Shape::GeometryCollection(_)
            | Shape::Empty(..) => panic!("an exhausted polygon must not supply output support"),
            Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
        }
    }
    assert_eq!(edges, [(0, 1), (0, 2), (1, 2)].into_iter().collect());
    INITIAL_WORD_ASSESSMENTS.set(0);
    assert_eq!(
        overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XYZM)
            .unwrap()
            .unwrap()
            .normalize()
            .unwrap(),
        expected
    );
    assert_eq!(
        INITIAL_WORD_ASSESSMENTS.get(),
        0,
        "excluded original inventory must not enumerate optional words (formerly {prior_visits})"
    );
}

#[test]
fn finite_line_words_match_independent_three_site_oracle() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let originals = [
        parse("LINESTRING Z(0.375 0 10,1 0.625 10)"),
        parse("LINESTRING Z(0.375 0.0625 20,1 0.6875 20)"),
        parse("LINESTRING Z(0.375 0.125 30,1 0.75 30)"),
    ];
    let reversed = parse("LINESTRING Z(1 0.625 10,0.375 0 10)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    // Multiply the input by 16: x crosses its only wall at 2/10,
    // y crosses its only wall at (8-j)/10. Thus every independent
    // source offers exactly A=(0,0), U=(1,0), B=(1,1), in that order.
    for j in 0..3 {
        assert!(0 < 2 && 2 < 8 - j && 8 - j < 10);
    }
    let count = |n: usize| {
        (0..1_usize << n)
            .filter(|mask| {
                let turned = mask.count_ones() as usize;
                // Two direct chords would share an independently unsupported
                // segment (all visit U off chord). Two turns would invent the
                // optional shared U. There are no other candidate segments.
                turned <= 1 && n - turned <= 1
            })
            .count()
    };
    assert_eq!((count(2), count(3)), (2, 0));
    let ends = parse("MULTIPOINT Z((0 0 15),(1 1 15))")
        .normalize()
        .unwrap();
    for a in [&originals[0], &reversed] {
        for pair in [[a, &originals[1]], [&originals[1], a]] {
            let source = ExactSourceInventory::from_shapes(&pair).unwrap();
            let mut plan = Plan::build(&source, grid, OverlayOp::Intersection)
                .unwrap()
                .unwrap();
            assert!(matches!(
                plan.draw(&source, OverlayOp::Intersection, CoordinateAxes::XYZ)
                    .unwrap(),
                Err(DrawingConflict::UnbackedRun(_))
            ));
            // Exercise the finite owner itself, as this pair may be
            // resolved by the faster chord-focused accelerator.
            assert_eq!(
                plan.finite_words(
                    &source,
                    OverlayOp::Intersection,
                    CoordinateAxes::XYZ,
                    &plan.confined_ports(&source).unwrap(),
                    &mut |_| Ok(None)
                )
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap(),
                ends
            );
        }
        for triple in [[a, &originals[1], &originals[2]], [
            &originals[2],
            a,
            &originals[1],
        ]] {
            assert!(matches!(
                overlay(&triple, grid, OverlayOp::Union, CoordinateAxes::XYZ).unwrap(),
                Err(Unresolved::Incompatible)
            ));
        }
    }
}

#[test]
fn noncentral_grid_crossing_uses_original_edge_fields() {
    let a = crate::io::parse_wkt("LINESTRING ZM(0 0 0 0,8 4 80 80)").unwrap();
    let b = crate::io::parse_wkt("LINESTRING(3 -3,3 7)").unwrap();
    // The drawn point (3,2) would project back onto A at t=0.4 (Z/M=32),
    // but the original crossing (3,1.5) derives exact t=3/8 (Z/M=30).
    let result = overlay(
        &[&a, &b],
        PlanarGrid::new((1.0, 1.0), (0.0, 0.0)),
        OverlayOp::Intersection,
        CoordinateAxes::XYZM,
    )
    .unwrap()
    .unwrap();
    let Shape::Point(point) = result else {
        panic!("expected grid crossing, got {result:?}")
    };
    assert_eq!([point.x, point.y], [3.0, 2.0]);
    assert_eq!((point.z(), point.m()), (Some(30.0), Some(30.0)));
}

#[test]
fn common_optional_visit_is_not_a_source_contact() {
    let a = crate::io::parse_wkt("LINESTRING(0 0.3,8 1.3)").unwrap();
    let b = crate::io::parse_wkt("LINESTRING(0 0.7,8 1.7)").unwrap();
    let source = ExactSourceInventory::from_shapes(&[a, b]).unwrap();
    // Affine carriers share an X interval, with B strictly above A at
    // both ends. The common rounded station is not an original contact.
    let [a, b] = source.source_segments.as_slice() else {
        panic!("expected two sources");
    };
    assert!(b.start.y > a.start.y && b.end.y > a.end.y);
    let routes = source
        .source_segments
        .iter()
        .copied()
        .map(|edge| {
            [0.0, 0.5, 1.0]
                .map(|t| {
                    Visit::on_source(
                        edge,
                        ExactRational::from_f64(t),
                        PlanarGrid::new((1.0, 1.0), (0.0, 0.0)),
                    )
                    .unwrap()
                })
                .into_iter()
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert!(
        routes.iter().all(
            |word| matches!(word.as_slice(), [_, visit, ..] if visit.site == XY::new(4.0, 1.0))
        )
    );
    select_routed::<crate::crs::GeodesicMetric>(
        &source,
        &routes,
        &[],
        OverlayOp::Intersection,
        CoordinateAxes::XY,
        &[],
        &[],
        &SourceArcContext::cartesian(),
        Some(|_, _| Ok(false)),
        |_, _, _, _| Ok(None),
    )
    .unwrap()
    .unwrap_err();
}

#[test]
fn indexed_mark_binds_foreign_cell_without_an_original_intersection() {
    let a = crate::io::parse_wkt("LINESTRING ZM(0 0 0 0,8 4 80 80)").unwrap();
    let b = crate::io::parse_wkt("POINT(3 2)").unwrap();
    let inputs = [&a, &b];
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
    let plan = Plan::build(&source, grid, OverlayOp::Intersection)
        .unwrap()
        .unwrap();
    assert_eq!(plan.atoms.len(), 1);
    assert!(matches!(
        plan.atoms[0].knots[1].source,
        KnotSource::ForeignMark
    ));
    let result = overlay(&inputs, grid, OverlayOp::Intersection, CoordinateAxes::XYZM)
        .unwrap()
        .unwrap();
    let Shape::Point(point) = result else {
        panic!("expected selected mark, got {result:?}")
    };
    assert_eq!(point.xy(), XY::new(3.0, 2.0));
    // Source contact interval is (3/8,7/16), with midpoint 13/32.
    // Neither the original crossing's clock (3/8), nor drawn projection (2/5).
    assert_eq!((point.z(), point.m()), (Some(32.5), Some(32.5)));
}

#[test]
fn overlap_routes_one_atom_and_retains_reverse_participant() {
    let a = crate::io::parse_wkt("LINESTRING ZM(0 0 0 0,8 4 80 80)").unwrap();
    let reversed = crate::io::parse_wkt("LINESTRING ZM(8 4 80 80,0 0 0 0)").unwrap();
    let b = crate::io::parse_wkt("LINESTRING(6 3,2 1)").unwrap();
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let select = |inputs: &[&Shape], opposed_directions| {
        let source = ExactSourceInventory::from_shapes(inputs).unwrap();
        let plan = Plan::build(&source, grid, OverlayOp::Intersection)
            .unwrap()
            .unwrap();
        let mut directions = [false; 2];
        let mut saw_split_root = false;
        for word in &plan.words {
            if let LineWord::Spans(uses) = word {
                if let [first, overlap, last] = uses.as_slice() {
                    saw_split_root = true;
                    let [start, entry] = first.root_limits();
                    let [low, high] = overlap.root_limits();
                    let [exit, end] = last.root_limits();
                    assert!(start.is_zero() && end.is_one());
                    assert_eq!([entry, exit], [low, high]);
                    assert_eq!(low, &ExactRational::from_f64(0.25));
                    assert_eq!(high, &ExactRational::from_f64(0.75));
                }
                for use_ in uses {
                    let limits = use_.root_limits();
                    assert_eq!(limits, ordered(&use_.atom_clocks).unwrap());
                    let [first, last] = limits.map(|clock| use_.atom_fraction(clock).unwrap());
                    assert_eq!(first.is_one(), use_.reverse);
                    assert_eq!(last.is_zero(), use_.reverse);
                    directions[usize::from(use_.reverse)] = true;
                }
            }
        }
        assert!(saw_split_root);
        if opposed_directions {
            assert_eq!(directions, [true, true]);
        }
        overlay(inputs, grid, OverlayOp::Intersection, CoordinateAxes::XYZM)
            .unwrap()
            .unwrap()
            .normalize()
            .unwrap()
    };
    let result = select(&[&a, &b], true);
    assert_eq!(select(&[&b, &a], true), result);
    assert_eq!(select(&[&reversed, &b], false), result);
    assert_eq!(
        result,
        crate::io::parse_wkt("LINESTRING ZM(2 1 20 20,6 3 60 60)").unwrap()
    );
}

#[test]
fn sparse_source_spans_do_not_walk_the_lattice() {
    let a = crate::io::parse_wkt("LINESTRING(0 0,1 0)").unwrap();
    let grid = PlanarGrid::new((exact_power_of_two(-40), 1.0), (0.0, 0.0));
    let source = ExactSourceInventory::from_shapes(&[&a]).unwrap();
    let plan = Plan::build(&source, grid, OverlayOp::Union)
        .unwrap()
        .unwrap();
    assert_eq!(plan.atoms.len(), 1);
    assert_eq!(plan.atoms[0].knots.len(), 2);
    assert_eq!(
        overlay(&[&a], grid, OverlayOp::Union, CoordinateAxes::XY)
            .unwrap()
            .unwrap(),
        a
    );
}

#[test]
fn forced_shared_run_keeps_both_original_field_contributors() {
    let shape = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let a = shape("LINESTRING ZM(0 -0.2 0 4,1 -0.2 10 8)");
    let b = shape("LINESTRING ZM(0 0.2 20 4,1 0.2 30 8)");
    let ar = shape("LINESTRING ZM(1 -0.2 10 8,0 -0.2 0 4)");
    let br = shape("LINESTRING ZM(1 0.2 30 8,0 0.2 20 4)");
    let disagree = shape("LINESTRING ZM(0 0.2 20 6,1 0.2 30 9)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let select = |inputs: &[&Shape]| {
        overlay(inputs, grid, OverlayOp::Intersection, CoordinateAxes::XYZM)
            .unwrap()
            .unwrap()
            .normalize()
            .unwrap()
    };
    let expected = shape("LINESTRING ZM(0 0 10 4,1 0 20 8)");
    for pair in [[&a, &b], [&b, &a], [&ar, &br], [&br, &a], [&b, &ar]] {
        assert!(
            pair[0]
                .intersection(pair[1], crate::geometry::Strictness::Lenient)
                .unwrap()
                .is_empty()
        );
        assert_eq!(select(&pair), expected);
    }
    assert_eq!(
        select(&[&a, &disagree]),
        shape("LINESTRING Z(0 0 10,1 0 20)")
    );
}

#[test]
fn two_matching_endpoint_marks_do_not_authorize_incidental_chord_overlap() {
    let a = crate::io::parse_wkt("LINESTRING(0 0,1 1)").unwrap();
    let b = crate::io::parse_wkt("LINESTRING(0.4 0,1 0.6)").unwrap();
    let inputs = [&a, &b];
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
    let plan = Plan::build(&source, grid, OverlayOp::Intersection)
        .unwrap()
        .unwrap();
    let link = Segment {
        start: XY::new(0.0, 0.0),
        end: XY::new(1.0, 1.0),
    };
    assert_eq!(plan.atoms.len(), 2);
    assert!(plan.atoms.iter().all(|atom| atom.knots.len() == 2));
    assert_ne!(
        plan.forces_link(0, link, &[ExactRational::zero(), ExactRational::one()])
            .unwrap(),
        plan.forces_link(1, link, &[ExactRational::zero(), ExactRational::one()])
            .unwrap()
    );
    // The second source can also visit (1,0) at its midpoint. The matching
    // endpoint marks are legitimate, but their chord overlap is not forced.
    assert_eq!(
        Visit::on_source(
            *source.source_segment_at(1),
            ExactRational::from_f64(0.5),
            grid
        )
        .unwrap()
        .site,
        XY::new(1.0, 0.0)
    );
    // The shared chord isn't independently supported. The operation
    // discovers the third site and retains both marked point contacts.
    let expected = crate::io::parse_wkt("MULTIPOINT((0 0),(1 1))").unwrap();
    for pair in [inputs, [&b, &a]] {
        assert_eq!(
            overlay(&pair, grid, OverlayOp::Intersection, CoordinateAxes::XY)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap(),
            expected
        );
    }
}

#[test]
fn tip_recovery_does_not_subdivide_a_remote_axial_wall() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let tip = parse("POLYGON((1 3,3 1,1 2,1 3))");
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    // Both crossings round to (2,2). An optional (2,1) would hit
    // the wall without a shared mark. The other route passes through
    // (3,2) at the exact half-cell corner. A real mark at (2,1)
    // instead authorizes contact and must keep the opposite triangle.
    for (bottom, expected) in [
        (-8, "POLYGON((2 2,3 1,3 2,2 2))"),
        (1, "POLYGON((2 1,3 1,2 2,2 1))"),
    ] {
        let wall = crate::io::parse_wkt(&format!(
            "POLYGON((2 {bottom},4 {bottom},4 4,2 4,2 {bottom}))"
        ))
        .unwrap();
        let expected = parse(expected).normalize().unwrap();
        for pair in [[&wall, &tip], [&tip, &wall]] {
            LITERAL_STEPS.with(|n| n.set(0));
            let result = overlay(&pair, grid, OverlayOp::Intersection, CoordinateAxes::XY)
                .unwrap()
                .unwrap();
            let steps = LITERAL_STEPS.with(std::cell::Cell::get);
            assert!(steps < 32, "walked the unrelated wall: {steps} steps");
            assert_eq!(result.normalize().unwrap(), expected);
        }
    }
}

#[test]
fn forced_tip_turn_shares_the_wall_and_preserves_both_lobes() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let inside = parse("POLYGON((1 1,2 1,2 2,1 1))").normalize().unwrap();
    let outside = parse("POLYGON((2 2,3 2,3 3,2 2))").normalize().unwrap();
    // Unlike the falling tip, the diagonal here has no intermediate
    // literal. The other arm can turn only at (2,1), on the wall.
    for (tip, wall, area) in [
        (
            "POLYGON((3 3,1 1,3 2,3 3))",
            "POLYGON((2 0,0 0,0 4,2 4,2 0))",
            8.,
        ),
        (
            "POLYGON((3 3,3 2,1 1,3 3))",
            "POLYGON((2 -8,2 4,0 4,0 -8,2 -8))",
            24.,
        ),
    ] {
        let (tip, wall) = (parse(tip), parse(wall));
        let run = |pair: [&Shape; 2], op| {
            LITERAL_STEPS.with(|n| n.set(0));
            let result = overlay(&pair, grid, op, CoordinateAxes::XY)
                .unwrap()
                .unwrap();
            assert!(LITERAL_STEPS.with(std::cell::Cell::get) < 32);
            result.normalize().unwrap()
        };
        for pair in [[&tip, &wall], [&wall, &tip]] {
            assert_eq!(run(pair, OverlayOp::Intersection), inside);
            assert!(same_topological_coordinate(
                run(pair, OverlayOp::Union).area(),
                area + 0.5
            ));
            assert!(same_topological_coordinate(
                run(pair, OverlayOp::SymmetricDifference).area(),
                area
            ));
        }
        assert_eq!(run([&tip, &wall], OverlayOp::Difference), outside);
        assert!(same_topological_coordinate(
            run([&wall, &tip], OverlayOp::Difference).area(),
            area - 0.5
        ));
    }
}

#[test]
fn separate_tip_turns_keep_distinct_wall_contacts() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let tips = parse("MULTIPOLYGON(((3 3,1 1,3 2,3 3)),((3 7,1 5,3 6,3 7)))");
    let wall = parse("LINESTRING(2 0,2 8)");
    let expected = parse("MULTILINESTRING((2 1,2 2),(2 5,2 6))")
        .normalize()
        .unwrap();
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    for pair in [[&tips, &wall], [&wall, &tips]] {
        let result = overlay(&pair, grid, OverlayOp::Intersection, CoordinateAxes::XY)
            .unwrap()
            .unwrap();
        assert_eq!(result.normalize().unwrap(), expected);
    }
}

#[test]
fn private_and_paired_tip_turns_compose() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let wall = parse("LINESTRING(2 -4,2 8)");
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    for (tips, expected) in [
        (
            "MULTIPOLYGON(((3 3,1 1,3 2,3 3)),((1 7,3 5,1 6,1 7)))",
            "GEOMETRYCOLLECTION(LINESTRING(2 1,2 2),POINT(2 6))",
        ),
        (
            "MULTIPOLYGON(((3 3,1 1,3 2,3 3)),((3 -3,1 -1,3 -2,3 -3)))",
            "MULTILINESTRING((2 -2,2 -1),(2 1,2 2))",
        ),
    ] {
        let tips = parse(tips);
        for pair in [[&tips, &wall], [&wall, &tips]] {
            let result = overlay(&pair, grid, OverlayOp::Intersection, CoordinateAxes::XY)
                .unwrap()
                .unwrap();
            assert_eq!(
                result.normalize().unwrap(),
                parse(expected).normalize().unwrap()
            );
        }
    }
}

#[test]
fn private_cut_rolls_back_the_later_paired_turn() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    // The failed left detour reaches the wall. The other unbacked run
    // is processed before that cut, so backing up must undo both visits.
    let tips = parse("MULTIPOLYGON(((3 1,1 3,2 1,3 1)),((7 3,5 1,6 3,7 3)))");
    let wall = parse("LINESTRING(-4 2,8 2)");
    let expected = parse("GEOMETRYCOLLECTION(POINT(2 2),LINESTRING(5 2,6 2))")
        .normalize()
        .unwrap();
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    INITIAL_WORD_ASSESSMENTS.set(0);
    for pair in [[&tips, &wall], [&wall, &tips]] {
        let result = overlay(&pair, grid, OverlayOp::Intersection, CoordinateAxes::XY)
            .unwrap()
            .unwrap();
        assert_eq!(result.normalize().unwrap(), expected);
        assert_eq!(INITIAL_WORD_ASSESSMENTS.get(), 0);
    }
}

#[test]
fn forced_tip_turn_uses_both_original_clocks() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    // At (2,1) the shallow arm contributes Z=6 at t=3/8, not 8 at
    // the crossing. The line contributes Z=16 at its own inverse visit.
    let expected = parse("LINESTRING ZM(2 1 11 5,2 2 12 5)")
        .normalize()
        .unwrap();
    for tip in [
        parse("POLYGON ZM((3 3 16 5,1 1 0 5,3 2 16 5,3 3 16 5))"),
        parse("POLYGON ZM((3 3 16 5,3 2 16 5,1 1 0 5,3 3 16 5))"),
    ] {
        let wall = parse("LINESTRING ZM(2 0 12 5,2 4 28 5)");
        for pair in [[&tip, &wall], [&wall, &tip]] {
            let shape = overlay(&pair, grid, OverlayOp::Intersection, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap();
            assert_eq!(shape.normalize().unwrap(), expected);
        }
    }
}

#[test]
fn extra_uses_of_a_tip_arm_do_not_add_another_route() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let tip = parse("POLYGON((3 3,2 2,1 1,2 1.5,3 2,3 3))");
    let expected = parse("LINESTRING(1 1,2 2,2 1)").normalize().unwrap();
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    for wall in [
        parse("MULTILINESTRING((2 0,2 2),(1 1,2 2))"),
        parse("GEOMETRYCOLLECTION(POLYGON((1 1,2 2,1 2,1 1)),LINESTRING(2 0,2 2))"),
    ] {
        for pair in [[&tip, &wall], [&wall, &tip]] {
            let result = overlay(&pair, grid, OverlayOp::Intersection, CoordinateAxes::XY)
                .unwrap()
                .unwrap();
            assert_eq!(result.normalize().unwrap(), expected);
        }
    }
}

#[test]
fn rounded_wall_endpoint_is_not_an_original_tip_crossing() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let tip = parse("POLYGON((3 3,2 2,1 1,2 1.5,3 2,3 3))");
    // The line stops below the shallow arm but also rounds to (2,2).
    let wall = parse("LINESTRING(2.375 0,2.375 1.625)");
    let source = ExactSourceInventory::from_shapes(&[&tip, &wall]).unwrap();
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let op = OverlayOp::Intersection;
    let plan = Plan::build(&source, grid, op).unwrap().unwrap();
    let Err(DrawingConflict::UnbackedRun(work)) =
        plan.draw(&source, op, CoordinateAxes::XY).unwrap()
    else {
        panic!("the two arms must retract onto the same chord");
    };
    assert!(plan.forced_tip_detour(&source, &work).unwrap().is_none());
}

#[test]
fn two_cuts_on_one_atom_need_both_source_supported_repairs() {
    let base = 4_503_599_627_370_496.0;
    let xy = |x, y| XY::new(base + x, base + y);
    let point = |x, y| crate::geometry::Point::new_raw_xy(base + x, base + y);
    let field = |x, y, t| {
        crate::geometry::Point::new_axes(
            base + x,
            base + y,
            crate::geometry::ZOrdinate(Some(t)),
            crate::geometry::MOrdinate(Some(t)),
        )
        .unwrap()
    };
    let a = Shape::LineString(
        crate::geometry::LineSeq::try_new(
            crate::geometry::CoordSeq::try_from_points(&[
                field(-15.0, 13.0, 0.0),
                field(16.0, -8.0, 100.0),
            ])
            .unwrap(),
        )
        .unwrap(),
    );
    let mark = Shape::Point(point(-9.0, 10.0));
    let pin_a = Shape::Point(point(-10.5, 11.0));
    let pin_b = Shape::Point(point(1.0, 3.0));
    let inputs = [&a, &mark, &pin_a, &pin_b];
    let grid = PlanarGrid::new((0.8, 0.9), (-3.0, -7.0));
    let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
    let operation = OverlayOp::Union;
    let axes = CoordinateAxes::XYZM;
    let plan = Plan::build(&source, grid, operation).unwrap().unwrap();
    assert_eq!(plan.atoms.len(), 1);
    assert_eq!(
        plan.atoms[0]
            .knots
            .iter()
            .map(|k| k.site)
            .collect::<Vec<_>>(),
        [xy(-15.0, 13.0), xy(-9.0, 10.0), xy(16.0, -7.5)]
    );
    assert!(
        matches!(plan.draw(&source,operation,axes).unwrap(),Err(DrawingConflict::ContactCut(links)) if links.len()==1)
    );
    let select = |inputs: &[&Shape]| {
        overlay(inputs, grid, operation, axes)
            .unwrap()
            .unwrap()
            .normalize()
            .unwrap()
    };
    let result = select(&inputs);
    assert_eq!(result, select(&[&pin_b, &pin_a, &a, &mark]));
    let Shape::GeometryCollection(collection) = &result else {
        panic!("two pins and a live line must survive");
    };
    let line = collection
        .iter()
        .find(|member| matches!(member, Shape::LineString(_)))
        .unwrap();
    assert!(line.any_point(|p| p.xy() == xy(-15.0, 12.0)));
    assert!(line.any_point(|p| p.xy() == xy(-9.0, 9.0)));
    // Independently derived from the exact X entry and Y exit cell walls.
    let m = 18.168_629_458_952_037;
    assert!(line.any_point(|p| p.xy() == xy(-9.0, 10.0) && p.z() == Some(m) && p.m() == Some(m)));
    for pin in [xy(-11.0, 11.0), xy(1.0, 3.0)] {
        assert!(result.any_point(|p| p.xy() == pin));
        let point = Shape::Point(crate::geometry::Point::new_raw_xy(pin.x, pin.y));
        assert!(
            line.intersection(&point, crate::geometry::Strictness::Lenient)
                .unwrap()
                .is_empty()
        );
    }
}

#[test]
fn foreign_marks_can_bound_an_independently_forced_shared_subrun() {
    let a = crate::io::parse_wkt("LINESTRING Z(-1 -0.2 0,2 -0.2 30)").unwrap();
    let b = crate::io::parse_wkt("LINESTRING Z(0 0.2 30,1 0.2 40)").unwrap();
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let expected = crate::io::parse_wkt("LINESTRING Z(0 0 20,1 0 30)").unwrap();
    for operands in [[&a, &b], [&b, &a]] {
        assert_eq!(
            overlay(
                &operands,
                grid,
                OverlayOp::Intersection,
                CoordinateAxes::XYZ
            )
            .unwrap()
            .unwrap()
            .normalize()
            .unwrap(),
            expected
        );
    }
}

#[test]
fn independent_partial_shared_run_retains_three_directed_occurrences() {
    let a = crate::io::parse_wkt("LINESTRING Z(-1 -0.2 0,4 -0.2 50)").unwrap();
    let b = crate::io::parse_wkt("LINESTRING Z(3 0.2 90,0 0.2 60)").unwrap();
    let c = crate::io::parse_wkt("LINESTRING Z(1 0.3 30,4 0.3 60)").unwrap();
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let expected = crate::io::parse_wkt("LINESTRING Z(1 0 40,3 0 60)").unwrap();
    for operands in [[&a, &b, &c], [&c, &a, &b], [&b, &c, &a]] {
        assert_eq!(
            overlay(
                &operands,
                grid,
                OverlayOp::Intersection,
                CoordinateAxes::XYZ
            )
            .unwrap()
            .unwrap()
            .normalize()
            .unwrap(),
            expected
        );
    }
}

#[test]
fn absorbed_partial_chord_attributes_both_drawn_inputs() {
    let a = crate::io::parse_wkt("LINESTRING(0 0,3 0)").unwrap();
    let b = crate::io::parse_wkt("LINESTRING(2 0,1 0)").unwrap();
    let source = ExactSourceInventory::from_shapes(&[a, b]).unwrap();
    let drawing = source.partition_without_budget().unwrap();
    let visits = HashMap::with_hasher(collection_hash_state().unwrap().clone());
    let Err(ContactRejection::Cut {
        link,
        cause: CutCause::Link(other),
    }) = authorize_drawn_contacts(&drawing, visits).unwrap()
    else {
        panic!("contained chord was lost at atom coalescence");
    };
    assert_eq!(link_key(link), [0.0, 0.0, 3.0, 0.0]);
    assert_eq!(link_key(other), [1.0, 0.0, 2.0, 0.0]);
}

#[test]
fn alternative_partial_chord_does_not_select_a_common_curve() {
    let a = crate::io::parse_wkt("LINESTRING(0 0,3 3)").unwrap();
    let b = crate::io::parse_wkt("LINESTRING(2 1.625,1.375 1)").unwrap();
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let expected = crate::io::parse_wkt("MULTIPOINT((1 1),(2 2))").unwrap();
    for operands in [[&a, &b], [&b, &a]] {
        assert_eq!(
            overlay(&operands, grid, OverlayOp::Intersection, CoordinateAxes::XY)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap(),
            expected
        );
    }
}

#[test]
fn collapsed_members_do_not_supply_points_or_fields_to_live_members() {
    let parse = |text| crate::io::parse_wkt(text).unwrap();
    let collection = parse(
        "GEOMETRYCOLLECTION(MULTILINESTRING Z((0.1 0 900,0.4 0 900),(0.1 0 10,0.4 0 10,2 0 30)),POINT Z(0 0 20),LINESTRING Z(4 0 900,4 0 900))",
    );
    let query = parse("MULTIPOINT((0 0),(4 0),(2 0))");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    for pair in [[&collection, &query], [&query, &collection]] {
        let result = overlay(&pair, grid, OverlayOp::Intersection, CoordinateAxes::XYZ)
            .unwrap()
            .unwrap();
        assert!(
            result.any_point(|p| p.xy() == XY::new(0.0, 0.0)
                && p.z().is_some_and(|z| (10.0..=20.0).contains(&z)))
        );
        assert!(result.any_point(|p| p.xy() == XY::new(2.0, 0.0) && p.z() == Some(30.0)));
        assert!(!result.any_point(|p| p.xy() == XY::new(4.0, 0.0)));
    }
}

#[test]
fn closed_backtracking_member_survives_atom_collapse_and_endpoint_coincidence() {
    let a =
        crate::io::parse_wkt("MULTILINESTRING((0.1 0,0.4 0,2 0,2 0,0 0),(3.1 0,3.4 0))").unwrap();
    let b = crate::io::parse_wkt("MULTIPOINT((0 0),(1 0),(3 0))").unwrap();
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let expected = crate::io::parse_wkt("MULTIPOINT((0 0),(1 0))").unwrap();
    for pair in [[&a, &b], [&b, &a]] {
        assert_eq!(
            overlay(&pair, grid, OverlayOp::Intersection, CoordinateAxes::XY)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap(),
            expected
        );
    }
}

#[test]
fn coincident_explicit_point_remains_eligible_by_its_own_operand() {
    let parse = |text| crate::io::parse_wkt(text).unwrap();
    let dead = parse("LINESTRING Z(0.1 0 90,0.4 0 90)");
    let point = parse("POINT Z(0 0 11)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    for pair in [[&dead, &point], [&point, &dead]] {
        assert!(
            overlay(&pair, grid, OverlayOp::Intersection, CoordinateAxes::XYZ)
                .unwrap()
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            overlay(&pair, grid, OverlayOp::Union, CoordinateAxes::XYZ)
                .unwrap()
                .unwrap(),
            point
        );
    }
}

#[test]
fn fixed_inner_rim_does_not_supply_independent_point_or_line_marks() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let filled = parse("POLYGON ZM((-2 -2 10 14,2 -2 10 14,2 2 10 14,-2 2 10 14,-2 -2 10 14))");
    let holes = [
        parse(
            "POLYGON ZM((-2 -2 10 14,2 -2 10 14,2 2 10 14,-2 2 10 14,-2 -2 10 14),(0 0 99 999,0.25 0 99 999,0.5 0.5 99 999,0 0 99 999))",
        ),
        parse(
            "POLYGON ZM((-2 -2 10 14,2 -2 10 14,2 2 10 14,-2 2 10 14,-2 -2 10 14),(0 0 99 999,0.5 0.5 99 999,0.25 0 99 999,0 0 99 999))",
        ),
    ];
    let point = parse("POINT ZM(0 0 7 13)");
    let diagonal = parse("LINESTRING ZM(-1 -1 10 14,1 1 40 17)");
    let horizontal = parse("LINESTRING ZM(-1 1 10 14,1.75 1 40 17)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let run = |inputs: &[&Shape], op| {
        overlay(inputs, grid, op, CoordinateAxes::XYZM)
            .unwrap()
            .unwrap()
            .normalize()
            .unwrap()
    };
    for probe in [&point, &diagonal, &horizontal] {
        for op in [OverlayOp::Union, OverlayOp::Intersection] {
            // Only the independent filled shell can create a surviving
            // boundary contact. Compare the complete XYZM shape.
            let wanted = run(&[&filled, probe], op);
            for area in &holes {
                for inputs in [[area, probe], [probe, area]] {
                    assert_eq!(run(&inputs, op), wanted);
                }
            }
        }
    }
    assert_eq!(run(&[&holes[0], &point], OverlayOp::Intersection), point);
    assert_eq!(
        run(&[&holes[0], &diagonal], OverlayOp::Intersection),
        diagonal
    );

    let raised = parse(
        "POLYGON ZM((-2 -2 10 14,2 -2 10 14,2 2 10 14,-2 2 10 14,-2 -2 10 14),(0 0 99 999,0.25 0 99 999,0.5 0.625 99 999,0 0 99 999))",
    );
    let far = parse("POINT ZM(3 3 7 13)");
    let retained = parse("GEOMETRYCOLLECTION ZM(POINT ZM(3 3 7 13),POLYGON ZM((-2 -2 10 14,2 -2 10 14,2 2 10 14,-2 2 10 14,-2 -2 10 14),(0 0 99 999,0 1 99 999,1 1 99 999,0 0 99 999)))").normalize().unwrap();
    for inputs in [[&raised, &far], [&far, &raised]] {
        assert_eq!(run(&inputs, OverlayOp::Union), retained);
    }
}

#[test]
fn fixed_nonaxial_separator_keeps_piece_incidence_without_grid_marks() {
    let parse = |s| crate::io::parse_wkt(s).unwrap();
    let areas = [
        parse(
            "POLYGON ZM((-2 0 10 14,0.5 0 10 14,0.5 2 10 14,-2 2 10 14,-2 0 10 14),(0 0 99 999,0.25 0.125 99 999,0.5 0.5 99 999,0 0 99 999))",
        ),
        parse(
            "POLYGON ZM((-2 0 10 14,-2 2 10 14,0.5 2 10 14,0.5 0 10 14,-2 0 10 14),(0 0 99 999,0.5 0.5 99 999,0.25 0.125 99 999,0 0 99 999))",
        ),
    ];
    let far = parse("POINT ZM(3 3 7 13)");
    let diagonal = parse("LINESTRING ZM(-1 -1 30 14,2 2 30 14)");
    let far_union = parse("GEOMETRYCOLLECTION ZM(POINT ZM(3 3 7 13),POLYGON ZM((-2 0 10 14,1 0 10 14,1 2 10 14,-2 2 10 14,-2 0 10 14)))").normalize().unwrap();
    let line_union = parse("GEOMETRYCOLLECTION ZM(POLYGON ZM((-2 0 10 14,0 0 20 14,1 0 10 14,1 1 20 14,1 2 10 14,-2 2 10 14,-2 0 10 14)),MULTILINESTRING ZM((-1 -1 30 14,0 0 20 14),(1 1 20 14,2 2 30 14)))").normalize().unwrap();
    let line_intersection = parse("LINESTRING ZM(0 0 20 14,1 1 20 14)")
        .normalize()
        .unwrap();
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let run = |inputs: &[&Shape], op| {
        overlay(inputs, grid, op, CoordinateAxes::XYZM)
            .unwrap()
            .unwrap()
            .normalize()
            .unwrap()
    };
    for area in &areas {
        for (probe, union) in [(&far, &far_union), (&diagonal, &line_union)] {
            for inputs in [[area, probe], [probe, area]] {
                let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
                let mut plan = Plan::build(&source, grid, OverlayOp::Union)
                    .unwrap()
                    .unwrap();
                assert_eq!(plan.pieces().len(), 2);
                let left = source
                    .source_segments
                    .iter()
                    .position(|e| {
                        same_topological_coordinate(e.start.x, -2.0)
                            && same_topological_coordinate(e.end.x, -2.0)
                    })
                    .unwrap();
                plan.prepare_conserved().unwrap();
                let mut clocks = ClockWord::new(&plan.atoms, &plan.critical).unwrap();
                let visits = plan
                    .routed_visits(clocks.advance().unwrap().unwrap())
                    .unwrap();
                plan.cleaned_ancestry()
                    .unwrap()
                    .assert_opposed_separator(&visits, left, [
                        XY::new(0.0, 0.0),
                        XY::new(1.0, 1.0),
                    ]);
                assert_eq!(run(&inputs, OverlayOp::Union), *union);
                let intersection = run(&inputs, OverlayOp::Intersection);
                if probe == &far {
                    assert!(intersection.is_empty());
                } else {
                    assert_eq!(intersection, line_intersection);
                }
            }
        }
    }
}

#[test]
fn opposite_original_co_carriers_do_not_cancel_the_atom_in_piece_winding() {
    let parse = |s| crate::io::parse_wkt(s).unwrap();
    let area = parse("POLYGON ZM((0 0 10 14,2 0 10 14,2 2 10 14,0 0 10 14))");
    let line = parse("LINESTRING ZM(0 0 30 14,2 2 30 14)");
    let want = parse("LINESTRING ZM(0 0 20 14,2 2 20 14)")
        .normalize()
        .unwrap();
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    for inputs in [[&area, &line], [&line, &area]] {
        assert_eq!(
            overlay(&inputs, grid, OverlayOp::Intersection, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap(),
            want
        );
    }
}

#[test]
fn fixed_inner_rim_is_not_cancelled_across_distinct_original_pieces() {
    let polygon =
        crate::io::parse_wkt("POLYGON((-2 0,0.5 0,0.5 2,-2 2,-2 0),(0 0,0.25 0.125,0.5 0.5,0 0))")
            .unwrap();
    let source = ExactSourceInventory::from_shapes(&[&polygon]).unwrap();
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    assert_eq!(
        InitialRings::inspect(&source, grid)
            .unwrap()
            .fixed_holes
            .iter()
            .map(Option::is_some)
            .collect::<Vec<_>>(),
        [false, true]
    );
    let plan = Plan::build(&source, grid, OverlayOp::Union)
        .unwrap()
        .unwrap();
    assert_eq!(plan.pieces().len(), 2);
    assert_eq!(plan.active_rings, [true, false]);
}

#[test]
fn coincident_fixed_holes_withdraw_one_selected_boundary_without_marks() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let area = parse(
        "POLYGON ZM((-2 -2 10 14,2 -2 10 14,2 2 10 14,-2 2 10 14,-2 -2 10 14),(0 0 99 999,0.25 0 99 999,0.5 0.5 99 999,0 0 99 999),(0 0 101 1001,0.5 0.5 101 1001,0.25 0 101 1001,0 0 101 1001))",
    );
    let filled = parse("POLYGON ZM((-2 -2 10 14,2 -2 10 14,2 2 10 14,-2 2 10 14,-2 -2 10 14))");
    let far = parse("POINT ZM(3 3 7 13)");
    let interior = parse("POINT(0.25 0.125)");
    // Raw ring measurement is not the selected lenient region. Both
    // holes exclude the same original face despite opposite traversal.
    area.union(&far, crate::geometry::Strictness::Lenient)
        .unwrap()
        .assert_exact_ring_area(16.0 - 1.0 / 16.0);
    assert!(
        area.intersection(&interior, crate::geometry::Strictness::Lenient)
            .unwrap()
            .is_empty()
    );
    let point = parse("POINT ZM(0 0 7 13)");
    let line = parse("LINESTRING ZM(-1 -1 10 14,1 1 40 17)");
    let horizontal = parse("LINESTRING ZM(-1 1 10 14,1.75 1 40 17)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let source = ExactSourceInventory::from_shapes(&[&area]).unwrap();
    let candidates = InitialRings::inspect(&source, grid).unwrap().fixed_holes;
    assert!(candidates[0].is_none() && candidates[1].is_some());
    assert_eq!(candidates[1], candidates[2]);
    let plan = Plan::build(&source, grid, OverlayOp::Union)
        .unwrap()
        .unwrap();
    assert_eq!(plan.active_rings, [true, false, false]);
    let run = |inputs: &[&Shape], op| {
        overlay(inputs, grid, op, CoordinateAxes::XYZM)
            .unwrap()
            .unwrap()
            .normalize()
            .unwrap()
    };
    for probe in [&point, &far, &line, &horizontal] {
        for op in [OverlayOp::Union, OverlayOp::Intersection] {
            let expected = run(&[&filled, probe], op);
            for inputs in [[&area, probe], [probe, &area]] {
                assert_eq!(run(&inputs, op), expected);
            }
        }
    }
    assert_eq!(run(&[&area, &line], OverlayOp::Intersection), line);
    assert_eq!(run(&[&area, &point], OverlayOp::Intersection), point);
}

#[test]
fn fixed_inner_rim_sharing_an_occupied_shell_interval_stays_live() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let polygon = parse("POLYGON((0 0,2 2,0 2,0 0),(0 0,0.25 0,0.5 0.5,0 0))");
    let edge = parse("LINESTRING(0 0,1 1)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let source = ExactSourceInventory::from_shapes(&[&polygon, &edge]).unwrap();
    let candidates = InitialRings::inspect(&source, grid).unwrap().fixed_holes;
    assert!(candidates[0].is_none() && candidates[1].is_some());
    let plan = Plan::build(&source, grid, OverlayOp::Union)
        .unwrap()
        .unwrap();
    assert_eq!(plan.active_rings, [true, true]);
    for inputs in [[&polygon, &edge], [&edge, &polygon]] {
        assert_eq!(
            overlay(&inputs, grid, OverlayOp::Intersection, CoordinateAxes::XY)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap(),
            edge
        );
        overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XY)
            .unwrap()
            .unwrap()
            .assert_exact_ring_area(2.0);
    }
}

#[test]
fn vanished_hole_does_not_exclude_a_face_or_contribute_fields() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let a = parse(
        "POLYGON Z((0 0 10,4 0 10,4 4 10,0 4 10,0 0 10),(1 1.1 900,3 1.1 900,3 1.4 900,1 1.4 900,1 1.1 900))",
    );
    let probe = parse("POINT Z(2 1 23)");
    let far = parse("POINT(10 10)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    for pair in [[&a, &probe], [&probe, &a]] {
        assert_eq!(
            overlay(&pair, grid, OverlayOp::Intersection, CoordinateAxes::XYZ)
                .unwrap()
                .unwrap(),
            probe
        );
    }
    let out = overlay(
        &[&a, &far],
        grid,
        OverlayOp::Difference,
        CoordinateAxes::XYZ,
    )
    .unwrap()
    .unwrap();
    let Shape::Polygon(polygon) = out else {
        panic!("expected surviving shell");
    };
    assert_eq!(polygon.holes().len(), 0);
    assert_eq!(
        Shape::Polygon(polygon).normalize().unwrap(),
        parse("POLYGON Z((0 0 10,4 0 10,4 4 10,0 4 10,0 0 10))")
            .normalize()
            .unwrap()
    );
}

#[test]
fn collinear_shell_with_multiple_sites_withdraws_before_binding_marks() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let far = parse("POINT ZM(3 3 7 13)");
    let point = parse("POINT ZM(0 0 7 13)");
    let horizontal = parse("LINESTRING ZM(-1 2 10 14,3 2 40 17)");
    let diagonal = parse("LINESTRING ZM(-1 -1 10 14,3 3 40 17)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    for sign in [1.0, -1.0] {
        for end in [1.5, 1_048_575.5] {
            let wkt = format!(
                "POLYGON ZM((0 0 99 999,0.25 0 99 999,0.5 {} 99 999,{end} {} 99 999,0 0 99 999))",
                sign * 0.5,
                sign * end
            );
            let area = crate::io::parse_wkt(&wkt).unwrap();
            let source = ExactSourceInventory::from_shapes(&[&area]).unwrap();
            LITERAL_STEPS.with(|n| n.set(0));
            assert_eq!(InitialRings::inspect(&source, grid).unwrap().active, [
                false
            ]);
            assert_eq!(LITERAL_STEPS.with(std::cell::Cell::get), 1);
            if !same_topological_coordinate(end, 1.5) {
                continue;
            } // Long case qualifies bounded preflight, not routing.
            area.union(&far, crate::geometry::Strictness::Lenient)
                .unwrap()
                .assert_exact_ring_area(1.0 / 16.0);
            let reflected = parse("LINESTRING ZM(-1 1 10 14,3 -3 40 17)");
            let line = if sign > 0.0 { &diagonal } else { &reflected };
            for probe in [&far, &point, line, &horizontal] {
                for inputs in [[&area, probe], [probe, &area]] {
                    assert_eq!(
                        overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XYZM)
                            .unwrap()
                            .unwrap()
                            .normalize()
                            .unwrap(),
                        probe.normalize().unwrap()
                    );
                    assert!(
                        overlay(&inputs, grid, OverlayOp::Intersection, CoordinateAxes::XYZM)
                            .unwrap()
                            .unwrap()
                            .is_empty()
                    );
                }
            }
        }
    }
}

#[test]
fn an_owned_off_line_singleton_prevents_collinear_ring_certification() {
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let edge = Segment {
        start: XY::new(-1.0, 0.0),
        end: XY::new(0.0, 1.0),
    };
    // At the common clock x=-1/2, y=1/2, ties-away owns the actual
    // third site (-1,1), not one of the endpoints of the diagonal.
    assert!(!ring_links_are_fixed(grid, &[edge]).unwrap());
}

#[test]
fn fixed_noncollinear_inner_rim_restores_fill_without_donating_marks() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let area = parse(
        "POLYGON ZM((-3 -3 10 14,3 -3 10 14,3 3 10 14,-3 3 10 14,-3 -3 10 14),(0 0 99 999,1.125 0 99 999,1 1 99 999,0.875 0.375 99 999,0 0 99 999))",
    );
    let filled = parse("POLYGON ZM((-3 -3 10 14,3 -3 10 14,3 3 10 14,-3 3 10 14,-3 -3 10 14))")
        .normalize()
        .unwrap();
    let interior = parse("POINT ZM(1 0.4375 7 13)");
    let point = parse("POINT ZM(1 0 7 13)");
    let line = parse("LINESTRING ZM(-1 1 10 14,2 1 40 17)");
    let strictness = crate::geometry::Strictness::Lenient;
    area.union(&line, strictness)
        .unwrap()
        .assert_exact_ring_area(36.0 - 5.0 / 16.0);
    assert!(area.intersection(&interior, strictness).unwrap().is_empty());
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    for (probe, expected) in [(&interior, &point), (&point, &point), (&line, &line)] {
        for inputs in [[&area, probe], [probe, &area]] {
            let run = |op| {
                overlay(&inputs, grid, op, CoordinateAxes::XYZM)
                    .unwrap()
                    .unwrap()
                    .normalize()
                    .unwrap()
            };
            assert_eq!(run(OverlayOp::Union), filled);
            assert_eq!(run(OverlayOp::Intersection), *expected);
        }
    }
}

#[test]
fn separating_retrace_retains_both_pieces_without_native_marks() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let area = parse(
        "POLYGON ZM((-1 -1 10 14,0 0 10 14,2 -1 10 14,2 2 10 14,1 1 10 14,-1 2 10 14,-1 -1 10 14),(0 0 99 999,1.125 0 99 999,1 1 99 999,0.875 0.375 99 999,0 0 99 999))",
    );
    let line = parse("LINESTRING ZM(0.375 -0.125 30 14,1.75 -0.125 30 14)");
    let union = parse("POLYGON ZM((-1 -1 10 14,0 0 20 14,2 -1 10 14,2 0 20 14,2 2 10 14,1 1 10 14,-1 2 10 14,-1 -1 10 14))").normalize().unwrap();
    let intersection = parse("LINESTRING ZM(0 0 20 14,2 0 20 14)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let strictness = crate::geometry::Strictness::Lenient;
    assert_eq!(area.intersection(&line, strictness).unwrap(), line);
    area.union(&line, strictness)
        .unwrap()
        .assert_exact_ring_area(6.0 - 5.0 / 16.0);
    for inputs in [[&area, &line], [&line, &area]] {
        let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
        let plan = Plan::build(&source, grid, OverlayOp::Union)
            .unwrap()
            .unwrap();
        assert_eq!(plan.pieces().len(), 2);
        assert_eq!(plan.active_rings, [true, false]);
        assert!(plan.cleaned_ancestry().is_some());
        for (op, expected) in [
            (OverlayOp::Union, &union),
            (OverlayOp::Intersection, &intersection),
        ] {
            let out = overlay(&inputs, grid, op, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap();
            assert_eq!(&out, expected);
        }
    }
}

#[test]
fn mandatory_departure_shortage_precedes_word_search() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let polygon = parse(
        "POLYGON((-0.125 0.0625,2.5625 1.125,2.5625 2.5625,-0.125 0.0625,2.2890625 0.8671875,2.0390625 0.8046875,-0.125 0.0625))",
    );
    let blocked = parse("LINESTRING(-1 -0.375,4 -0.375)");
    let clear = parse("LINESTRING(-1 -0.625,4 -0.625)");
    let union = parse("GEOMETRYCOLLECTION(LINESTRING(-1 -1,4 -1),MULTIPOLYGON(((0 0,1 0,2 1,0 0)),((0 0,1 1,2 1,3 1,3 3,0 1,0 0))))").normalize().unwrap();
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    for (line, infeasible) in [(&blocked, true), (&clear, false)] {
        for inputs in [[&polygon, line], [line, &polygon]] {
            let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
            let plan = Plan::build(&source, grid, OverlayOp::Union)
                .unwrap()
                .unwrap();
            let Err(DrawingConflict::UnbackedRun(work)) = plan
                .draw(&source, OverlayOp::Union, CoordinateAxes::XY)
                .unwrap()
            else {
                panic!("expected common first-word conflict")
            };
            assert_eq!(
                plan.departure_shortage(&source, &work)
                    .unwrap()
                    .is_some_and(|(_, fixed)| fixed),
                infeasible
            );
            for op in [OverlayOp::Union, OverlayOp::Intersection] {
                let result = overlay(&inputs, grid, op, CoordinateAxes::XY).unwrap();
                if infeasible {
                    assert!(matches!(result, Err(Unresolved::Incompatible)));
                } else {
                    let shape = result.unwrap();
                    if op == OverlayOp::Union {
                        assert_eq!(shape.normalize().unwrap(), union);
                    } else {
                        assert!(shape.is_empty());
                    }
                }
            }
        }
    }
}

#[test]
fn confined_tangent_host_does_not_publish_an_inactive_station() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let area = parse(
        "POLYGON ZM((0 0 10 14,1 0.625 10 14,1 2 10 14,0 2 10 14,0 0 10 14),(0.75 0.46875 99 999,0.6875 0.46875 99 999,0.703125 0.484375 99 999,0.75 0.46875 99 999))",
    );
    let point = parse("POINT ZM(3 3 30 16)");
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let inputs = [&area, &point];
    let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
    let plan = Plan::build(&source, grid, OverlayOp::Union)
        .unwrap()
        .unwrap();
    assert_eq!(plan.active_rings, [true, false]);
    assert_eq!(plan.pieces().len(), 1);
    let mut plan = plan;
    assert!(matches!(
        plan.draw(&source, OverlayOp::Union, CoordinateAxes::XYZM)
            .unwrap(),
        Err(DrawingConflict::Unfinished(_))
    ));
    let PiecePhase::Cleaned(ancestry, Some(original)) = &mut plan.phase else {
        panic!("expected original sewn evidence")
    };
    let pieces = &plan.layout.as_ref().unwrap().pieces;
    assert!(
        original.rims.is_some(),
        "fixture requires original rim evidence"
    );
    // The native word and its support do not change. Reverse only the
    // offered source collar on root 0; the two original host sides no
    // longer compose through the tangent.
    let mut altered = vec![SourcePiece {
        polygon: pieces[0].polygon,
        boundary: pieces[0].boundary.clone(),
    }];
    let collared = altered[0]
        .boundary
        .iter_mut()
        .find(|(atom, _)| {
            original.full.owners(*atom) == [(0, false)]
                || original.full.owners(*atom) == [(0, true)]
        })
        .unwrap();
    collared.1 = !collared.1;
    assert!(
        !ancestry
            .confined_tangent_faces(&source, original, &altered, &plan.words, &plan.active_rings)
            .unwrap()
    );
    assert!(
        ancestry
            .confined_tangent_faces(&source, original, pieces, &plan.words, &plan.active_rings)
            .unwrap()
    );

    let expected = parse("GEOMETRYCOLLECTION ZM(POINT ZM(3 3 30 16),POLYGON ZM((0 0 10 14,1 1 10 14,1 2 10 14,0 2 10 14,0 0 10 14)))").normalize().unwrap();
    for inputs in [[&area, &point], [&point, &area]] {
        let out = overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XYZM)
            .unwrap()
            .unwrap();
        assert_eq!(out.normalize().unwrap(), expected);
        assert!(
            overlay(&inputs, grid, OverlayOp::Intersection, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
                .is_empty()
        );
    }

    // This point is strictly inside the disappearing original face.
    // The tangent roster does not decide its independent host or grant
    // the point a new donor. Ordinary native point admission still runs.
    let hosted = parse("POINT ZM(0.71875 0.4765625 30 14)");
    let inputs = [&area, &hosted];
    let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
    let mut plan = Plan::build(&source, grid, OverlayOp::Intersection)
        .unwrap()
        .unwrap();
    let PiecePhase::Cleaned(ancestry, Some(original)) = &mut plan.phase else {
        panic!("expected original sewn evidence")
    };
    assert!(
        original.rims.is_some(),
        "fixture requires original rim evidence"
    );
    assert!(
        !ancestry
            .confined_tangent_faces(
                &source,
                original,
                &plan.layout.as_ref().unwrap().pieces,
                &plan.words,
                &plan.active_rings,
            )
            .unwrap()
    );
    let out = overlay(&inputs, grid, OverlayOp::Intersection, CoordinateAxes::XYZM)
        .unwrap()
        .unwrap();
    assert_eq!(out, parse("POINT ZM(1 0 20 14)"));
}

#[test]
fn confined_hosts_sharing_a_root_do_not_donate_retired_stations() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let shell = parse(
        "POLYGON ZM((0 0 10 14,4 2.5 10 14,4 4 10 14,0 4 10 14,0 0 10 14),(0.75 0.46875 99 999,0.6875 0.46875 99 999,0.703125 0.484375 99 999,0.75 0.46875 99 999),(2.375 1.484375 88 888,2.3125 1.484375 88 888,2.328125 1.4921875 88 888,2.375 1.484375 88 888))",
    );
    let wire = parse("LINESTRING ZM(2.328125 1.48828125 60 14,2.34375 1.48828125 60 14)");
    let point = parse("POINT ZM(8 8 30 16)");
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    assert!(
        shell
            .intersection(&wire, crate::geometry::Strictness::Lenient)
            .unwrap()
            .is_empty()
    );
    let inputs = [&shell, &wire, &point];
    let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
    let plan = Plan::build(&source, grid, OverlayOp::Union)
        .unwrap()
        .unwrap();
    assert_eq!(plan.active_rings, [true, false, false]);
    assert!(matches!(plan.words[10], LineWord::Dropped));
    let expected = parse("GEOMETRYCOLLECTION ZM(POINT ZM(8 8 30 16),POLYGON ZM((0 0 10 14,4 3 10 14,4 4 10 14,0 4 10 14,0 0 10 14)))").normalize().unwrap();
    for inputs in [[&shell, &wire, &point], [&point, &wire, &shell]] {
        let result = overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XYZM)
            .unwrap()
            .unwrap();
        assert_eq!(result.normalize().unwrap(), expected);
        assert!(
            overlay(&inputs, grid, OverlayOp::Intersection, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
                .is_empty()
        );
    }
    // The point owns a real native station in the second confined
    // face. Keeping it does not keep the first face's proof pin.
    let hosted = parse("POINT ZM(2.3359375 1.48828125 30 14)");
    let expected =
        parse("POLYGON ZM((0 0 10 14,2 1 20 14,4 3 10 14,4 4 10 14,0 4 10 14,0 0 10 14))")
            .normalize()
            .unwrap();
    let inputs = [&shell, &hosted];
    assert_eq!(
        overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XYZM)
            .unwrap()
            .unwrap()
            .normalize()
            .unwrap(),
        expected
    );
    assert_eq!(
        overlay(&inputs, grid, OverlayOp::Intersection, CoordinateAxes::XYZM)
            .unwrap()
            .unwrap(),
        parse("POINT ZM(2 1 20 14)")
    );
    // With the dropped wire present this same explicit point is noded
    // on the wire, not enumerated among isolated hosted points.
    let inputs = [&shell, &hosted, &wire];
    assert_eq!(
        overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XYZM)
            .unwrap()
            .unwrap()
            .normalize()
            .unwrap(),
        expected
    );
}

#[test]
fn connected_confined_contours_share_a_single_live_cut() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let shell = parse(
        "POLYGON ZM((0 0 10 14,1 0.625 10 14,1 2 10 14,0 2 10 14,0 0 10 14),(0.75 0.46875 99 999,0.6875 0.46875 99 999,0.703125 0.484375 99 999,0.75 0.46875 99 999),(0.75 0.46875 88 888,0.75 0.4921875 88 888,0.765625 0.4921875 88 888,0.75 0.46875 88 888))",
    );
    let far = parse("POINT ZM(3 3 30 16)");
    let inputs = [&shell, &far];
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
    let plan = Plan::build(&source, grid, OverlayOp::Union)
        .unwrap()
        .unwrap();
    assert_eq!(plan.active_rings, [true, false, false]);
    assert_eq!(plan.pieces().len(), 1);
    let expected = parse("GEOMETRYCOLLECTION ZM(POINT ZM(3 3 30 16),POLYGON ZM((0 0 10 14,1 1 10 14,1 2 10 14,0 2 10 14,0 0 10 14)))").normalize().unwrap();
    for inputs in [[&shell, &far], [&far, &shell]] {
        assert_eq!(
            overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap(),
            expected
        );
        assert!(
            overlay(&inputs, grid, OverlayOp::Intersection, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
                .is_empty()
        );
    }
    // A genuine point in the second face prevents the connected
    // receipt from treating that host as empty, but has native support.
    let hosted = parse("POINT ZM(0.754 0.486 30 14)");
    let inputs = [&shell, &hosted];
    let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
    let mut plan = Plan::build(&source, grid, OverlayOp::Intersection)
        .unwrap()
        .unwrap();
    let PiecePhase::Cleaned(ancestry, Some(original)) = &mut plan.phase else {
        panic!("expected sewn evidence")
    };
    assert!(
        original.rims.is_some(),
        "fixture requires original rim evidence"
    );
    assert!(
        !ancestry
            .confined_tangent_faces(
                &source,
                original,
                &plan.layout.as_ref().unwrap().pieces,
                &plan.words,
                &plan.active_rings,
            )
            .unwrap()
    );
    assert_eq!(
        overlay(&inputs, grid, OverlayOp::Intersection, CoordinateAxes::XYZM)
            .unwrap()
            .unwrap(),
        parse("POINT ZM(1 0 20 14)")
    );
}

#[test]
fn confined_continuation_accounts_for_a_retired_nested_owner() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let shell = parse(
        "POLYGON ZM((0 0 10 14,1 0.625 10 14,1 2 10 14,0 2 10 14,0 0 10 14),(0.75 0.46875 99 999,0.78125 0.48828125 99 999,0.7421875 0.4921875 99 999,0.75 0.46875 99 999))",
    );
    let nested = parse(
        "POLYGON ZM((0.751953125 0.4833984375 90 900,0.7578125 0.484375 90 900,0.7548828125 0.48828125 90 900,0.751953125 0.4833984375 90 900))",
    );
    let far = parse("POINT ZM(3 3 30 16)");
    let hosted = parse("POINT ZM(0.7548828125 0.4853515625 30 14)");
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let expected = parse("GEOMETRYCOLLECTION ZM(POINT ZM(3 3 30 16),POLYGON ZM((0 0 10 14,1 1 10 14,1 2 10 14,0 2 10 14,0 0 10 14)))").normalize().unwrap();
    let run = |inputs: &[&Shape]| {
        overlay(inputs, grid, OverlayOp::Union, CoordinateAxes::XYZM)
            .unwrap()
            .unwrap()
            .normalize()
            .unwrap()
    };
    assert_eq!(run(&[&shell, &far]), expected);
    let marked = run(&[&shell, &nested, &hosted]);
    assert!(
        marked.any_point(|p| p.xy() == XY::new(1., 0.) && p.z() == Some(20.) && p.m() == Some(14.))
    );
    assert_eq!(run(&[&shell, &nested, &far]), expected);
}

#[test]
fn confined_cap_rejoins_the_exterior_after_its_coowner_withdraws() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let shell = parse(
        "POLYGON ZM((0 0 10 14,1 0.625 10 14,1 2 10 14,0 2 10 14,0 0 10 14),(0.75 0.46875 99 999,0.78125 0.48828125 99 999,0.7421875 0.4921875 99 999,0.75 0.46875 99 999))",
    );
    // The donor is below the shell and shares the entire buried shell-root
    // cap, not just a vertex. Upon withdrawal that cap's right side is
    // exterior; the positive shell face on the other side remains owed.
    let donor = parse(
        "POLYGON ZM((0.75 0.46875 90 900,0.765625 0.4375 90 900,0.78125 0.48828125 90 900,0.75 0.46875 90 900))",
    );
    let far = parse("POINT ZM(3 3 30 16)");
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let expected = parse("GEOMETRYCOLLECTION ZM(POINT ZM(3 3 30 16),POLYGON ZM((0 0 10 14,1 1 10 14,1 2 10 14,0 2 10 14,0 0 10 14)))").normalize().unwrap();
    let run = |inputs: &[&Shape], op| {
        overlay(inputs, grid, op, CoordinateAxes::XYZM)
            .unwrap()
            .unwrap()
            .normalize()
            .unwrap()
    };
    assert_eq!(run(&[&shell, &far], OverlayOp::Union), expected);
    ORIGINAL_DRAWINGS.set(0);
    assert_eq!(run(&[&shell, &donor, &far], OverlayOp::Union), expected);
    assert_eq!(ORIGINAL_DRAWINGS.get(), 1);
    assert!(run(&[&shell, &donor], OverlayOp::Intersection).is_empty());
}

#[test]
fn confined_face_rejoins_distinct_cuts_on_a_live_root() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let shell = parse(
        "POLYGON ZM((0 0 10 14,1 0.625 10 14,1 2 10 14,0 2 10 14,0 0 10 14),(0.75 0.46875 99 999,0.78125 0.48828125 99 999,0.7421875 0.4921875 99 999,0.75 0.46875 99 999))",
    );
    let far = parse("POINT ZM(3 3 30 16)");
    let inputs = [&shell, &far];
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
    let plan = Plan::build(&source, grid, OverlayOp::Union)
        .unwrap()
        .unwrap();
    assert_eq!(plan.active_rings, [true, false]);
    assert_eq!(plan.pieces().len(), 1);
    let expected = parse("GEOMETRYCOLLECTION ZM(POINT ZM(3 3 30 16),POLYGON ZM((0 0 10 14,1 1 10 14,1 2 10 14,0 2 10 14,0 0 10 14)))").normalize().unwrap();
    for inputs in [[&shell, &far], [&far, &shell]] {
        assert_eq!(
            overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap(),
            expected
        );
        assert!(
            overlay(&inputs, grid, OverlayOp::Intersection, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
                .is_empty()
        );
    }
    let hosted = parse("POINT ZM(0.75 0.484375 30 14)");
    assert_eq!(
        overlay(
            &[&shell, &hosted],
            grid,
            OverlayOp::Intersection,
            CoordinateAxes::XYZM
        )
        .unwrap()
        .unwrap(),
        parse("POINT ZM(1 0 20 14)")
    );
}

#[test]
fn withdrawn_confined_owner_does_not_supply_a_necessary_port() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let shell = parse(
        "POLYGON ZM((0 -0.625 10 14,2 0.375 10 14,2 0.75 10 14,0 0 10 14,0 -0.625 10 14),(0.75 -0.25 99 999,0.875 0 99 999,0.75 0.28125 99 999,0.625 0 99 999,0.75 -0.25 99 999))",
    );
    let withdrawing = parse(
        "POLYGON ZM((0.75 0 90 900,0.78125 0.03125 90 900,0.75 0.0625 90 900,0.75 0 90 900))",
    );
    let far = parse("POINT ZM(4 4 30 16)");
    let independent = parse("POINT ZM(0.75 0 30 14)");
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let expected = parse(
        "POLYGON ZM((1 0 16.666666666666668 14,2 0 10 14,2 1 10 14,1 0 16.666666666666668 14))",
    )
    .normalize()
    .unwrap();
    let unmarked = [&shell, &withdrawing, &far];
    let marked = [&shell, &withdrawing, &independent];
    let source = ExactSourceInventory::from_shapes(&unmarked).unwrap();
    let plan = Plan::build(&source, grid, OverlayOp::Union)
        .unwrap()
        .unwrap();
    assert_eq!(plan.active_rings, [true, false, false]);
    assert!(
        plan.atoms
            .iter()
            .flat_map(|atom| &atom.knots)
            .all(|knot| knot.site != XY::new(1., 0.))
    );
    let run = |inputs: &[&Shape], op| overlay(inputs, grid, op, CoordinateAxes::XYZM).unwrap();
    let neg_union = run(&unmarked, OverlayOp::Union);
    let neg_intersection = run(&unmarked, OverlayOp::Intersection);
    let pos_union = run(&marked, OverlayOp::Union);
    assert!(matches!(neg_union, Err(Unresolved::Incompatible)));
    assert!(matches!(neg_intersection, Err(Unresolved::Incompatible)));
    assert_eq!(pos_union.unwrap().normalize().unwrap(), expected);
    assert!(run(&marked, OverlayOp::Intersection).unwrap().is_empty());
}

#[test]
fn confined_face_between_live_roots_settles_a_fixed_zero_piece() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let shell = parse(
        "POLYGON ZM((0 -0.625 10 14,2 0.375 10 14,2 0.75 10 14,0 0 10 14,0 -0.625 10 14),(0.75 -0.25 99 999,0.875 0 99 999,0.75 0.28125 99 999,0.625 0 99 999,0.75 -0.25 99 999))",
    );
    let far = parse("POINT ZM(4 4 30 16)");
    let hosted = parse("POINT ZM(0.75 0 30 14)");
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let expected = parse(
        "POLYGON ZM((1 0 16.666666666666668 14,2 0 10 14,2 1 10 14,1 0 16.666666666666668 14))",
    )
    .normalize()
    .unwrap();
    for inputs in [[&shell, &hosted], [&hosted, &shell]] {
        let union = overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XYZM)
            .unwrap()
            .unwrap();
        assert_eq!(union.normalize().unwrap(), expected);
        assert_eq!(
            overlay(&inputs, grid, OverlayOp::Intersection, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap(),
            parse("POINT ZM(1 0 16.666666666666668 14)")
        );
    }
    for op in [OverlayOp::Union, OverlayOp::Intersection] {
        assert!(matches!(
            overlay(&[&shell, &far], grid, op, CoordinateAxes::XYZM).unwrap(),
            Err(Unresolved::Incompatible)
        ));
    }
    // The wire is a separate original span in the confined face, but
    // it was independently dropped before any native marks were built.
    let wire = parse("LINESTRING ZM(0.6875 0 60 14,0.8125 0 60 14)");
    for inputs in [[&shell, &wire, &far], [&far, &wire, &shell]] {
        let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
        let plan = Plan::build(&source, grid, OverlayOp::Union)
            .unwrap()
            .unwrap();
        let (root, _) = source
            .source_rings
            .iter()
            .enumerate()
            .find(|(_, ring)| ring.is_none())
            .unwrap();
        assert!(matches!(plan.words[root], LineWord::Dropped));
        assert_eq!(plan.confined_ports(&source).unwrap().len(), 1);
        for op in [OverlayOp::Union, OverlayOp::Intersection] {
            assert!(matches!(
                overlay(&inputs, grid, op, CoordinateAxes::XYZM).unwrap(),
                Err(Unresolved::Incompatible)
            ));
        }
    }
    // A line reaching out of the cell is not a neutral wire. Its own
    // endpoint supplies the common mark and retains its measured support.
    let live = parse("LINESTRING ZM(0.75 0 60 14,0.75 1.75 70 14)");
    let inputs = [&shell, &live];
    let expected_live = parse("GEOMETRYCOLLECTION ZM(LINESTRING ZM(1 0 26.666666666666668 14,1 2 70 14),POLYGON ZM((1 0 26.666666666666668 14,2 0 10 14,2 1 10 14,1 0 26.666666666666668 14)))").normalize().unwrap();
    assert_eq!(
        overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XYZM)
            .unwrap()
            .unwrap()
            .normalize()
            .unwrap(),
        expected_live
    );
    assert_eq!(
        overlay(&inputs, grid, OverlayOp::Intersection, CoordinateAxes::XYZM)
            .unwrap()
            .unwrap(),
        parse("POINT ZM(1 0 26.666666666666668 14)")
    );
    // A steeper incoming lower root leaves the x=0 cell before it
    // enters the y=0 row. Its left occupied lobe can survive.
    let restorable = parse(
        "POLYGON ZM((0 -0.875 10 14,2 0.375 10 14,2 0.75 10 14,0 0 10 14,0 -0.875 10 14),(0.75 -0.40625 99 999,0.875 0 99 999,0.75 0.28125 99 999,0.625 0 99 999,0.75 -0.40625 99 999))",
    );
    let retained = parse("MULTIPOLYGON ZM(((0 -1 10 14,1 0 16.666666666666668 14,0 0 10 14,0 -1 10 14)),((1 0 16.666666666666668 14,2 0 10 14,2 1 10 14,1 0 16.666666666666668 14)))").normalize().unwrap();
    assert_eq!(
        overlay(
            &[&restorable, &hosted],
            grid,
            OverlayOp::Union,
            CoordinateAxes::XYZM
        )
        .unwrap()
        .unwrap()
        .normalize()
        .unwrap(),
        retained
    );
}

#[test]
fn independent_confined_hosts_use_one_fixed_live_profile() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let local = parse(
        "POLYGON ZM((0 -0.625 10 14,2 0.375 10 14,2 0.75 10 14,0 0 10 14,0 -0.625 10 14),(0.75 -0.25 99 999,0.875 0 99 999,0.75 0.28125 99 999,0.625 0 99 999,0.75 -0.25 99 999))",
    );
    let remote = parse(
        "POLYGON ZM((8 -0.625 40 17,10 0.375 40 17,10 0.75 40 17,8 0 40 17,8 -0.625 40 17),(8.75 -0.25 88 888,8.875 0 88 888,8.75 0.28125 88 888,8.625 0 88 888,8.75 -0.25 88 888))",
    );
    let hosted = parse("POINT ZM(8.75 0 70 17)");
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let outside = parse("POINT ZM(8.9375 0 70 17)");
    for inputs in [[&remote, &outside, &local], [&local, &outside, &remote]] {
        let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
        let plan = Plan::build(&source, grid, OverlayOp::Union)
            .unwrap()
            .unwrap();
        let ports = plan.confined_ports(&source).unwrap();
        assert_eq!(ports.len(), 2);
        for op in [OverlayOp::Union, OverlayOp::Intersection] {
            assert!(matches!(
                overlay(&inputs, grid, op, CoordinateAxes::XYZM).unwrap(),
                Err(Unresolved::Incompatible)
            ));
        }
    }
    let local_mark = parse("POINT ZM(0.75 0 30 14)");
    for inputs in [[&local, &remote, &hosted], [&hosted, &remote, &local]] {
        let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
        let plan = Plan::build(&source, grid, OverlayOp::Union)
            .unwrap()
            .unwrap();
        assert!(plan.fixed_shell_profile(&source).unwrap());
        assert_eq!(plan.confined_ports(&source).unwrap().len(), 1);
        for op in [OverlayOp::Union, OverlayOp::Intersection] {
            assert!(matches!(
                overlay(&inputs, grid, op, CoordinateAxes::XYZM).unwrap(),
                Err(Unresolved::Incompatible)
            ));
        }
    }
    let expected = parse("MULTIPOLYGON ZM(((1 0 16.666666666666668 14,2 0 10 14,2 1 10 14,1 0 16.666666666666668 14)),((9 0 50 17,10 0 40 17,10 1 40 17,9 0 50 17)))").normalize().unwrap();
    for inputs in [[&local, &remote, &hosted, &local_mark], [
        &local_mark,
        &hosted,
        &remote,
        &local,
    ]] {
        assert_eq!(
            overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap(),
            expected
        );
        assert!(
            overlay(&inputs, grid, OverlayOp::Intersection, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
                .is_empty()
        );
    }
    let local_outside = parse("POINT ZM(0.9375 0 30 14)");
    for inputs in [[&remote, &outside, &local, &local_outside], [
        &local_outside,
        &local,
        &outside,
        &remote,
    ]] {
        let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
        let plan = Plan::build(&source, grid, OverlayOp::Union)
            .unwrap()
            .unwrap();
        assert_eq!(plan.confined_ports(&source).unwrap().len(), 2);
        assert_eq!(
            overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap(),
            expected
        );
        assert!(
            overlay(&inputs, grid, OverlayOp::Intersection, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
                .is_empty()
        );
    }
}

#[test]
fn endpoint_confined_cut_does_not_require_surviving_port_authority() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let area = parse("POLYGON ZM((0 0 99 999,0.25 0 99 999,0.5 0.625 99 999,0 0 99 999))");
    let live = parse(
        "POLYGON ZM((9 -1 60 18,10 0 60 18,12 -1 60 18,12 2 60 18,11 1 60 18,9 2 60 18,9 -1 60 18),(10 0 88 888,11.125 0 88 888,11 1 88 888,10.875 0.375 88 888,10 0 88 888))",
    );
    let line = parse("LINESTRING ZM(-1 1 10 14,2 1 40 17)");
    let point = parse("POINT ZM(0 1 50 15)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let port = parse("POLYGON ZM((-2 -2 80 20,0.25 0.3125 80 20,-2 0 80 20,-2 -2 80 20))");
    let expected = parse("GEOMETRYCOLLECTION ZM(LINESTRING ZM(-1 1 10 14,0 1 35 15,2 1 40 17),MULTIPOLYGON ZM(((-2 -2 80 20,0 0 80 20,-2 0 80 20,-2 -2 80 20)),((9 -1 60 18,10 0 60 18,12 -1 60 18,12 2 60 18,11 1 60 18,9 2 60 18,9 -1 60 18))))").normalize().unwrap();
    for inputs in [[&area, &line, &point, &live, &port], [
        &port, &live, &point, &line, &area,
    ]] {
        let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
        let plan = Plan::build(&source, grid, OverlayOp::Union)
            .unwrap()
            .unwrap();
        let PiecePhase::Cleaned(_, Some(admission)) = &plan.phase else {
            panic!("expected cleaned plan")
        };
        let piece = plan
            .pieces()
            .iter()
            .find(|piece| {
                source.polygon_operand_at(piece.polygon)
                    == if std::ptr::eq(inputs[0], &raw const area) {
                        0
                    } else {
                        4
                    }
            })
            .unwrap();
        let ports = plan.surviving_ports(
            &source,
            &admission.full,
            piece.boundary.iter().map(|&(atom, _)| atom),
        );
        let key = PointKey::new(XY::new(0.25, 0.3125));
        let split = piece
            .boundary
            .iter()
            .flat_map(|&(atom, _)| {
                let span = admission.full.span_at(atom);
                [span.start, span.end]
            })
            .find(|node| admission.full.stored_key(node.0 as usize) == Some(key))
            .unwrap();
        assert!(
            !ports.contains(&split.0),
            "occupied polygon and equal literal do not grant port authority"
        );
        let run = |op| {
            overlay(&inputs, grid, op, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
        };
        assert_eq!(run(OverlayOp::Union).normalize().unwrap(), expected);
        assert!(run(OverlayOp::Intersection).is_empty());
    }
}

#[test]
fn generated_surviving_port_authorizes_cleaned_withdrawal() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let area = parse("POLYGON ZM((0 0 99 999,0.25 0 99 999,0.5 0.625 99 999,0 0 99 999))");
    let live = parse(
        "POLYGON ZM((9 -1 60 18,10 0 60 18,12 -1 60 18,12 2 60 18,11 1 60 18,9 2 60 18,9 -1 60 18),(10 0 88 888,11.125 0 88 888,11 1 88 888,10.875 0.375 88 888,10 0 88 888))",
    );
    let line = parse("LINESTRING ZM(-1 1 10 14,2 1 40 17)");
    let point = parse("POINT ZM(0 1 50 15)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let h = parse("LINESTRING ZM(-2 0.3125 70 19,0.3125 0.3125 70 19)");
    let d = parse("LINESTRING ZM(-1 -0.9375 90 19,0.3125 0.375 90 19)");
    let expected = parse("GEOMETRYCOLLECTION ZM(MULTILINESTRING ZM((-2 0 70 19,0 0 80 19,-1 -1 90 19),(-1 1 10 14,0 1 35 15,2 1 40 17)),POLYGON ZM((9 -1 60 18,10 0 60 18,12 -1 60 18,12 2 60 18,11 1 60 18,9 2 60 18,9 -1 60 18)))").normalize().unwrap();
    for inputs in [[&area, &line, &point, &live, &h, &d], [
        &d, &h, &live, &point, &line, &area,
    ]] {
        let run = |op| {
            overlay(&inputs, grid, op, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
        };
        assert_eq!(run(OverlayOp::Union).normalize().unwrap(), expected);
        assert!(run(OverlayOp::Intersection).is_empty());
    }
}

#[test]
fn cleaned_split_root_late_withdrawal_preserves_an_independent_port() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let area = parse("POLYGON ZM((0 0 99 999,0.25 0 99 999,0.5 0.625 99 999,0 0 99 999))");
    let live = parse(
        "POLYGON ZM((9 -1 60 18,10 0 60 18,12 -1 60 18,12 2 60 18,11 1 60 18,9 2 60 18,9 -1 60 18),(10 0 88 888,11.125 0 88 888,11 1 88 888,10.875 0.375 88 888,10 0 88 888))",
    );
    let line = parse("LINESTRING ZM(-1 1 10 14,2 1 40 17)");
    let point = parse("POINT ZM(0 1 50 15)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let tip = parse("LINESTRING ZM(-2 0.3125 70 19,0.25 0.3125 80 20)");
    let expected = parse("GEOMETRYCOLLECTION ZM(MULTILINESTRING ZM((-2 0 70 19,0 0 80 20),(-1 1 10 14,0 1 35 15,2 1 40 17)),POLYGON ZM((9 -1 60 18,10 0 60 18,12 -1 60 18,12 2 60 18,11 1 60 18,9 2 60 18,9 -1 60 18)))").normalize().unwrap();
    for inputs in [[&area, &line, &point, &live, &tip], [
        &tip, &live, &point, &line, &area,
    ]] {
        let run = |op| {
            overlay(&inputs, grid, op, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
        };
        assert_eq!(run(OverlayOp::Union).normalize().unwrap(), expected);
        assert!(run(OverlayOp::Intersection).is_empty());
    }

    // The same exact split point, still at the same snapped site, is
    // now authored only by a member that disappears during preflight.
    let dead = parse(
        "POLYGON ZM((0.25 0.3125 77 777,0.125 0.3125 77 777,0.125 0.375 77 777,0.25 0.3125 77 777))",
    );
    let through = parse("LINESTRING ZM(-2 0.3125 70 19,0.3125 0.3125 70 19)");
    let source =
        ExactSourceInventory::from_shapes(&[&area, &line, &point, &live, &dead, &through]).unwrap();
    let plan = Plan::build(&source, grid, OverlayOp::Union)
        .unwrap()
        .unwrap();
    let PiecePhase::Cleaned(_, Some(admission)) = &plan.phase else {
        panic!("expected cleaned plan")
    };
    let piece = plan
        .pieces()
        .iter()
        .find(|piece| piece.polygon == 0)
        .unwrap();
    let split = PointKey::new(XY::new(0.25, 0.3125));
    let &(atom, _) = piece
        .boundary
        .iter()
        .find(|&&(id, _)| {
            let span = admission.full.span_at(id);
            [span.start, span.end]
                .into_iter()
                .any(|node| admission.full.stored_key(node.0 as usize) == Some(split))
        })
        .expect("original source split at the dead owner's tip");
    assert!(!plan.active_rings[source.polygon_rings_at(2).start]);
    let ports = plan.surviving_ports(&source, &admission.full, std::iter::once(atom));
    let span = admission.full.span_at(atom);
    let node = [span.start, span.end]
        .into_iter()
        .find(|node| admission.full.stored_key(node.0 as usize) == Some(split))
        .unwrap();
    assert!(
        !ports.contains(&node.0),
        "a through-line alone does not own the port"
    );
}

#[test]
fn cleaned_separator_survives_late_withdrawal() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let area = parse("POLYGON ZM((0 0 99 999,0.25 0 99 999,0.5 0.625 99 999,0 0 99 999))");
    let live = parse(
        "POLYGON ZM((9 -1 60 18,10 0 60 18,12 -1 60 18,12 2 60 18,11 1 60 18,9 2 60 18,9 -1 60 18),(10 0 88 888,11.125 0 88 888,11 1 88 888,10.875 0.375 88 888,10 0 88 888))",
    );
    let line = parse("LINESTRING ZM(-1 1 10 14,2 1 40 17)");
    let point = parse("POINT ZM(0 1 50 15)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let expected = parse("GEOMETRYCOLLECTION ZM(LINESTRING ZM(-1 1 10 14,0 1 35 15,2 1 40 17),POLYGON ZM((9 -1 60 18,10 0 60 18,12 -1 60 18,12 2 60 18,11 1 60 18,9 2 60 18,9 -1 60 18)))").normalize().unwrap();
    for inputs in [[&area, &line, &point, &live], [&live, &point, &line, &area]] {
        let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
        let plan = Plan::build(&source, grid, OverlayOp::Union)
            .unwrap()
            .unwrap();
        assert_eq!(plan.pieces().len(), 3);
        assert!(matches!(plan.phase, PiecePhase::Cleaned(_, Some(_))));
        let run = |op| {
            overlay(&inputs, grid, op, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
        };
        assert_eq!(run(OverlayOp::Union).normalize().unwrap(), expected);
        assert!(run(OverlayOp::Intersection).is_empty());
    }
}

#[test]
fn mixed_late_withdrawal_keeps_the_witnessed_polygon() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let area = parse("POLYGON ZM((0 0 99 999,0.25 0 99 999,0.5 0.625 99 999,0 0 99 999))");
    let live = parse("POLYGON ZM((5 0 60 18,7 0 60 18,7 2 60 18,5 2 60 18,5 0 60 18))");
    let line = parse("LINESTRING ZM(-1 1 10 14,2 1 40 17)");
    let point = parse("POINT ZM(0 1 50 15)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let expected = parse("GEOMETRYCOLLECTION ZM(LINESTRING ZM(-1 1 10 14,0 1 35 15,2 1 40 17),POLYGON ZM((5 0 60 18,7 0 60 18,7 2 60 18,5 2 60 18,5 0 60 18)))").normalize().unwrap();
    for inputs in [[&area, &line, &point, &live], [&live, &point, &line, &area]] {
        let run = |op| {
            overlay(&inputs, grid, op, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
        };
        assert_eq!(run(OverlayOp::Union).normalize().unwrap(), expected);
        assert!(run(OverlayOp::Intersection).is_empty());
    }
}

#[test]
fn mixed_whole_and_partial_fixed_loss_readmits_without_new_losses() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let dead = parse("POLYGON ZM((0 0 99 999,0.25 0 99 999,0.5 0.625 99 999,0 0 99 999))");
    let live = parse(
        "POLYGON ZM((10 0 7 13,11.125 0 99 999,11 1 99 999,10.875 0.375 99 999,10 0 7 13,8 0 11 -5,10 -2 17 37,10 0 7 13))",
    );
    let line = parse("LINESTRING ZM(-1 1 10 14,2 1 40 17)");
    let point = parse("POINT ZM(0 1 50 15)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let expected = parse("GEOMETRYCOLLECTION ZM(LINESTRING ZM(-1 1 10 14,0 1 35 15,2 1 40 17),POLYGON ZM((8 0 11 -5,10 -2 17 37,10 0 7 13,8 0 11 -5)))").normalize().unwrap();
    for inputs in [[&dead, &line, &point, &live], [&live, &point, &line, &dead]] {
        let run = |op| {
            overlay(&inputs, grid, op, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
        };
        assert_eq!(run(OverlayOp::Union).normalize().unwrap(), expected);
        assert!(run(OverlayOp::Intersection).is_empty());
    }
}

#[test]
fn forced_late_member_withdrawal_readmits_surviving_marks_and_fields() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let area = parse("POLYGON ZM((0 0 99 999,0.25 0 99 999,0.5 0.625 99 999,0 0 99 999))");
    let line = parse("LINESTRING ZM(-1 1 10 14,2 1 40 17)");
    let point = parse("POINT ZM(0 1 50 15)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let far = parse("POINT ZM(4 4 7 13)");
    overlay(&[&area, &far], grid, OverlayOp::Union, CoordinateAxes::XYZM)
        .unwrap()
        .unwrap()
        .assert_exact_ring_area(0.5);
    let expected = parse("LINESTRING ZM(-1 1 10 14,0 1 35 15,2 1 40 17)");
    for inputs in [[&area, &line, &point], [&point, &line, &area]] {
        let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
        let plan = Plan::build(&source, grid, OverlayOp::Union)
            .unwrap()
            .unwrap();
        assert_eq!(plan.active_rings, [true]);
        let run = |op| {
            overlay(&inputs, grid, op, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
        };
        assert_eq!(run(OverlayOp::Union).normalize().unwrap(), expected);
        assert!(run(OverlayOp::Intersection).is_empty());
    }
}

#[test]
fn fixed_nonadjacent_return_shell_withdraws_without_marks() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    // U V U^-1 V^-1 L; reverse U is subdivided at (0,1).
    let area = parse(
        "POLYGON ZM((0 0 99 999,-2 0 99 999,-2 2 99 999,0 2 99 999,0 0 99 999,0 -2 99 999,-2 -2 99 999,-2 0 99 999,0 0 99 999,0 1 99 999,0 2 99 999,-2 2 99 999,-2 0 99 999,0 0 99 999,-2 0 99 999,-2 -2 99 999,0 -2 99 999,0 0 99 999,1.125 0 99 999,1 1 99 999,0.875 0.375 99 999,0 0 99 999))",
    );
    let line = parse("LINESTRING ZM(-3 1 10 14,3 1 40 17)");
    let strictness = crate::geometry::Strictness::Lenient;
    area.union(&line, strictness)
        .unwrap()
        .assert_exact_ring_area(5.0 / 16.0);
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    for inputs in [[&area, &line], [&line, &area]] {
        let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
        assert_eq!(InitialRings::inspect(&source, grid).unwrap().active, [true]);
        let run = |op| {
            overlay(&inputs, grid, op, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
        };
        assert_eq!(run(OverlayOp::Union).normalize().unwrap(), line);
        assert!(run(OverlayOp::Intersection).is_empty());
    }
}

#[test]
fn nonadjacent_fixed_inner_rim_restores_fill_without_marks() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let area = parse(
        "POLYGON ZM((-4 -4 10 14,4 -4 10 14,4 4 10 14,-4 4 10 14,-4 -4 10 14),(0 0 99 999,-2 0 99 999,-2 2 99 999,0 2 99 999,0 0 99 999,0 -2 99 999,-2 -2 99 999,-2 0 99 999,0 0 99 999,0 1 99 999,0 2 99 999,-2 2 99 999,-2 0 99 999,0 0 99 999,-2 0 99 999,-2 -2 99 999,0 -2 99 999,0 0 99 999,1.125 0 99 999,1 1 99 999,0.875 0.375 99 999,0 0 99 999))",
    );
    let line = parse("LINESTRING ZM(-3 1 10 14,3 1 40 17)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    area.union(&line, crate::geometry::Strictness::Lenient)
        .unwrap()
        .assert_exact_ring_area(64.0 - 5.0 / 16.0);
    let filled = parse("POLYGON ZM((-4 -4 10 14,4 -4 10 14,4 4 10 14,-4 4 10 14,-4 -4 10 14))")
        .normalize()
        .unwrap();
    let interior = parse("POINT ZM(1 0.4375 7 13)");
    let snapped = parse("POINT ZM(1 0 7 13)");
    assert!(
        area.intersection(&interior, crate::geometry::Strictness::Lenient)
            .unwrap()
            .is_empty()
    );
    for (probe, expected) in [(&line, &line), (&interior, &snapped)] {
        for inputs in [[&area, probe], [probe, &area]] {
            let run = |op| {
                overlay(&inputs, grid, op, CoordinateAxes::XYZM)
                    .unwrap()
                    .unwrap()
                    .normalize()
                    .unwrap()
            };
            assert_eq!(run(OverlayOp::Union), filled);
            assert_eq!(&run(OverlayOp::Intersection), expected);
        }
    }
}

#[test]
fn fixed_shell_withdrawal_accounts_for_all_dependent_holes() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let area = parse(
        "POLYGON ZM((0 0 99 999,-2 0 99 999,-2 2 99 999,0 2 99 999,0 0 99 999,0 -2 99 999,-2 -2 99 999,-2 0 99 999,0 0 99 999,0 1 99 999,0 2 99 999,-2 2 99 999,-2 0 99 999,0 0 99 999,-2 0 99 999,-2 -2 99 999,0 -2 99 999,0 0 99 999,1.125 0 99 999,1 1 99 999,0.875 0.375 99 999,0 0 99 999),(1 0.125 88 888,1.03125 0.125 88 888,1 0.1875 88 888,1 0.125 88 888),(-1.75 1.125 77 777,-0.625 1.125 77 777,-1.125 1.75 77 777,-1.75 1.125 77 777))",
    );
    let line = parse("LINESTRING ZM(-3 1 10 14,3 1 40 17)");
    let strictness = crate::geometry::Strictness::Lenient;
    area.union(&line, strictness)
        .unwrap()
        .assert_exact_ring_area(5.0 / 16.0 - 1.0 / 1024.0);
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    for inputs in [[&area, &line], [&line, &area]] {
        let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
        let plan = Plan::build(&source, grid, OverlayOp::Union)
            .unwrap()
            .unwrap();
        assert_eq!(plan.pieces().len(), 1);
        assert_eq!(plan.active_rings, [false, false, false]);
        let run = |op| {
            overlay(&inputs, grid, op, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
        };
        assert_eq!(run(OverlayOp::Union).normalize().unwrap(), line);
        assert!(run(OverlayOp::Intersection).is_empty());
    }
    let live = parse("POLYGON((0 0,4 0,4 4,0 4,0 0,0 -4,-4 -4,-4 0,0 0),(1 1,2 1,2 2,1 2,1 1))");
    let far = parse("POINT(5 5)");
    let expected = live.union(&far, strictness).unwrap().normalize().unwrap();
    expected.assert_exact_ring_area(31.0);
    for inputs in [[&live, &far], [&far, &live]] {
        assert_eq!(
            overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XY)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap(),
            expected
        );
    }
}

#[test]
fn literal_axis_identifies_signed_zero_without_merging_next_float() {
    let axis = LiteralAxis::common(XY::new(0.0, 1.0), XY::new(-0.0, 2.0)).unwrap();
    assert!(axis.contains(XY::new(-0.0, 5.0)));
    assert!(!axis.contains(XY::new(0.0_f64.next_up(), 5.0)));
}

#[test]
fn opposite_current_signs_do_not_cancel_distinct_occupied_cells() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let area = parse("POLYGON((0 0,2 0,2 2,0 2,0 0,0 -2,-2 -2,-2 0,0 0))");
    let far = parse("POINT(4 4)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let strictness = crate::geometry::Strictness::Lenient;
    let expected = area.union(&far, strictness).unwrap().normalize().unwrap();
    expected.assert_exact_ring_area(8.0);
    for inputs in [[&area, &far], [&far, &area]] {
        let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
        assert_eq!(
            InitialRings::inspect(&source, grid)
                .unwrap()
                .fixed_currents
                .len(),
            1
        );
        assert_eq!(
            overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XY)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap(),
            expected
        );
    }
}

#[test]
fn original_inventory_closes_after_independent_premark_withdrawal() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let area =
        parse("POLYGON ZM((0 0 99 999,1.125 0 99 999,1 1 99 999,0.875 0.375 99 999,0 0 99 999))");
    let line = parse("LINESTRING ZM(1 -2 10 14,2 2 42 22)");
    let inputs = [&area, &line];
    let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let mut budget = ExpansionBudget::new("union", "withheld withdrawal control");
    let full = super::super::partition_unique_segments::<false>(
        &source.unique,
        &source.provenance,
        &[],
        &mut budget,
    )
    .unwrap();
    let layout = std::rc::Rc::new(
        source_layout(&source, &full, &prepare_original_drawing(&full).unwrap()).unwrap(),
    );
    let mut prepared = Some(PreparedSource {
        full,
        drawing: None,
        evidence: RimEvidence::without_proof(1),
    });
    let original = Plan::admit(
        &source,
        grid,
        &[],
        AdmissionSource::Initial(&mut prepared),
        Some(layout),
        vec![true],
        &mut budget,
    )
    .unwrap()
    .unwrap();
    assert!(original.atoms.iter().any(|atom| {
        atom.knots.iter().any(|knot| {
            knot.site == XY::new(1., 0.) && matches!(knot.source, KnotSource::ForeignMark)
        })
    }));
    // Withholding the pre-mark proof for this diagnostic does not force
    // a native rejection: the existing late withdrawal still readmits
    // the original straight line.
    assert_eq!(
        original
            .draw(&source, OverlayOp::Union, CoordinateAxes::XYZM)
            .unwrap()
            .unwrap()
            .normalize()
            .unwrap(),
        line.normalize().unwrap()
    );
    let actual = Plan::build(&source, grid, OverlayOp::Union)
        .unwrap()
        .unwrap();
    assert_eq!(actual.active_rings, [false]);
    assert!(actual.original_inventory_closed(&source).unwrap());
    assert_eq!(
        overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XYZM)
            .unwrap()
            .unwrap()
            .normalize()
            .unwrap(),
        line.normalize().unwrap()
    );
    assert!(
        overlay(&inputs, grid, OverlayOp::Intersection, CoordinateAxes::XYZM)
            .unwrap()
            .unwrap()
            .is_empty()
    );
}

#[test]
fn fixed_noncollinear_shell_withdraws_without_donating_line_marks() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let shells = [
        parse("POLYGON ZM((0 0 99 999,1.125 0 99 999,1 1 99 999,0.875 0.375 99 999,0 0 99 999))"),
        parse("POLYGON ZM((0 0 99 999,0.875 0.375 99 999,1 1 99 999,1.125 0 99 999,0 0 99 999))"),
    ];
    let point = parse("POINT ZM(0 0 7 13)");
    let line = parse("LINESTRING ZM(-1 1 10 14,2 1 40 17)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    for area in &shells {
        area.assert_exact_ring_area(5.0 / 16.0);
        for probe in [&point, &line] {
            for inputs in [[area, probe], [probe, area]] {
                assert_eq!(
                    overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XYZM)
                        .unwrap()
                        .unwrap()
                        .normalize()
                        .unwrap(),
                    probe.normalize().unwrap()
                );
                assert!(
                    overlay(&inputs, grid, OverlayOp::Intersection, CoordinateAxes::XYZM)
                        .unwrap()
                        .unwrap()
                        .is_empty()
                );
            }
        }
    }
    // The lower outbound chord has no station at x=1, but its return
    // traverses that literal. The directed chains are still equal.
    let unequal = parse("POLYGON((0 0,2.125 0,2 1,1.875 0.375,1 -0.125,0 0))");
    let source = ExactSourceInventory::from_shapes(&[&unequal]).unwrap();
    assert_eq!(InitialRings::inspect(&source, grid).unwrap().active, [
        false
    ]);
}

#[test]
fn noncollinear_retrace_with_same_stored_sites_can_have_a_live_lobe() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let fixed = parse("POLYGON((0 0,0.25 0,0.5 0.5,0 0,-2 0,0 0))");
    let raised = parse("POLYGON((0 0,0.25 0,0.5 0.625,0 0,-2 0,0 0))");
    let far = parse("POINT(3 3)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let source = ExactSourceInventory::from_shapes(&[&fixed]).unwrap();
    assert_eq!(InitialRings::inspect(&source, grid).unwrap().active, [
        false
    ]);
    let source = ExactSourceInventory::from_shapes(&[&raised]).unwrap();
    assert_eq!(InitialRings::inspect(&source, grid).unwrap().active, [true]);
    for inputs in [[&raised, &far], [&far, &raised]] {
        overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XY)
            .unwrap()
            .unwrap()
            .assert_exact_ring_area(0.5);
    }
}

#[test]
fn nonaxial_withdrawn_shell_leaves_no_grid_marks() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let triangle = parse("POLYGON ZM((0 0 99 999,0.25 0 99 999,0.5 0.5 99 999,0 0 99 999))");
    let point = parse("POINT ZM(0 0 7 13)");
    let diagonal = parse("LINESTRING ZM(-1 -1 10 14,2 2 40 17)");
    let horizontal = parse("LINESTRING ZM(0 1 10 14,2 1 40 17)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    triangle.assert_exact_ring_area(1.0 / 16.0);
    assert!(!triangle.intersects(&horizontal).unwrap());
    let reverse = parse("POLYGON ZM((0 0 99 999,0.5 0.5 99 999,0.25 0 99 999,0 0 99 999))");
    for shell in [&triangle, &reverse] {
        for probe in [&point, &horizontal, &diagonal] {
            for inputs in [[shell, probe], [probe, shell]] {
                let union = overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XYZM)
                    .unwrap()
                    .unwrap()
                    .normalize()
                    .unwrap();
                assert_eq!(union, probe.normalize().unwrap());
                assert!(
                    overlay(&inputs, grid, OverlayOp::Intersection, CoordinateAxes::XYZM)
                        .unwrap()
                        .unwrap()
                        .is_empty()
                );
            }
        }
    }
}

#[test]
fn nonaxial_shell_with_an_optional_third_site_stays_eligible() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let point = parse("POINT ZM(3 3 7 13)");
    let shells = [
        parse("POLYGON ZM((0 0 99 999,0.25 0 99 999,0.5 0.625 99 999,0 0 99 999))"),
        parse("POLYGON ZM((0 0 99 999,0.5 0.625 99 999,0.25 0 99 999,0 0 99 999))"),
    ];
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let expected = parse("GEOMETRYCOLLECTION ZM(POINT ZM(3 3 7 13),POLYGON ZM((0 0 99 999,1 1 99 999,0 1 99 999,0 0 99 999)))").normalize().unwrap();
    for shell in &shells {
        for inputs in [[shell, &point], [&point, shell]] {
            assert_eq!(
                overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XYZM)
                    .unwrap()
                    .unwrap()
                    .normalize()
                    .unwrap(),
                expected
            );
        }
    }
}

#[test]
fn vanished_shell_cannot_supply_line_or_point_support() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let thin = parse("POLYGON((0 0.1,3 0.1,3 0.4,0 0.4,0 0.1))");
    let mixed = parse(
        "GEOMETRYCOLLECTION(POLYGON((0 0.1,3 0.1,3 0.4,0 0.4,0 0.1)),LINESTRING(0 0,1 0),POINT(2 0))",
    );
    let probes = parse("MULTIPOINT((0 0),(2 0),(3 0))");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    assert!(
        overlay(
            &[&thin, &probes],
            grid,
            OverlayOp::Intersection,
            CoordinateAxes::XY
        )
        .unwrap()
        .unwrap()
        .is_empty()
    );
    for pair in [[&mixed, &probes], [&probes, &mixed]] {
        assert_eq!(
            overlay(&pair, grid, OverlayOp::Intersection, CoordinateAxes::XY)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap(),
            parse("MULTIPOINT((0 0),(2 0))")
        );
    }
}

#[test]
fn surviving_polygons_can_share_only_an_edge_with_both_fields() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let a = parse("POLYGON Z((0 0 10,2 0 10,2 2 10,0 2 10,0 0 10))");
    let b = parse("POLYGON Z((2 0 30,2 2 30,4 2 30,4 0 30,2 0 30))");
    let expected = parse("LINESTRING Z(2 0 20,2 2 20)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    for pair in [[&a, &b], [&b, &a]] {
        assert_eq!(
            overlay(&pair, grid, OverlayOp::Intersection, CoordinateAxes::XYZ)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap(),
            expected
        );
    }
}

#[test]
fn zero_winding_retrace_has_no_phantom_polygon_field() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let a = parse("POLYGON Z((0 0 900,2 0 900,0 2 900,2 0 900,0 0 900))");
    let probe = parse("POINT Z(2 0 10)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    assert!(
        overlay(
            &[&a, &probe],
            grid,
            OverlayOp::Intersection,
            CoordinateAxes::XYZ
        )
        .unwrap()
        .unwrap()
        .is_empty()
    );
    assert_eq!(
        overlay(&[&a, &probe], grid, OverlayOp::Union, CoordinateAxes::XYZ)
            .unwrap()
            .unwrap(),
        probe
    );
}

#[test]
fn snapped_neck_retrace_selects_two_faces_not_a_bridge() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let a = parse("POLYGON((0 0,2 0,2 0.9,4 0.9,4 0,6 0,6 2,4 2,4 1.1,2 1.1,2 2,0 2,0 0))");
    let probes = parse("MULTIPOINT((1 1),(3 1),(5 1))");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    for pair in [[&a, &probes], [&probes, &a]] {
        assert_eq!(
            overlay(&pair, grid, OverlayOp::Intersection, CoordinateAxes::XY)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap(),
            parse("MULTIPOINT((1 1),(5 1))")
        );
    }
    let apart = parse("POINT(10 10)");
    let out = overlay(
        &[&a, &apart],
        grid,
        OverlayOp::Difference,
        CoordinateAxes::XY,
    )
    .unwrap()
    .unwrap();
    assert!(matches!(out, Shape::MultiPolygon(_)));
}

#[test]
fn shell_minus_hole_preserves_live_holes_and_discards_empty_members() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let a = parse("POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,3 1,3 3,1 3,1 1))");
    let probes = parse("MULTIPOINT((0 0),(1 1),(2 2),(4 4))");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let expected = parse("MULTIPOINT((0 0),(1 1),(4 4))");
    for pair in [[&a, &probes], [&probes, &a]] {
        assert_eq!(
            overlay(&pair, grid, OverlayOp::Intersection, CoordinateAxes::XY)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap(),
            expected
        );
    }
    let cancels = parse(
        "POLYGON Z((0 0 900,4 0 900,4 4 900,0 4 900,0 0 900),(0.1 0.1 900,3.9 0.1 900,3.9 3.9 900,0.1 3.9 900,0.1 0.1 900))",
    );
    let line = parse("LINESTRING Z(0 0 11,4 0 12)");
    assert_eq!(
        overlay(
            &[&cancels, &line],
            grid,
            OverlayOp::Union,
            CoordinateAxes::XYZ
        )
        .unwrap()
        .unwrap()
        .normalize()
        .unwrap(),
        line
    );
}

#[test]
fn certified_ring_alternatives_can_change_collapse_and_selected_area() {
    let a = crate::io::parse_wkt(
        "POLYGON((0 0,0.25 0.125,1 0.625,2 -1,0 0),(0 0,0.375 0,1 0.625,2 -1,0 0))",
    )
    .unwrap();
    let shapes = [&a];
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let source = ExactSourceInventory::from_shapes(&shapes).unwrap();
    let routed = |start: XY| {
        let mut plan = Plan::build(&source, grid, OverlayOp::Union)
            .unwrap()
            .unwrap();
        let atom = plan
            .atoms
            .iter_mut()
            .find(|atom| atom.carrier.start == start && atom.carrier.end == XY::new(1.0, 0.625))
            .expect("disputed original edge");
        let lo = &atom.interval[0];
        let hi = &atom.interval[1];
        let interval = if lo.try_cmp(hi).unwrap().is_lt() {
            [lo, hi]
        } else {
            [hi, lo]
        };
        let PlanarCellContact::Witness(clock) = grid
            .contact(atom.carrier, interval, XY::new(1.0, 0.0))
            .unwrap()
        else {
            panic!("independent enumerated alternative has no source witness");
        };
        let Visit { site, .. } = Visit::on_source(atom.carrier, clock.clone(), grid).unwrap();
        let t = clock
            .try_subtract(lo)
            .unwrap()
            .try_quotient(&hi.try_subtract(lo).unwrap())
            .unwrap();
        atom.knots.insert(1, Knot {
            site,
            clock: KnotClock::Fixed(t),
            source: KnotSource::Recovery,
        });
        plan.draw(&source, OverlayOp::Union, CoordinateAxes::XY)
            .unwrap()
    };
    assert!(
        matches!(routed(XY::new(0.25,0.125)),Err(DrawingConflict::AreaLoss(loss)) if loss.missing==[0])
    );
    let kept = routed(XY::new(0.375, 0.0)).unwrap().normalize().unwrap();
    assert_eq!(
        kept,
        crate::io::parse_wkt("POLYGON((0 0,1 0,1 1,0 0))")
            .unwrap()
            .normalize()
            .unwrap()
    );
}

#[test]
fn source_piece_occupancy_does_not_require_positive_route_orientation() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let area = parse("POLYGON((1.0625 0.25,1.125 0.3125,-0.1875 1.375,1.0625 0.25))");
    let reverse = parse("POLYGON((1.0625 0.25,-0.1875 1.375,1.125 0.3125,1.0625 0.25))");
    let expected = parse("POLYGON((1 0,1 1,0 1,1 0))").normalize().unwrap();
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    for polygon in [&area, &reverse] {
        let source = ExactSourceInventory::from_shapes(&[polygon]).unwrap();
        let plan = Plan::build(&source, grid, OverlayOp::Union)
            .unwrap()
            .unwrap();
        // The independent word oracle finds opposite signed degrees when
        // the optional (1,1) is carried by either of the two source sides.
        for (id, atom) in plan
            .atoms
            .iter()
            .enumerate()
            .filter(|(_, atom)| atom.knots[0].site != atom.knots.last().unwrap().site)
        {
            let mut candidate = Plan::build(&source, grid, OverlayOp::Union)
                .unwrap()
                .unwrap();
            let Some(knot) = LinkCursor::new(&plan, id, 0)
                .unwrap()
                .advance(&plan)
                .unwrap()
            else {
                panic!("missing legal detour on {:?}", atom.carrier);
            };
            assert_eq!(knot.site, XY::new(1.0, 1.0));
            candidate.atoms[id].knots.insert(1, knot);
            assert_eq!(
                candidate
                    .draw(&source, OverlayOp::Union, CoordinateAxes::XY)
                    .unwrap()
                    .unwrap()
                    .normalize()
                    .unwrap(),
                expected
            );
        }
        assert_eq!(
            overlay(&[polygon], grid, OverlayOp::Union, CoordinateAxes::XY)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap(),
            expected
        );
    }
    let forced = parse("POLYGON((-0.4375 -0.4375,1.4375 0.5625,0.5625 0.4375,-0.4375 -0.4375))");
    assert!(
        overlay(&[&forced], grid, OverlayOp::Union, CoordinateAxes::XY)
            .unwrap()
            .unwrap()
            .is_empty()
    );
}

#[test]
fn dropped_nonaxial_hole_does_not_demand_proof_for_dead_shell() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let dead = parse(
        "POLYGON Z((0 0.125 99,4 0.125 99,4 0.375 99,0 0.375 99,0 0.125 99),(1 0 99,2 0 99,2 1 99,1 1 99,1 0 99))",
    );
    let line = parse("LINESTRING Z(0 0 7,4 0 7)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    for operands in [[&dead, &line], [&line, &dead]] {
        assert_eq!(
            overlay(&operands, grid, OverlayOp::Union, CoordinateAxes::XYZ)
                .unwrap()
                .unwrap(),
            line
        );
    }
}

#[test]
fn finite_repair_does_not_walk_a_later_independent_carrier() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let a = parse("LINESTRING ZM(0.375 0 10 13,1 0.625 10 13)");
    let expected = parse("MULTIPOINT ZM((0 0 15 13),(1 1 15 13))")
        .normalize()
        .unwrap();
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let op = OverlayOp::Intersection;
    for end in [16, 4096] {
        let wkt = format!(
            "GEOMETRYCOLLECTION ZM(LINESTRING ZM(0.375 0.0625 20 13,1 0.6875 20 13),LINESTRING ZM(10 11 3 -9,{end} 11 5 -7))"
        );
        let b = crate::io::parse_wkt(&wkt).unwrap();
        for operands in [[&a, &b], [&b, &a]] {
            let source = ExactSourceInventory::from_shapes(&operands).unwrap();
            let mut plan = Plan::build(&source, grid, op).unwrap().unwrap();
            assert!(matches!(
                plan.draw(&source, op, CoordinateAxes::XYZM).unwrap(),
                Err(DrawingConflict::UnbackedRun(_))
            ));
            LITERAL_STEPS.with(|steps| steps.set(0));
            // Exercise finite recourse itself; the accelerator can solve
            // the same local conflict before visiting the finite owner.
            let out = plan
                .finite_words(
                    &source,
                    op,
                    CoordinateAxes::XYZM,
                    &plan.confined_ports(&source).unwrap(),
                    &mut |_| Ok(None),
                )
                .unwrap()
                .unwrap();
            assert_eq!(LITERAL_STEPS.with(std::cell::Cell::get), 1);
            assert_eq!(out.normalize().unwrap(), expected);
        }
    }
}

#[test]
fn restoration_profile_requires_a_witness_from_every_other_member() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let retiring = parse(
        "POLYGON((0 0,0.25 0.125,0.625 0.375,1 0.625,2 -1,0 0),(0 0,0.375 0,1 0.625,2 -1,0 0))",
    );
    // The live southwest piece has area 2. The other positive source
    // lobe snaps to a retrace, not an open witness. Keep their original
    // identities distinct even though both have the same member owner.
    let partial = parse("POLYGON((8 8,8.25 8,8.5 8.5,8 8,6 8,8 6,8 8))");
    let point = parse("POINT(16 16)");
    let source = ExactSourceInventory::from_shapes(&[&retiring, &partial, &point]).unwrap();
    let plan = Plan::build(
        &source,
        PlanarGrid::new((1., 1.), (0., 0.)),
        OverlayOp::Union,
    )
    .unwrap()
    .unwrap();
    assert!(matches!(plan.phase, PiecePhase::Eligible(_)));
    let [lost, first, second] = plan.pieces() else {
        panic!("one target and two original survivor labels")
    };
    assert_eq!([lost.polygon, first.polygon, second.polygon], [0, 1, 1]);
    for id in [1, 2] {
        let loss = AreaLoss {
            missing: vec![0, id],
            zero_windings_only: true,
        };
        assert!(plan.restoring_profile_is_fixed(&source, &loss, &[0]));
    }
    let unwitnessed = AreaLoss {
        missing: vec![0, 1, 2],
        zero_windings_only: true,
    };
    assert!(!plan.restoring_profile_is_fixed(&source, &unwitnessed, &[0]));
}

#[test]
fn restoring_member_cannot_borrow_a_neighbor_owned_turn() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let area = parse("POLYGON((0 0,0.25 0.125,1 0.625,2 -1,0 0),(0 0,0.375 0,1 0.625,2 -1,0 0))");
    // Disjoint in the exact source plane, but its left-bottom vertex
    // supplies R=(1,0) within both disputed source affine preimages.
    let neighbor = parse("POLYGON((1.375 0.25,2.25 0.25,2.25 1.25,1.375 1.25,1.375 0.25))");
    assert!(
        area.intersection(&neighbor, crate::geometry::Strictness::Lenient)
            .unwrap()
            .is_empty()
    );
    let point = parse("POINT(8 8)");
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let inputs = [&area, &neighbor, &point];
    let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
    let plan = Plan::build(&source, grid, OverlayOp::Union)
        .unwrap()
        .unwrap();
    let PiecePhase::Eligible(original) = &plan.phase else {
        panic!("test needs original admission")
    };
    let (id, piece) = plan
        .pieces()
        .iter()
        .enumerate()
        .find(|(_, piece)| piece.polygon == 0)
        .unwrap();
    let own = plan.authored_mark_sites(&source, 0).unwrap();
    let foreign = plan.authored_mark_sites(&source, 1).unwrap();
    let turn = PointKey::new(XY::new(1., 0.));
    assert!(foreign.contains(&turn));
    assert!(!own.contains(&turn));
    assert!(plan.piece_chain_is_fixed(id).unwrap());
    assert!(
        !plan
            .piece_chain_stable_on_points(
                &source,
                &original.full,
                piece,
                false,
                &std::collections::BTreeSet::new(),
                Some(&own)
            )
            .unwrap()
    );
    let selected = overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XY)
        .unwrap()
        .unwrap();
    let expected = parse("GEOMETRYCOLLECTION(POINT(8 8),POLYGON((1 0,2 0,2 1,1 1,1 0)))");
    assert_eq!(selected.normalize().unwrap(), expected.normalize().unwrap());
    let restored = overlay(&[&area, &point], grid, OverlayOp::Union, CoordinateAxes::XY)
        .unwrap()
        .unwrap();
    restored.assert_exact_ring_area(0.5);
}

#[test]
fn finite_areal_words_prefer_preserved_piece_even_for_empty_boolean_output() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    // SH37263 independent exact word oracle: 64 word tuples, eight
    // authorized; reconstructed input area is either 0 or 1/2. The
    // zero case is dominated even if the final Boolean output is Empty.
    let area = parse("POLYGON((0 0,0.25 0.125,1 0.625,2 -1,0 0),(0 0,0.375 0,1 0.625,2 -1,0 0))");
    let cleaned = parse(
        "GEOMETRYCOLLECTION(POLYGON((0 0,0.25 0.125,1 0.625,2 -1,0 0),(0 0,0.375 0,1 0.625,2 -1,0 0)),LINESTRING(6 6,6.125 6))",
    );
    let point = parse("POINT(10 10)");
    let wanted = parse("GEOMETRYCOLLECTION(POINT(10 10),POLYGON((0 0,1 0,1 1,0 0)))")
        .normalize()
        .unwrap();
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    for (area, has_cleanup) in [(&area, false), (&cleaned, true)] {
        area.assert_exact_ring_area(13.0 / 128.0);
        for pair in [[area, &point], [&point, area]] {
            let source = ExactSourceInventory::from_shapes(&pair).unwrap();
            for op in [OverlayOp::Union, OverlayOp::Intersection] {
                let mut plan = Plan::build(&source, grid, op).unwrap().unwrap();
                assert_eq!(plan.cleaned_ancestry().is_some(), has_cleanup);
                let got = plan
                    .finite_words(
                        &source,
                        op,
                        CoordinateAxes::XY,
                        &plan.confined_ports(&source).unwrap(),
                        &mut |_| Ok(None),
                    )
                    .unwrap()
                    .unwrap()
                    .normalize()
                    .unwrap();
                if op == OverlayOp::Union {
                    assert_eq!(got, wanted);
                } else {
                    assert!(got.is_empty());
                }
                // The chosen pre-Boolean source word still carries a routed
                // visit at (1,0), even when the selected output is Empty.
                assert!(plan.atoms.iter().any(|atom| {
                    atom.knots.iter().any(|knot| {
                        knot.site == XY::new(1.0, 0.0)
                            && matches!(knot.source, KnotSource::Recovery)
                    })
                }));
            }
        }
    }
}

#[test]
fn original_operand_preserves_area_before_boolean_selection() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let polygon =
        parse("POLYGON((0 0,0.25 0.125,1 0.625,2 -1,0 0),(0 0,0.375 0,1 0.625,2 -1,0 0))");
    let reversed =
        parse("POLYGON((0 0,2 -1,1 0.625,0.25 0.125,0 0),(0 0,2 -1,1 0.625,0.375 0,0 0))");
    let apart = parse("POINT(10 10)");
    let expected = parse("GEOMETRYCOLLECTION(POINT(10 10), POLYGON((0 0,1 0,1 1,0 0)))")
        .normalize()
        .unwrap();
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    for area in [&polygon, &reversed] {
        for pair in [[area, &apart], [&apart, area]] {
            let run = |op| {
                overlay(&pair, grid, op, CoordinateAxes::XY)
                    .unwrap()
                    .unwrap()
                    .normalize()
                    .unwrap()
            };
            assert_eq!(run(OverlayOp::Union), expected);
            assert!(run(OverlayOp::Intersection).is_empty());
        }
    }
}

#[test]
fn two_site_diagonal_lobe_does_not_open_unrelated_route_search() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let rings = [
        "POLYGON ZM((0 0 7 13,0.25 0 99 999,0.5 0.5 101 1001,0 0 7 13,-2 0 11 -5,0 -2 17 37,0 0 7 13))",
        "POLYGON ZM((0 0 7 13,0 -2 17 37,-2 0 11 -5,0 0 7 13,0.5 0.5 101 1001,0.25 0 99 999,0 0 7 13))",
    ];
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    for ring in rings {
        let area = parse(ring);
        area.assert_exact_ring_area(2.0625);
        for end in [12, 15] {
            let line =
                crate::io::parse_wkt(&format!("LINESTRING ZM(10 11 3 -9,{end} 11 5 -7)")).unwrap();
            let want = crate::io::parse_wkt(&format!("GEOMETRYCOLLECTION(POLYGON Z((0 0 37.666666666666664,-2 0 11,0 -2 17,0 0 37.666666666666664)),LINESTRING ZM(10 11 3 -9,{end} 11 5 -7))")).unwrap().normalize().unwrap();
            for inputs in [[&area, &line], [&line, &area]] {
                let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
                let plan = Plan::build(&source, grid, OverlayOp::Union)
                    .unwrap()
                    .unwrap();
                assert_eq!(plan.pieces().len(), 2);
                LITERAL_STEPS.with(|n| n.set(0));
                let actual = plan
                    .draw(&source, OverlayOp::Union, CoordinateAxes::XYZM)
                    .unwrap()
                    .unwrap();
                assert_eq!(LITERAL_STEPS.with(std::cell::Cell::get), 2);
                assert_eq!(actual.normalize().unwrap(), want);
                LITERAL_STEPS.with(|n| n.set(0));
                assert_eq!(
                    overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XYZM)
                        .unwrap()
                        .unwrap()
                        .normalize()
                        .unwrap(),
                    want
                );
                assert_eq!(LITERAL_STEPS.with(std::cell::Cell::get), 2);
            }
        }
    }
}

#[test]
fn off_chord_literal_prevents_certifying_diagonal_lobe_loss() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let distant = parse("LINESTRING ZM(10 11 3 -9,15 11 5 -7)");
    let lobe = parse(
        "POLYGON ZM((0 0 7 13,0.25 0 7 13,0.5 0.625 7 13,0 0 7 13,-2 0 7 13,0 -2 7 13,0 0 7 13))",
    );
    let reverse = parse(
        "POLYGON ZM((0 0 7 13,0 -2 7 13,-2 0 7 13,0 0 7 13,0.5 0.625 7 13,0.25 0 7 13,0 0 7 13))",
    );
    let expected = parse("GEOMETRYCOLLECTION ZM(MULTIPOLYGON ZM(((0 0 7 13,1 1 7 13,0 1 7 13,0 0 7 13)),((0 0 7 13,-2 0 7 13,0 -2 7 13,0 0 7 13))),LINESTRING ZM(10 11 3 -9,15 11 5 -7))").normalize().unwrap();
    for polygon in [&lobe, &reverse] {
        for inputs in [[polygon, &distant], [&distant, polygon]] {
            let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
            let plan = Plan::build(&source, grid, OverlayOp::Union)
                .unwrap()
                .unwrap();
            let small = plan
                .pieces()
                .iter()
                .position(|piece| {
                    piece.boundary.iter().any(|&(atom, _)| {
                        let carrier = plan.atoms[atom].carrier;
                        [carrier.start, carrier.end]
                            .iter()
                            .any(|p| p.x > 0.0 && p.y > 0.0)
                    })
                })
                .unwrap();
            // Raising C moves the y wall before the x wall. One source
            // side can visit (0,1) while the other takes the diagonal.
            assert!(!plan.piece_chain_is_fixed(small).unwrap());
            assert_eq!(
                overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XYZM)
                    .unwrap()
                    .unwrap()
                    .normalize()
                    .unwrap(),
                expected
            );
        }
    }
}

#[test]
fn fixed_zero_winding_piece_does_not_open_unrelated_route_search() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let shapes = [
        // The first lobe is confined to one literal.
        parse(
            "POLYGON ZM((0 0 7 13,0.25 0 99 999,0 0.25 99 999,0 0 7 13,-2 0 11 -5,0 -2 17 37,0 0 7 13))",
        ),
        // This first lobe is not confined to an axis. Its diagonally
        // authored sides necessarily retrace the same two axial links.
        parse(
            "POLYGON ZM((0 0 7 13,1.125 0 99 999,1 1 99 999,0.875 0.375 99 999,0 0 7 13,-2 0 11 -5,0 -2 17 37,0 0 7 13))",
        ),
    ];
    let sparse = parse("LINESTRING ZM(10 11 3 -9,1099511627776 11 5 -7)");
    let expected = [
        // The closure aliases the start, but the return after the lobe
        // is distinct. Two 7/13 and two 99/999 origin records yield
        // Z=53 and disagree on M, so only the polygon drops M.
        parse(
            "GEOMETRYCOLLECTION(POLYGON Z((0 0 53,-2 0 11,0 -2 17,0 0 53)),LINESTRING ZM(10 11 3 -9,1099511627776 11 5 -7))",
        ),
        // The three other lobe vertices round to (1,0), (1,1),
        // (1,0), none of which is selected. Both origin records agree.
        parse(
            "GEOMETRYCOLLECTION(POLYGON ZM((0 0 7 13,-2 0 11 -5,0 -2 17 37,0 0 7 13)),LINESTRING ZM(10 11 3 -9,1099511627776 11 5 -7))",
        ),
    ];
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    for (shape, expected) in shapes.iter().zip(expected) {
        let expected = expected.normalize().unwrap();
        assert!(shape.area() > 2.0);
        for inputs in [[shape, &sparse], [&sparse, shape]] {
            let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
            let plan = Plan::build(&source, grid, OverlayOp::Union)
                .unwrap()
                .unwrap();
            assert_eq!(plan.pieces().len(), 2);
            assert!(plan.pieces().iter().all(|piece| piece.polygon == 0));
            assert!(plan.cleaned_ancestry().is_none());
            // The surviving lobe has a nonaxial diagonal. The bound
            // belongs only to the absent piece, not to the whole plan.
            assert_eq!(
                plan.draw(&source, OverlayOp::Union, CoordinateAxes::XYZM)
                    .unwrap()
                    .unwrap()
                    .normalize()
                    .unwrap(),
                expected,
            );
            let run = |op| {
                overlay(&inputs, grid, op, CoordinateAxes::XYZM)
                    .unwrap()
                    .unwrap()
                    .normalize()
                    .unwrap()
            };
            assert_eq!(run(OverlayOp::Union), expected);
            assert!(run(OverlayOp::Intersection).is_empty());
        }
    }
}

#[test]
fn diagonal_separator_attachments_are_exact_proof_only() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let shapes = [
        parse(
            "POLYGON Z((0 0 7,4 2 7,4 6 7,0 4 7,0 0 7),(0.75 0.375 999,1.25 0.625 999,1.25 4.625 999,0.75 4.375 999,0.75 0.375 999))",
        ),
        parse(
            "POLYGON Z((0 0 7,0 4 7,4 6 7,4 2 7,0 0 7),(0.75 0.375 999,0.75 4.375 999,1.25 4.625 999,1.25 0.625 999,0.75 0.375 999))",
        ),
    ];
    let line = parse("LINESTRING Z(6 0 21,7 0 22)");
    let point = parse("POINT Z(7 2 30)");
    let want = parse("GEOMETRYCOLLECTION Z(POLYGON Z((0 0 7,4 2 7,4 6 7,0 4 7,0 0 7)),LINESTRING Z(6 0 21,7 0 22),POINT Z(7 2 30))").normalize().unwrap();
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let source_gap = parse("LINESTRING(1 0.75,1 4.25)");
    for area in &shapes {
        area.assert_exact_ring_area(14.0);
        assert!(!area.intersects(&source_gap).unwrap());
        for inputs in [[area, &line, &point], [&point, &line, area]] {
            let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
            let plan = Plan::build(&source, grid, OverlayOp::Union)
                .unwrap()
                .unwrap();
            assert_eq!(plan.pieces().len(), 2);
            assert!(plan.atoms.iter().all(|atom| atom.knots.len() == 2));
            let out = overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XYZ)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap();

            assert!(out.intersects(&source_gap).unwrap());
            assert_eq!(out, want);
        }
    }
}

#[test]
fn dormant_separator_vertex_can_slide_without_becoming_a_drawn_station() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let shapes = [
        parse(
            "POLYGON ZM((0 0 7 31,4 5 11 -4,4 9 13 37,0 4 17 71,0 0 7 31),(0.875 1.09375 99 999,1.125 1.40625 99 999,1.125 1.4375 99 999,1.125 5.40625 99 999,0.875 5.09375 99 999,0.875 1.09375 99 999))",
        ),
        parse(
            "POLYGON ZM((0 0 7 31,0 4 17 71,4 9 13 37,4 5 11 -4,0 0 7 31),(0.875 1.09375 99 999,0.875 5.09375 99 999,1.125 5.40625 99 999,1.125 1.4375 99 999,1.125 1.40625 99 999,0.875 1.09375 99 999))",
        ),
    ];
    let apart = parse("POINT ZM(1 0 41 -19)");
    let expected = parse("GEOMETRYCOLLECTION ZM(POINT ZM(1 0 41 -19),POLYGON ZM((0 0 7 31,4 5 11 -4,4 9 13 37,0 4 17 71,0 0 7 31)))").normalize().unwrap();
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    for area in &shapes {
        area.assert_exact_ring_area(15.0);
        for inputs in [[area, &apart], [&apart, area]] {
            let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
            let plan = Plan::build(&source, grid, OverlayOp::Union)
                .unwrap()
                .unwrap();
            assert_eq!(plan.pieces().len(), 2);
            assert!(plan.cleaned_ancestry().is_some());
            assert!(plan.atoms.iter().all(|atom| atom.knots.len() == 2));
            // Both bottom attachments meet x=1 at y=1.25. The dormant
            // vertex also lies in row 1, but follows the right attachment
            // and so cannot be pinned at the row's literal centre.
            assert_eq!(
                plan.draw(&source, OverlayOp::Union, CoordinateAxes::XYZM)
                    .unwrap()
                    .unwrap()
                    .normalize()
                    .unwrap(),
                expected,
            );
            let run = |operation| {
                overlay(&inputs, grid, operation, CoordinateAxes::XYZM)
                    .unwrap()
                    .unwrap()
                    .normalize()
                    .unwrap()
            };
            assert_eq!(run(OverlayOp::Union), expected);
            assert!(run(OverlayOp::Intersection).is_empty());
        }
    }
}

#[test]
fn order_blocked_live_pin_recovers_without_scanning_unrelated_grid_visits() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let area = parse(
        "POLYGON ZM((0 -0.125 7 31,2 2.875 39 -33,2 6.875 43 71,0 3.875 11 5,0 -0.125 7 31),(0.9375 1.28125 99 999,1.0625 1.46875 99 999,1.0625 1.484375 99 999,1.0625 5.46875 99 999,0.9375 5.28125 99 999,0.9375 1.28125 99 999))",
    );
    let apart = parse("POINT ZM(3 0 5 -9)");
    // This disjoint axial line contributes to the Union, but cannot
    // help move either separator attachment. Loading its optional unit
    // stations before trying the local repair is not viable.
    let sparse = parse("LINESTRING ZM(10 11 17 -9,1099511627776 11 23 -7)");
    let inputs = [&area, &apart, &sparse];
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
    let plan = Plan::build(&source, grid, OverlayOp::Union)
        .unwrap()
        .unwrap();
    assert_eq!(plan.pieces().len(), 2);
    // The lower attachment pins y=1.5 on the initial chord. Its
    // dormant successor must stay strictly below that wall; the
    // actionable conflict belongs to the lower original link.
    let Err(DrawingConflict::Unfinished(items)) = plan
        .draw(&source, OverlayOp::Union, CoordinateAxes::XYZM)
        .unwrap()
    else {
        panic!("expected a live attachment to repair");
    };
    assert!(!items.is_empty());
    for item in items {
        let carrier = *source.source_segment_at(item.occurrence.root);
        assert_eq!(carrier.start, XY::new(0.0, -0.125));
        assert_eq!(carrier.end, XY::new(2.0, 2.875));
        assert!(item.clock.is_some());
    }
    // The bend is visited at the first original shell/hole contact
    // (t=15/32): Z=7+32t and M=31-64t. Removed hole fields do not vote.
    let expected = parse("GEOMETRYCOLLECTION ZM(POINT ZM(3 0 5 -9),LINESTRING ZM(10 11 17 -9,1099511627776 11 23 -7),POLYGON ZM((0 0 7 31,1 1 22 1,2 3 39 -33,2 7 43 71,0 4 11 5,0 0 7 31)))").normalize().unwrap();
    for inputs in [inputs, [&sparse, &apart, &area]] {
        let run = |op| {
            overlay(&inputs, grid, op, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap()
        };
        assert_eq!(run(OverlayOp::Union), expected);
        assert!(run(OverlayOp::Intersection).is_empty());
    }
}

#[test]
fn conserved_dead_boundaries_do_not_invent_a_joint_optional_contact() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let areas = [
        // The removed hole cuts the original interior into two pieces.
        parse(
            "POLYGON ZM((0 -0.125 7 13,2 2.875 7 13,2 4.875 7 13,0 1.875 7 13,0 -0.125 7 13),(0.9375 1.28125 99 999,1.0625 1.46875 99 999,1.0625 1.484375 99 999,1.0625 3.46875 99 999,0.9375 3.28125 99 999,0.9375 1.28125 99 999))",
        ),
        // A valid polygon with a hole tangent to the shell at just one
        // point. Its removed axial cycle cannot partition the interior.
        parse(
            "POLYGON ZM((0 -0.125 7 13,2 2.875 7 13,2 4.875 7 13,0 1.875 7 13,0 -0.125 7 13),(1.0625 1.46875 99 999,1.0625 1.484375 99 999,0.9375 2.0625 99 999,1.0625 1.46875 99 999))",
        ),
    ];
    let blocker = parse("LINESTRING ZM(0 0 7 13,3 3 7 13)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let union = parse("GEOMETRYCOLLECTION ZM(POLYGON ZM((0 0 7 13,2 3 7 13,2 5 7 13,0 2 7 13,0 0 7 13)),LINESTRING ZM(0 0 7 13,3 3 7 13))").normalize().unwrap();
    let intersection = parse("POINT ZM(0 0 7 13)");
    for (area, pieces, original_area) in [(&areas[0], 2, 3.75), (&areas[1], 1, 4.0 - 1.0 / 1024.0)]
    {
        area.assert_exact_ring_area(original_area);
        for inputs in [[area, &blocker], [&blocker, area]] {
            let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
            let plan = Plan::build(&source, grid, OverlayOp::Union)
                .unwrap()
                .unwrap();
            assert_eq!(plan.pieces().len(), pieces);
            // The exact x=1 attachment on the lower chord pins y=3/2,
            // which the next dormant row-1 subdivision cannot own.
            assert!(matches!(
                plan.draw(&source, OverlayOp::Union, CoordinateAxes::XYZM)
                    .unwrap(),
                Err(DrawingConflict::Unfinished(_))
            ));
            let run = |op| {
                overlay(&inputs, grid, op, CoordinateAxes::XYZM)
                    .unwrap()
                    .unwrap()
                    .normalize()
                    .unwrap()
            };
            // Both curves visit the optional (1,1) cell, but their only
            // necessary meeting is the source contact that snaps to A.
            assert_eq!(run(OverlayOp::Union), union);
            assert_eq!(run(OverlayOp::Intersection), intersection);
        }
    }
}

#[test]
fn valid_members_keep_both_labels_when_their_only_native_face_is_shared() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let a = parse(
        "POLYGON ZM((-0.125 -0.125 10 4,0.875 -0.125 10 4,0.875 0.875 10 4,-0.125 0.875 10 4,-0.125 -0.125 10 4))",
    );
    let b = parse(
        "POLYGON ZM((0.125 0.125 30 4,1.125 0.125 30 4,1.125 1.125 30 4,0.125 1.125 30 4,0.125 0.125 30 4))",
    );
    let expected = parse("POLYGON ZM((0 0 20 4,1 0 20 4,1 1 20 4,0 1 20 4,0 0 20 4))")
        .normalize()
        .unwrap();
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    a.intersection(&b, crate::geometry::Strictness::Lenient)
        .unwrap()
        .assert_exact_ring_area(9.0 / 16.0);
    for inputs in [[&a, &b], [&b, &a]] {
        let run = |op| {
            overlay(&inputs, grid, op, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap()
        };
        // Both independently occupy the one unit square. Each has its
        // own Z contributor and the two source measures agree.
        assert_eq!(run(OverlayOp::Union), expected);
        assert_eq!(run(OverlayOp::Intersection), expected);
        assert!(run(OverlayOp::Difference).is_empty());
        assert!(run(OverlayOp::SymmetricDifference).is_empty());
    }
}

#[test]
fn inactive_tangent_cannot_impose_an_off_cell_split_on_a_live_root() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let area = parse(
        "POLYGON ZM((0.375 -0.125 10 13,2 2.875 10 13,2 4.875 10 13,0.375 1.875 10 13,0.375 -0.125 10 13),(0.578125 0.25 99 999,0.625 0.4375 99 999,0.9375 1.25 99 999,0.578125 0.25 99 999))",
    );
    let line = parse("LINESTRING ZM(-1 0 30 13,3 0 30 13)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    area.assert_exact_ring_area(3.25 - 21.0 / 2048.0);
    let union = parse("GEOMETRYCOLLECTION ZM(POLYGON ZM((0 0 20 13,2 3 10 13,2 5 10 13,0 2 10 13,0 0 20 13)),LINESTRING ZM(-1 0 30 13,0 0 20 13,3 0 30 13))").normalize().unwrap();
    let intersection = parse("POINT ZM(0 0 20 13)");
    for inputs in [[&area, &line], [&line, &area]] {
        let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
        let plan = Plan::build(&source, grid, OverlayOp::Union)
            .unwrap()
            .unwrap();
        assert_eq!(plan.pieces().len(), 1);
        assert!(matches!(
            plan.draw(&source, OverlayOp::Union, CoordinateAxes::XYZM)
                .unwrap(),
            Err(DrawingConflict::Unfinished(_))
        ));
        let run = |op| {
            overlay(&inputs, grid, op, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap()
        };
        // The original shell-line contacts round to (0,0). The removed
        // hole's private tangent does not force contact with the line
        // at (1,0), even though both surviving edges visit that cell.
        assert_eq!(run(OverlayOp::Union), union);
        assert_eq!(run(OverlayOp::Intersection), intersection);
    }
    // Explicit source point authority at the same original tangent must
    // still induce its actual mandatory station at the snapped literal.
    let point = parse("POINT ZM(0.578125 0.25 10 13)");
    let expected = parse("POINT ZM(1 0 10 13)");
    assert_eq!(
        overlay(
            &[&area, &point],
            grid,
            OverlayOp::Intersection,
            CoordinateAxes::XYZM
        )
        .unwrap()
        .unwrap(),
        expected
    );
}

#[test]
fn balanced_dead_axis_between_two_live_rims_has_no_attachment_obligation() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let area = parse(
        "POLYGON ZM((0.375 -0.125 10 13,2 2.875 10 13,2 4.875 10 13,0.375 1.875 10 13,0.375 -0.125 10 13),(0.578125 0.25 99 999,0.625 0.4375 99 999,0.75 1.625 99 999,0.578125 0.25 99 999),(0.75 1.625 10 13,1.625 3.625 10 13,0.875 2.5 10 13,0.75 1.625 10 13))",
    );
    let line = parse("LINESTRING ZM(-1 0 30 13,3 0 30 13)");
    let left_interior = parse("POINT(0.25 1.625)");
    let intersection = parse("POINT ZM(0 0 20 13)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    area.assert_exact_ring_area(2.976_074_218_75);
    let mut unions = Vec::new();
    for inputs in [[&area, &line], [&line, &area]] {
        let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
        let plan = Plan::build(&source, grid, OverlayOp::Union)
            .unwrap()
            .unwrap();
        assert_eq!(plan.pieces().len(), 1);
        let run = |op| {
            overlay(&inputs, grid, op, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap()
        };
        let union = run(OverlayOp::Union);
        // The dead hole runs from the lower shell to a surviving hole,
        // but its opposing axial sides carry zero net chain for this
        // piece. No rim needs to bend into a new contact at (1,0).
        assert!(union.intersects(&left_interior).unwrap());
        assert!(union.contains(&line).unwrap());
        assert!(union.any_point(|p| p.xy() == XY::new(0.0, 0.0)
            && p.z() == Some(20.0)
            && p.m() == Some(13.0)));
        assert!(!union.any_point(|p| p.z() == Some(99.0) || p.m() == Some(999.0)));
        assert_eq!(run(OverlayOp::Intersection), intersection);
        unions.push(union);
    }
    assert_eq!(unions[0], unions[1]);
}

#[test]
fn relative_separator_uses_its_live_brackets_without_creating_a_site() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let area = parse(
        "POLYGON ZM((0.375 -0.125 10 13,2 2.875 10 13,2 4.875 10 13,0.375 1.875 10 13,0.375 -0.125 10 13),(0.578125 0.25 99 999,0.78125 0.625 99 999,0.78125 2.625 99 999,0.578125 2.25 99 999,0.578125 0.25 99 999))",
    );
    let line = parse("LINESTRING ZM(-1 0 30 13,3 0 30 13)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    area.assert_exact_ring_area(2.84375);
    let union = parse("GEOMETRYCOLLECTION ZM(POLYGON ZM((0 0 20 13,2 3 10 13,2 5 10 13,0 2 10 13,0 0 20 13)),LINESTRING ZM(-1 0 30 13,0 0 20 13,3 0 30 13))").normalize().unwrap();
    let intersection = parse("POINT ZM(0 0 20 13)");
    for inputs in [[&area, &line], [&line, &area]] {
        let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
        let mut plan = Plan::build(&source, grid, OverlayOp::Union)
            .unwrap()
            .unwrap();
        assert_eq!(plan.pieces().len(), 2);
        let Err(DrawingConflict::Unfinished(items)) = plan
            .draw(&source, OverlayOp::Union, CoordinateAxes::XYZM)
            .unwrap()
        else {
            panic!("literal cells should not certify the two off-cell attachments");
        };
        assert!(items.iter().any(|item| item.relative_axis));
        assert_straight_piece_sides(&mut plan, &source, 0.375, [1.5, 3.5]);
        let run = |op| {
            overlay(&inputs, grid, op, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap()
        };
        // On each rim both oriented cuts meet x=1 within the same real
        // live interval, and coincide in that interval's source order.
        // The opposite separator directions retain the two piece sides;
        // neither (1,1.5) nor (1,3.5) is emitted or votes on fields.
        assert_eq!(run(OverlayOp::Union), union);
        assert_eq!(run(OverlayOp::Intersection), intersection);
    }
}

/// One supported split junction with an independently confined member loss.
fn split_junction_fixture() -> ([Shape; 5], Shape) {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let live = parse(
        "POLYGON ZM((0.375 -0.125 10 13,2 2.875 10 13,2 4.875 10 13,0.375 1.875 10 13,0.375 -0.125 10 13),(0.578125 0.25 99 999,0.78125 0.625 99 999,0.78125 2.625 99 999,0.578125 2.25 99 999,0.578125 0.25 99 999),(0.375 0 99 999,0.578125 0.25 99 999,0.375 0.375 99 999,0.375 0 99 999))",
    );
    let competitor = parse("LINESTRING ZM(-1 0 30 13,3 0 30 13)");
    let dead = parse("POLYGON ZM((10 0 99 999,10.25 0 99 999,10.5 0.625 99 999,10 0 99 999))");
    let line = parse("LINESTRING ZM(9 1 10 14,12 1 40 17)");
    let point = parse("POINT ZM(10 1 50 15)");
    let expected = parse("GEOMETRYCOLLECTION ZM(MULTILINESTRING ZM((-1 0 30 13,0 0 20 13,3 0 30 13),(9 1 10 14,10 1 35 15,12 1 40 17)),POLYGON ZM((0 0 20 13,2 3 10 13,2 5 10 13,0 2 10 13,0 0 20 13)))").normalize().unwrap();
    ([live, competitor, dead, line, point], expected)
}

#[test]
fn repeated_split_junctions_keep_independent_results_and_fields() {
    let (inputs, expected) = split_junction_fixture();
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let shifts = [0., 32., 64., 96., 128., 160., 192., 224.];
    let mut repeated = shifts
        .into_iter()
        .flat_map(|x| {
            inputs
                .each_ref()
                .map(|shape| shape.translate(x, 0.0).unwrap())
        })
        .collect::<Vec<_>>();
    let exact_components = |shape: &Shape| {
        let mut records = Vec::new();
        shape.for_each_component(&mut |part| {
            let canonical = part.to_shape().normalize().unwrap();
            records.push(crate::io::to_wkb(&canonical, None, false).unwrap());
        });
        records.sort_unstable();
        records
    };
    let expected = Shape::geometry_collection(
        shifts
            .into_iter()
            .map(|x| expected.translate(x, 0.0).unwrap())
            .collect(),
    )
    .unwrap();
    let expected = exact_components(&expected);
    for reverse in [false, true] {
        if reverse {
            repeated.reverse();
        }
        let inputs = repeated.iter().collect::<Vec<_>>();
        let result = overlay(&inputs, grid, OverlayOp::Union, CoordinateAxes::XYZM)
            .unwrap()
            .unwrap();
        assert_eq!(exact_components(&result), expected);
    }
}

#[test]
fn split_proof_settles_independent_loss_before_publication() {
    let ([live, competitor, dead, line, point], expected) = split_junction_fixture();
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let source =
        ExactSourceInventory::from_shapes(&[&live, &competitor, &dead, &line, &point]).unwrap();
    let mut plan = Plan::build(&source, grid, OverlayOp::Union)
        .unwrap()
        .unwrap();
    plan.prepare_conserved().unwrap();
    let mut clock_word = ClockWord::new(&plan.atoms, &plan.critical).unwrap();
    let clocks = clock_word.advance().unwrap().unwrap();
    let visits = plan.routed_visits(clocks).unwrap();
    let checked = select_routed::<Model>(
        &source,
        &visits,
        &plan
            .points
            .iter()
            .map(|&site| (site, Some(ContactId::Mark(PointKey::new(site)))))
            .collect::<Vec<_>>(),
        OverlayOp::Union,
        CoordinateAxes::XYZM,
        &plan.boundaries,
        &plan.active_rings,
        &SourceArcContext::cartesian(),
        Some(|atom, link| plan.forces_link(atom, link, clocks.for_atom(atom))),
        |drawing, support, _, _| {
            plan.cleaned_ancestry()
                .unwrap()
                .assert_competing_split_support(&visits, &source, drawing, support, 0, 1);
            Ok(Some(DrawingConflict::Uncertified))
        },
    )
    .unwrap();
    assert!(matches!(checked, Err(DrawingConflict::Uncertified)));
    for inputs in [[&live, &competitor, &dead, &line, &point], [
        &point,
        &line,
        &dead,
        &competitor,
        &live,
    ]] {
        let run = |op| {
            overlay(&inputs, grid, op, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap()
        };
        assert_eq!(run(OverlayOp::Union), expected);
        assert!(run(OverlayOp::Intersection).is_empty());
    }
}

#[test]
fn cross_axis_proof_ports_preserve_two_live_pieces_without_new_contacts() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let area = parse(
        "POLYGON ZM((0.375 -0.125 10 13,2 2.875 10 13,2 4.875 10 13,0.375 1.875 10 13,0.375 -0.125 10 13),(0.578125 0.25 99 999,0.78125 0.625 99 999,0.78125 2.625 99 999,0.578125 2.25 99 999,0.578125 0.25 99 999),(0.375 0 99 999,0.578125 0.25 99 999,0.375 0.375 99 999,0.375 0 99 999))",
    );
    let line = parse("LINESTRING ZM(-1 0 30 13,3 0 30 13)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let union = parse("GEOMETRYCOLLECTION ZM(POLYGON ZM((0 0 20 13,2 3 10 13,2 5 10 13,0 2 10 13,0 0 20 13)),LINESTRING ZM(-1 0 30 13,0 0 20 13,3 0 30 13))").normalize().unwrap();
    let intersection = parse("POINT ZM(0 0 20 13)");
    area.assert_exact_ring_area(2.805_664_062_5);
    for inputs in [[&area, &line], [&line, &area]] {
        let source = ExactSourceInventory::from_shapes(&inputs).unwrap();
        let mut plan = Plan::build(&source, grid, OverlayOp::Union)
            .unwrap()
            .unwrap();
        assert_eq!(plan.pieces().len(), 3);
        assert!(matches!(
            plan.draw(&source, OverlayOp::Union, CoordinateAxes::XYZM)
                .unwrap(),
            Err(DrawingConflict::Unfinished(_))
        ));
        let right_root = source
            .source_segments
            .iter()
            .position(|edge| {
                same_topological_coordinate(edge.start.x, 2.0)
                    && same_topological_coordinate(edge.end.x, 2.0)
            })
            .unwrap();
        plan.prepare_conserved().unwrap();
        let mut words = ClockWord::new(&plan.atoms, &plan.critical).unwrap();
        let visits = plan
            .routed_visits(words.advance().unwrap().unwrap())
            .unwrap();
        plan.cleaned_ancestry()
            .unwrap()
            .assert_cross_axis_collar(&visits, right_root);
        let run = |op| {
            overlay(&inputs, grid, op, CoordinateAxes::XYZM)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap()
        };
        assert_eq!(run(OverlayOp::Union), union);
        assert_eq!(run(OverlayOp::Intersection), intersection);
    }
}

#[test]
fn two_separators_on_one_shell_link_preserve_order() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let shell = parse("POLYGON((0 0,4 2,4 6,0 4,0 0))");
    let shape = parse(
        "POLYGON((0 0,4 2,4 6,0 4,0 0),(0.75 0.375,1.25 0.625,1.25 4.625,0.75 4.375,0.75 0.375),(2.75 1.375,3.25 1.625,3.25 5.625,2.75 5.375,2.75 1.375))",
    );
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    shape.assert_exact_ring_area(12.0);
    let source = ExactSourceInventory::from_shapes(&[&shape]).unwrap();
    let plan = Plan::build(&source, grid, OverlayOp::Union)
        .unwrap()
        .unwrap();
    assert_eq!(plan.pieces().len(), 3);
    assert_eq!(
        plan.draw(&source, OverlayOp::Union, CoordinateAxes::XY)
            .unwrap()
            .unwrap()
            .normalize()
            .unwrap(),
        shell.normalize().unwrap()
    );
}

#[test]
fn finite_cleaned_words_can_reach_the_bound_despite_unfinished_attachments() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    // The vanished hole separates the two large original pieces. The
    // third piece (-1 <= x <= 0) is confined to the grid row y=0 under
    // every word, even though its shell as a whole stays active.
    let area = parse(
        "POLYGON Z((0 0 7,2 4 71,2 5 7,0 5 7,0 0 7,-1 0 7,-1 -0.25 7,0 -0.25 7,0 0 7),(0.625 1.25 99,1.375 2.75 99,1.375 5 99,0.625 5 99,0.625 1.25 99))",
    );
    let apart = parse("POINT Z(4 8 42)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let source = ExactSourceInventory::from_shapes(&[&area, &apart]).unwrap();
    area.assert_exact_ring_area(4.0);
    for op in [OverlayOp::Union, OverlayOp::Intersection] {
        let mut plan = Plan::build(&source, grid, op).unwrap().unwrap();
        assert_eq!(plan.pieces().len(), 3);
        assert!(matches!(
            plan.draw(&source, op, CoordinateAxes::XYZ).unwrap(),
            Err(DrawingConflict::Unfinished(_))
        ));
        let out = plan
            .finite_words(
                &source,
                op,
                CoordinateAxes::XYZ,
                &plan.confined_ports(&source).unwrap(),
                &mut |_| Ok(None),
            )
            .unwrap()
            .unwrap();
        if op == OverlayOp::Intersection {
            assert!(out.is_empty());
        } else {
            out.assert_exact_ring_area(6.0);
            // At the authored clock the proof binds directly to (1,1).
            // Move that station later, still in its inverse cell. The
            // authored event now lies on the incoming open link; its
            // only point at x=1 is the endpoint. The native station's
            // field comes from its own clock, never the removed hole.
            let lower = source
                .source_segments
                .iter()
                .position(|edge| edge.start == XY::new(0.0, 0.0) && edge.end == XY::new(2.0, 4.0))
                .unwrap();
            let LineWord::Spans(uses) = &plan.words[lower] else {
                panic!("live lower edge")
            };
            let [occurrence] = uses.as_slice() else {
                panic!("the lower root is one live atom after cleanup");
            };
            let offsets = &plan.atoms[occurrence.atom].knots;
            assert_eq!(offsets.len(), 2, "relative proof needs no field station");
            // Explicitly stage the two ordered native visits to exercise
            // their field clocks; the straight finite result need not
            // add those stations just to carry a proof separator.
            let mut cursor = LinkCursor::new(&plan, occurrence.atom, 0).unwrap();
            let mut edits = Vec::new();
            while let Some(knot) = cursor.advance(&plan).unwrap() {
                if [XY::new(1.0, 1.0), XY::new(1.0, 3.0)].contains(&knot.site) {
                    edits.push(knot);
                }
            }
            assert_eq!(edits.len(), 2);
            assert_eq!(edits[0].site, XY::new(1.0, 1.0));
            plan.atoms[occurrence.atom].knots.splice(1..1, edits);
            let station = 1;
            let mut strata = ClockWord::new(&plan.atoms, &plan.critical).unwrap();
            let mut clocks = strata.advance().unwrap().unwrap().clone();
            let [a, b] = &occurrence.atom_clocks;
            for (clock, z) in [(5.0 / 16.0, 27), (11.0 / 32.0, 29)] {
                let clock = ExactRational::from_f64(clock)
                    .try_subtract(a)
                    .unwrap()
                    .try_quotient(&b.try_subtract(a).unwrap())
                    .unwrap();
                clocks.set(occurrence.atom, station, clock);
                let output = plan
                    .draw_with_clocks(
                        &source,
                        op,
                        CoordinateAxes::XYZ,
                        PieceReview::Ordered,
                        &clocks,
                    )
                    .unwrap()
                    .unwrap();
                let expected = format!(
                    "GEOMETRYCOLLECTION Z(POINT Z(4 8 42),POLYGON Z((0 0 7,1 1 {z},1 3 51,2 4 71,2 5 7,0 5 7,0 0 7)))"
                );
                assert_eq!(
                    output.normalize().unwrap(),
                    crate::io::parse_wkt(&expected)
                        .unwrap()
                        .normalize()
                        .unwrap()
                );
            }
        }
    }
}

#[test]
fn interval_word_uses_noncentral_authored_equalities_for_original_fields() {
    let parse = |s| crate::io::parse_wkt(s).unwrap();
    let forms = [
        parse(
            "POLYGON Z((0 0 0,4 16 64,4 20 164,0 4 100,0 0 0),(0.8125 3.25 999,1.1875 4.75 999,1.1875 8.75 999,0.8125 7.25 999,0.8125 3.25 999))",
        ),
        parse(
            "POLYGON Z((0 0 0,0 4 100,4 20 164,4 16 64,0 0 0),(0.8125 3.25 999,0.8125 7.25 999,1.1875 8.75 999,1.1875 4.75 999,0.8125 3.25 999))",
        ),
    ];
    let apart = parse("POINT Z(8 22 42)");
    let marks = parse("MULTIPOINT((0.8125 3.25),(1.1875 4.75),(0.8125 7.25),(1.1875 8.75))");
    let wanted_marks = parse("MULTIPOINT Z((1 3 13),(1 5 19),(1 7 113),(1 9 119))")
        .normalize()
        .unwrap();
    let expected=parse("GEOMETRYCOLLECTION Z(POLYGON Z((0 0 0,1 3 13,1 5 19,4 16 64,4 20 164,1 9 119,1 7 113,0 4 100,0 0 0)),POINT Z(8 22 42))").normalize().unwrap();
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    for shape in &forms {
        // Explicit XY stations make these noncentral original clocks
        // mandatory on the surviving rim. The points contribute no Z,
        // and the removed hole cannot supply its 999.
        for inputs in [[shape, &marks], [&marks, shape]] {
            assert_eq!(
                overlay(&inputs, grid, OverlayOp::Intersection, CoordinateAxes::XYZ)
                    .unwrap()
                    .unwrap()
                    .normalize()
                    .unwrap(),
                wanted_marks
            );
        }
        for operands in [[shape, &apart], [&apart, shape]] {
            let source = ExactSourceInventory::from_shapes(&operands).unwrap();
            let mut plan = Plan::build(&source, grid, OverlayOp::Union)
                .unwrap()
                .unwrap();
            let unfinished = plan
                .draw(&source, OverlayOp::Union, CoordinateAxes::XYZ)
                .unwrap()
                .unwrap_err();
            // The ordered recourse still uses original authored clock
            // strata when it actually introduces these native stations.
            let result = plan
                .reconsider(
                    &source,
                    OverlayOp::Union,
                    CoordinateAxes::XYZ,
                    unfinished,
                    &mut |_| Ok(None),
                )
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap();
            assert_eq!(result, expected);
        }
    }
}

fn assert_straight_piece_sides(
    plan: &mut Plan,
    source: &ExactSourceInventory,
    left_x: f64,
    cut_y: [f64; 2],
) {
    let left = source
        .source_segments
        .iter()
        .position(|edge| {
            same_topological_coordinate(edge.start.x, left_x)
                && same_topological_coordinate(edge.end.x, left_x)
        })
        .unwrap();
    plan.prepare_conserved().unwrap();
    let mut strata = ClockWord::new(&plan.atoms, &plan.critical).unwrap();
    let words = plan
        .routed_visits(strata.advance().unwrap().unwrap())
        .unwrap();
    plan.cleaned_ancestry().unwrap().assert_opposed_separator(
        &words,
        left,
        cut_y.map(|y| XY::new(1.0, y)),
    );
}

#[rstest::rstest]
#[case::authored_polygon_first(false, false)]
#[case::authored_point_first(false, true)]
#[case::reversed_polygon_first(true, false)]
#[case::reversed_point_first(true, true)]
fn steep_attachment_is_reconsidered_at_original_occurrence_clocks(
    #[case] reverse_winding: bool,
    #[case] point_first: bool,
) {
    let parse = |s| crate::io::parse_wkt(s).unwrap();
    let shape = parse(if reverse_winding {
        "POLYGON Z((0 0 7,0 4 7,4 20 7,4 16 7,0 0 7),(0.75 3 99,0.75 7 99,1.25 9 99,1.25 5 99,0.75 3 99))"
    } else {
        "POLYGON Z((0 0 7,4 16 7,4 20 7,0 4 7,0 0 7),(0.75 3 99,1.25 5 99,1.25 9 99,0.75 7 99,0.75 3 99))"
    });
    let apart = parse("POINT Z(8 22 42)");
    let straight = parse(
        "GEOMETRYCOLLECTION Z(POLYGON Z((0 0 7,4 16 7,4 20 7,0 4 7,0 0 7)),POINT Z(8 22 42))",
    )
    .normalize()
    .unwrap();
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let expected = parse(
        "GEOMETRYCOLLECTION Z(POLYGON Z((0 0 7,1 3 7,1 5 7,4 16 7,4 20 7,1 9 7,1 7 7,0 4 7,0 0 7)),POINT Z(8 22 42))",
    )
    .normalize()
    .unwrap();
    shape.assert_exact_ring_area(14.0);
    let operands = if point_first {
        [&apart, &shape]
    } else {
        [&shape, &apart]
    };
    let source = ExactSourceInventory::from_shapes(&operands).unwrap();
    let mut plan = Plan::build(&source, grid, OverlayOp::Union)
        .unwrap()
        .unwrap();
    assert_eq!(plan.pieces().len(), 2);
    // x=1 lies on the long lower chord at y=4, outside both
    // applicable source cells. The initial candidate cannot claim
    // the separator or any incident field by such projection.
    let Err(DrawingConflict::Unfinished(evidence)) = plan
        .draw(&source, OverlayOp::Union, CoordinateAxes::XYZ)
        .unwrap()
    else {
        panic!("blind attachment");
    };
    assert!(evidence.iter().all(|reason| reason.clock.is_some()));
    assert_eq!(
        evidence
            .iter()
            .map(|reason| reason.occurrence.link)
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        2
    );
    assert_straight_piece_sides(&mut plan, &source, 0.0, [4.0, 8.0]);
    assert_eq!(
        overlay(&operands, grid, OverlayOp::Union, CoordinateAxes::XYZ)
            .unwrap()
            .unwrap()
            .normalize()
            .unwrap(),
        straight
    );
    assert!(
        overlay(
            &operands,
            grid,
            OverlayOp::Intersection,
            CoordinateAxes::XYZ
        )
        .unwrap()
        .unwrap()
        .is_empty()
    );
    let out = plan
        .reconsider(
            &source,
            OverlayOp::Union,
            CoordinateAxes::XYZ,
            DrawingConflict::Unfinished(evidence),
            &mut |_| Ok(None),
        )
        .unwrap()
        .unwrap()
        .normalize()
        .unwrap();

    assert_eq!(out, expected);
}

#[test]
fn collinear_common_anchors_are_proof_only_and_need_no_route_edits() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let area =
        parse("POLYGON Z((0 0 7,4 0 7,4 4 7,0 4 7,0 0 7),(0 1 999,0.375 2 999,0 3 999,0 1 999))");
    let reversed =
        parse("POLYGON Z((0 0 7,0 4 7,4 4 7,4 0 7,0 0 7),(0 1 999,0 3 999,0.375 2 999,0 1 999))");
    let expected = parse("POLYGON Z((0 0 7,4 0 7,4 4 7,0 4 7,0 0 7))")
        .normalize()
        .unwrap();
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    for authored in [&area, &reversed] {
        let source = ExactSourceInventory::from_shapes(&[authored]).unwrap();
        let plan = Plan::build(&source, grid, OverlayOp::Union)
            .unwrap()
            .unwrap();
        assert!(plan.cleaned_ancestry().is_some());
        assert!(plan.atoms.iter().all(|atom| atom.knots.len() == 2));
        assert_eq!(
            plan.draw(&source, OverlayOp::Union, CoordinateAxes::XYZ)
                .unwrap()
                .unwrap()
                .normalize()
                .unwrap(),
            expected
        );
    }
}

#[test]
fn collapsed_spanning_hole_retains_two_source_pieces_without_marks_or_fields() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let shape = parse(
        "POLYGON Z((0 0 7,4 0 7,4 3 7,0 3 7,0 0 7),(1.75 0 999,2.25 0 999,2.25 3 999,1.75 3 999,1.75 0 999))",
    );
    let reverse = parse(
        "POLYGON Z((0 0 7,0 3 7,4 3 7,4 0 7,0 0 7),(1.75 0 999,1.75 3 999,2.25 3 999,2.25 0 999,1.75 0 999))",
    );
    let expected = parse("POLYGON Z((0 0 7,4 0 7,4 3 7,0 3 7,0 0 7))")
        .normalize()
        .unwrap();
    let left = parse("POINT(1 1)");
    let gap = parse("LINESTRING(2 0.25,2 2.75)");
    let right = parse("POINT(3 1)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    // The removed rectangle is 1/2 wide and spans the full shell height.
    // No interior path can go around it; after cleanup the diagonal-free
    // shell is a single rectangle whose interior contains the gap probe.
    for shape in [&shape, &reverse] {
        assert!(shape.intersects(&left).unwrap() && shape.intersects(&right).unwrap());
        assert!(!shape.intersects(&gap).unwrap());
        shape.assert_exact_ring_area(10.5);
        let source = ExactSourceInventory::from_shapes(&[shape]).unwrap();
        let plan = Plan::build(&source, grid, OverlayOp::Union)
            .unwrap()
            .unwrap();
        assert_eq!(plan.pieces().len(), 2);
        assert!(plan.cleaned_ancestry().is_some());
        assert_eq!(plan.atoms.len(), 4);
        assert!(plan.atoms.iter().all(|atom| atom.knots.len() == 2));
        let out = plan
            .draw(&source, OverlayOp::Union, CoordinateAxes::XYZ)
            .unwrap()
            .unwrap()
            .normalize()
            .unwrap();
        assert!(out.intersects(&gap).unwrap());

        assert_eq!(out, expected);
    }
}

#[test]
fn rescues_an_avoidable_loss_beside_a_surviving_piece_of_the_same_member() {
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    // The unchanged unit square touches the disputed region only at A.
    // Its interior is in the negative quadrant; the legal rescued
    // triangle A/U/B is in the nonnegative quadrant. Keeping the square
    // alone therefore cannot stand in for preserving the second piece.
    let polygon = parse(
        "POLYGON((0 0,0.25 0.125,1 0.625,2 -1,0 0,0 -1,-1 -1,-1 0,0 0),(0 0,0.375 0,1 0.625,2 -1,0 0))",
    );
    let reversed = parse(
        "POLYGON((0 0,-1 0,-1 -1,0 -1,0 0,2 -1,1 0.625,0.25 0.125,0 0),(0 0,2 -1,1 0.625,0.375 0,0 0))",
    );
    let expected = parse("MULTIPOLYGON(((-1 -1,0 -1,0 0,-1 0,-1 -1)),((0 0,1 0,1 1,0 0)))")
        .normalize()
        .unwrap();
    let apart = parse("POINT(10 10)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    for area in [&polygon, &reversed] {
        let source = ExactSourceInventory::from_shapes(&[area]).unwrap();
        let plan = Plan::build(&source, grid, OverlayOp::Union)
            .unwrap()
            .unwrap();
        assert_eq!(plan.pieces().len(), 2);
        assert!(plan.pieces().iter().all(|piece| piece.polygon == 0));
        assert_eq!(
            overlay(
                &[area, &apart],
                grid,
                OverlayOp::Difference,
                CoordinateAxes::XY
            )
            .unwrap()
            .unwrap()
            .normalize()
            .unwrap(),
            expected
        );
    }
}

#[test]
fn unchanged_sparse_areal_candidate_needs_no_route_search() {
    let shape = crate::io::parse_wkt("POLYGON((0 0,1 0,1 1,0 1,0 0))").unwrap();
    let source = ExactSourceInventory::from_shapes(&[&shape]).unwrap();
    let step = exact_power_of_two(-40);
    let grid = PlanarGrid::new((step, step), (0.0, 0.0));
    let plan = Plan::build(&source, grid, OverlayOp::Union)
        .unwrap()
        .unwrap();
    assert_eq!(plan.pieces().len(), 1);
    assert!(plan.atoms.iter().all(|atom| atom.knots.len() == 2));
    assert_eq!(
        plan.draw(&source, OverlayOp::Union, CoordinateAxes::XY)
            .unwrap()
            .unwrap()
            .normalize()
            .unwrap(),
        shape.normalize().unwrap()
    );
}

#[test]
fn coincident_chord_recourse_uses_geometric_source_order() {
    let parse = |text| crate::io::parse_wkt(text).unwrap();
    let upper = parse("LINESTRING(0 0.375,0.625 1)");
    let lower = parse("LINESTRING(0.375 0,1 0.625)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let select = |a, b| {
        overlay(&[a, b], grid, OverlayOp::Union, CoordinateAxes::XY)
            .unwrap()
            .unwrap()
            .normalize()
            .unwrap()
    };
    let output = select(&upper, &lower);
    assert_eq!(output, select(&lower, &upper));
    assert!(output.any_point(|p| p.xy() == XY::new(0.0, 1.0)));
    assert!(!output.any_point(|p| p.xy() == XY::new(1.0, 0.0)));
}

#[test]
fn movable_cut_is_attributed_to_the_actual_pair() {
    let a = crate::io::parse_wkt("LINESTRING(0 0,2 2)").unwrap();
    let b = crate::io::parse_wkt("LINESTRING(0 2,2 0)").unwrap();
    let source = ExactSourceInventory::from_shapes(&[a, b]).unwrap();
    let drawing = source.partition_without_budget().unwrap();
    let visits = HashMap::with_hasher(collection_hash_state().unwrap().clone());
    let Err(ContactRejection::Cut {
        link,
        cause: CutCause::Link(other),
    }) = authorize_drawn_contacts(&drawing, visits).unwrap()
    else {
        panic!("movable conflict did not identify a pair");
    };
    assert_eq!(link_key(link), [0.0, 0.0, 2.0, 2.0]);
    assert_eq!(link_key(other), [0.0, 2.0, 2.0, 0.0]);
    assert!(!CutCause::Link(other).clears(link));
}
