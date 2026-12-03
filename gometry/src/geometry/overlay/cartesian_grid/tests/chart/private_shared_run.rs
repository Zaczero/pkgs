//! A contracted west corner must not steal fields from independently shared east and south runs.

use super::*;

fn fixture() -> ChartGridFixture {
    ChartGridFixture::new("Chart contraction with original sharing")
}

/// The east wire already coincides with the bounded polygon. The cap only covers it.
fn sources(reverse: bool) -> [Shape; 3] {
    let cap = parse(if reverse {
        "POLYGON ZM((0 74 10 100,-90 74 10 100,-180 74 10 100,90 74 10 100,0 74 10 100))"
    } else {
        "POLYGON ZM((0 74 10 100,90 74 10 100,180 74 10 100,-90 74 10 100,0 74 10 100))"
    });
    let bounded = parse(if reverse {
        "POLYGON ZM((31.03125 72.125 100 100,31.0625 72.25 60 100,32 76 40 100,37 76 40 100,37 72 40 100,31 72 20 100,31.03125 72.125 100 100))"
    } else {
        "POLYGON ZM((31.03125 72.125 100 100,31 72 20 100,37 72 40 100,37 76 40 100,32 76 40 100,31.0625 72.25 60 100,31.03125 72.125 100 100))"
    });
    let upper = parse(if reverse {
        "LINESTRING ZM(37 76 100 100,37 75 80 100)"
    } else {
        "LINESTRING ZM(37 75 80 100,37 76 100 100)"
    });
    [cap, bounded, upper]
}

fn separate_rows(reverse: bool, cap: Shape, bounded: Shape, upper: Shape) -> Vec<Shape> {
    if reverse {
        vec![bounded, cap, upper]
    } else {
        vec![cap, bounded, upper]
    }
}

fn grouped(a: Shape, b: Shape) -> Shape {
    Shape::geometry_collection(vec![a, b]).unwrap()
}

fn ordinary(grid: &ChartGridFixture, operands: &[Shape], op: OverlayOp) -> Shape {
    overlay_all_with_metric(
        operands,
        grid.domain(),
        op,
        crate::geometry::Strictness::Lenient,
        &|| Ok(&grid.metric),
    )
    .unwrap()
}

#[test]
fn shared_east_and_contracted_west_keep_their_fields() {
    let grid = fixture();
    for reverse in [false, true] {
        let [cap, bounded, upper] = sources(reverse);
        let rows = separate_rows(reverse, cap, bounded, upper);
        let clip = grid.select(rows.clone(), OverlayOp::Intersection);
        let Shape::LineString(line) = &clip else {
            panic!("expected the original east-side run")
        };
        let mut endpoints = line
            .points()
            .map(|p| (p.x, p.y, p.z(), p.m()))
            .collect::<Vec<_>>();
        endpoints.sort_unstable_by(|a, b| a.1.total_cmp(&b.1));
        // The boundary contributes its constant original Z40 alongside
        // the independent line endpoint Z80/100. The cap is interior.
        assert_eq!(endpoints, [
            (37., 75., Some(60.), Some(100.)),
            (37., 76., Some(70.), Some(100.))
        ]);
        assert_eq!(
            grid.select(vec![clip, parse("POINT(37 75)")], OverlayOp::Intersection),
            parse("POINT ZM(37 75 60 100)")
        );
        let union = grid.select(rows, OverlayOp::Union);
        assert_eq!(
            grid.select(vec![union, parse("POINT(31 72)")], OverlayOp::Intersection),
            parse("POINT ZM(31 72 60 100)")
        );
    }
}

#[test]
fn farther_meridian_remains_detached() {
    let grid = fixture();
    let [cap, bounded, upper] = sources(false);
    let mut detached = separate_rows(false, cap.clone(), bounded.clone(), upper.clone());
    let area_row = grouped(cap, bounded);
    // The next longitude cell pins the wire at x38, so the very same box has no authority to absorb it.
    let off = parse("LINESTRING ZM(37.75 72 200 300,37.75 73 220 300)");
    let off_image = parse("LINESTRING ZM(38 72 200 300,38 73 220 300)");
    detached.push(off.clone());
    let result = grid.select(detached, OverlayOp::Union);
    assert_eq!(
        ordinary(&grid, &[result, off_image.clone()], OverlayOp::Intersection),
        off_image
    );
    let clip = grid.select(vec![area_row, grouped(upper, off)], OverlayOp::Intersection);
    assert!(
        ordinary(
            &grid,
            &[clip, parse("POINT(37 73)")],
            OverlayOp::Intersection
        )
        .is_empty()
    );
}

#[rstest::rstest]
#[case::authored_union(false, OverlayOp::Union)]
#[case::reversed_union(true, OverlayOp::Union)]
#[case::authored_intersection(false, OverlayOp::Intersection)]
#[case::reversed_intersection(true, OverlayOp::Intersection)]
fn mixed_axis_wires_keep_their_own_donors(#[case] reverse: bool, #[case] op: OverlayOp) {
    let grid = fixture();
    let [cap, bounded, upper] = sources(reverse);
    let extra = parse(if reverse {
        "LINESTRING ZM(37.25 73 220 300,37.25 72 200 300)"
    } else {
        "LINESTRING ZM(37.25 72 200 300,37.25 73 220 300)"
    });
    let rebuilt_box = parse(
        "POLYGON ZM((31 72 60 100,37 72 40 100,37 74 40 100,37 76 40 100,32 76 40 100,32 74 50 100,31 72 60 100))",
    );
    let extra_image = parse("LINESTRING ZM(37 72 200 300,37 73 220 300)");
    // The bottom rim and the independent southern wire are also
    // pinned to one ordinate. Their interval is separate from the
    // east meridian, the old upper bundle and the west contraction.
    let parallel = parse(if reverse {
        "LINESTRING ZM(35.25 71.75 320 400,33.25 71.75 300 400)"
    } else {
        "LINESTRING ZM(33.25 71.75 300 400,35.25 71.75 320 400)"
    });
    let parallel_image = parse("LINESTRING ZM(33 72 300 400,35 72 320 400)");

    let i = OverlayOp::Intersection;
    let u = OverlayOp::Union;
    let xor = OverlayOp::SymmetricDifference;
    let image_area = grouped(cap.clone(), rebuilt_box);
    let image_row = grouped(upper.clone(), extra_image);
    let expected_east = ordinary(&grid, &[image_area, image_row], op);
    if op == i {
        assert!(ordinary(&grid, &[bounded.clone(), extra.clone()], i).is_empty());
        for (y, z) in [(72, 120.), (73, 130.)] {
            let mark = parse(&format!("POINT(37 {y})"));
            let Shape::Point(hit) = ordinary(&grid, &[expected_east.clone(), mark], i) else {
                panic!("missing ordinary hit at {y}");
            };
            assert_eq!((hit.z(), hit.m()), (Some(z), None));
        }
        assert!(ordinary(&grid, &[bounded.clone(), parallel.clone()], i).is_empty());
    }
    let expected_mixed = ordinary(&grid, &[expected_east.clone(), parallel_image], u);
    let (mixed_terms, east_terms) = if op == u {
        // Union takes separate rows; the two original presentations reorder them differently.
        let mut east = separate_rows(reverse, cap, bounded, upper);
        east.push(extra);
        let mut mixed = east.clone();
        mixed.push(parallel);
        if reverse {
            mixed.reverse();
            east.rotate_right(2);
        }
        (mixed, east)
    } else {
        // Intersection takes one area row and one wire row, not five independent operands.
        let east = grouped(upper, extra);
        let mixed = grouped(east.clone(), parallel);
        let area = grouped(cap, bounded);
        if reverse {
            (vec![mixed, area.clone()], vec![east, area])
        } else {
            (vec![area.clone(), mixed], vec![area, east])
        }
    };
    let actual = grid.select(mixed_terms, op);
    let difference = ordinary(&grid, &[actual.clone(), expected_mixed], xor);
    assert!(
        difference.is_empty(),
        "mixed-axis support differs: {difference:?}"
    );
    for (mark, z) in [
        ("POINT(33 72)", 490. / 3.),
        ("POINT(35 72)", 530. / 3.),
        ("POINT(37 73)", 130.),
    ] {
        let Shape::Point(hit) = ordinary(&grid, &[actual.clone(), parse(mark)], i) else {
            panic!("missing mixed-axis station {mark}");
        };
        assert!((hit.z().unwrap() - z).abs() < 1e-8, "{mark}: {hit:?}");
        assert_eq!(hit.m(), None);
    }
    let got = grid.select(east_terms, op);
    assert!(ordinary(&grid, &[got.clone(), expected_east], xor).is_empty());
    for (y, z) in [(72, 120.), (73, 130.)] {
        let hit = ordinary(&grid, &[got.clone(), parse(&format!("POINT(37 {y})"))], i);
        let Shape::Point(hit) = hit else {
            panic!("missing published contact at {y}");
        };
        assert_eq!((hit.z(), hit.m()), (Some(z), None));
    }
}
