//! Planar grid reconstruction, withdrawal and row publication.

use super::*;

#[test]
fn member_restoration_keeps_its_mandatory_turn_out_of_survivor_marks() {
    // R=(1,0) comes from the shell's authored (5/8,3/8) and is
    // mandatory on the hole's opposite original carrier too. Thus
    // the two disputed chains both run (0,0)→R→(1,1) whenever the
    // polygon participates; their remaining arcs already share roots.
    let polygon = parse(
        "POLYGON ZM((0 0 99 999,0.25 0.125 99 999,0.625 0.375 99 999,1 0.625 99 999,2 -1 99 999,0 0 99 999),(0 0 99 999,0.375 0 99 999,1 0.625 99 999,2 -1 99 999,0 0 99 999))",
    );
    assert_eq!(polygon.area(), 13. / 128.);
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let remote = parse("POLYGON ZM((8 8 60 6,10 8 60 6,10 10 60 6,8 10 60 6,8 8 60 6))");
    for (survivor, with_remote) in [
        // A full-inventory chord conflict requires optional route recourse.
        (
            parse("LINESTRING ZM(-2 0 10 14,3 0 40 20)"),
            parse(
                "GEOMETRYCOLLECTION ZM(LINESTRING ZM(-2 0 10 14,3 0 40 20),POLYGON ZM((8 8 60 6,10 8 60 6,10 10 60 6,8 10 60 6,8 8 60 6)))",
            ),
        ),
        // The retired-only marks would bend this survivor off its chord.
        (
            parse("LINESTRING ZM(1 -2 10 14,2 2 42 22)"),
            parse(
                "GEOMETRYCOLLECTION ZM(LINESTRING ZM(1 -2 10 14,2 2 42 22),POLYGON ZM((8 8 60 6,10 8 60 6,10 10 60 6,8 10 60 6,8 8 60 6)))",
            ),
        ),
    ] {
        for [a, b] in [[&polygon, &survivor], [&survivor, &polygon]] {
            let inputs = [a.into(), b.into()];
            let union = ready(select(&inputs, grid, OverlayOp::Union).unwrap());
            assert_eq!(union.normalize().unwrap(), survivor.normalize().unwrap());
            assert!(ready(select(&inputs, grid, OverlayOp::Intersection).unwrap()).is_empty());
            let inputs = [(&remote).into(), a.into(), b.into()];
            let union = ready(select(&inputs, grid, OverlayOp::Union).unwrap());
            assert_eq!(union.normalize().unwrap(), with_remote.normalize().unwrap());
            assert!(ready(select(&inputs, grid, OverlayOp::Intersection).unwrap()).is_empty());
        }
    }
}

#[test]
fn restoration_with_a_witnessed_neighbor_rebuilds_the_shared_marks() {
    let area = parse(
        "POLYGON ZM((0 0 99 999,0.25 0.125 99 999,1 0.625 99 999,2 -1 99 999,0 0 99 999),(0 0 99 999,0.375 0 99 999,1 0.625 99 999,2 -1 99 999,0 0 99 999))",
    );
    let neighbor = parse(
        "POLYGON ZM((1.375 0.25 60 6,2.25 0.25 60 6,2.25 1.25 60 6,1.375 1.25 60 6,1.375 0.25 60 6))",
    );
    let line = parse("LINESTRING ZM(1 -2 10 14,2 2 42 22)");
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    // With the neighbor retained, its own contact mark (1,0) remains;
    // the extra (1,-1) station and old contact clock do not. Only the
    // neighbor and original line donate to the rebuilt contacts.
    let expected = parse("GEOMETRYCOLLECTION Z(MULTILINESTRING Z((1 -2 10,1 0 42),(2 1 48,2 2 42)),POLYGON Z((1 0 42,2 0 44,2 1 48,1 1 60,1 0 42)))").normalize().unwrap();
    for [a, b, c] in [[&area, &neighbor, &line], [&line, &neighbor, &area]] {
        let inputs = [a.into(), b.into(), c.into()];
        assert_eq!(
            ready(select(&inputs, grid, OverlayOp::Union).unwrap())
                .normalize()
                .unwrap(),
            expected
        );
        assert!(ready(select(&inputs, grid, OverlayOp::Intersection).unwrap()).is_empty());
    }
    let remote = parse("POLYGON Z((8 8 25,10 8 25,10 10 25,8 10 25,8 8 25))");
    let expected = parse("GEOMETRYCOLLECTION Z(MULTILINESTRING Z((1 -2 10,1 0 42),(2 1 48,2 2 42)),MULTIPOLYGON Z(((1 0 42,2 0 44,2 1 48,1 1 60,1 0 42)),((8 8 25,10 8 25,10 10 25,8 10 25,8 8 25))))").normalize().unwrap();
    for [a, b, c] in [[&area, &neighbor, &line], [&line, &neighbor, &area]] {
        let inputs = [(&remote).into(), a.into(), b.into(), c.into()];
        assert_eq!(
            ready(select(&inputs, grid, OverlayOp::Union).unwrap())
                .normalize()
                .unwrap(),
            expected
        );
        assert!(ready(select(&inputs, grid, OverlayOp::Intersection).unwrap()).is_empty());
    }

    // If the only purported neighbor donor is itself confined to R,
    // it supplies no surviving mark. The same competing member now
    // has its actual positive restoring word, independent of omission.
    let dead_neighbor = parse("POLYGON((1.375 0.25,1.4375 0.25,1.4375 0.375,1.375 0.25))");
    let point = parse("POINT(8 8)");
    let union = ready(
        select(
            &[(&area).into(), (&dead_neighbor).into(), (&point).into()],
            grid,
            OverlayOp::Union,
        )
        .unwrap(),
    );
    assert_eq!(union.area(), 0.5);
}

#[test]
fn restoration_preserves_the_witnessed_lobe_without_waiving_its_missing_neighbor() {
    let area = parse(
        "POLYGON ZM((0 0 99 999,0.25 0.125 99 999,1 0.625 99 999,2 -1 99 999,0 0 99 999),(0 0 99 999,0.375 0 99 999,1 0.625 99 999,2 -1 99 999,0 0 99 999))",
    );
    let neighbor = parse(
        "POLYGON ZM((1.375 0.25 60 6,2.25 0.25 60 6,2.25 1.25 60 6,2.375 1.25 60 6,2.25 1.375 60 6,2.25 1.25 60 6,1.375 1.25 60 6,1.375 0.25 60 6))",
    );
    let line = parse("LINESTRING ZM(1 -2 10 14,2 2 42 22)");
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let expected = parse("GEOMETRYCOLLECTION Z(MULTILINESTRING Z((1 -2 10,1 0 42),(2 1 55.2,2 2 42)),POLYGON Z((1 0 42,2 0 44,2 1 55.2,1 1 60,1 0 42)))").normalize().unwrap();
    for [a, b, c] in [[&area, &neighbor, &line], [&line, &neighbor, &area]] {
        let inputs = [a.into(), b.into(), c.into()];
        assert_eq!(
            ready(select(&inputs, grid, OverlayOp::Union).unwrap())
                .normalize()
                .unwrap(),
            expected
        );
        assert!(ready(select(&inputs, grid, OverlayOp::Intersection).unwrap()).is_empty());
    }
    // The same attached lobe can instead reach a distinct optional
    // station. Without the measured line's endpoint mark, preserve it.
    let restorable = parse(
        "POLYGON((1.375 0.25,2.25 0.25,2.25 1.25,2.375 1.25,2.5 1.625,2.25 1.25,1.375 1.25,1.375 0.25))",
    );
    let point = parse("POINT(8 8)");
    let inputs = [(&area).into(), (&restorable).into(), (&point).into()];
    assert_eq!(
        ready(select(&inputs, grid, OverlayOp::Union).unwrap()).area(),
        1.5
    );
}

#[test]
fn reciprocal_restoration_keeps_a_partial_writable_mask() {
    let upper = parse(
        "POLYGON ZM((0 0 10 14,0.25 0.125 10 14,1 0.625 10 14,2 -1 10 14,0 0 10 14,0 3 10 14,20 3 100 140,20 0 100 140,20.25 0.125 100 140,21 0.625 100 140,22 -1 100 140,20 0 100 140,20 3 100 140,0 3 10 14,0 0 10 14),(0 0 10 14,0.375 0 10 14,1 0.625 10 14,2 -1 10 14,0 0 10 14),(20 0 100 140,20.375 0 100 140,21 0.625 100 140,22 -1 100 140,20 0 100 140))",
    );
    let lower = parse(
        "POLYGON ZM((3 -1 77 777,2.75 -1.125 77 777,2 -1.625 77 777,1 0 77 777,3 -1 77 777,3 -4 77 777,23 -4 177 1777,23 -1 177 1777,22.75 -1.125 177 1777,22 -1.625 177 1777,21 0 177 1777,23 -1 177 1777,23 -4 177 1777,3 -4 77 777,3 -1 77 777),(3 -1 77 777,2.625 -1 77 777,2 -1.625 77 777,1 0 77 777,3 -1 77 777),(23 -1 177 1777,22.625 -1 177 1777,22 -1.625 177 1777,21 0 177 1777,23 -1 177 1777))",
    );
    // Each independent point pins one of the first pair's inverse
    // chains even when the competing polygon is omitted.
    let pins = parse("MULTIPOINT ZM((1 0 77 777),(2 -1 10 14))");
    let expected = parse("GEOMETRYCOLLECTION ZM(MULTIPOINT ZM((1 0 77 777),(2 -1 10 14)),POLYGON ZM((20 0 100 140,21 0 100 140,21 1 100 140,20 0 100 140)))").normalize().unwrap();
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let overlay = |shapes: &[&Shape], operation| {
        let inputs = shapes.iter().copied().map(Into::into).collect::<Vec<_>>();
        select(&inputs, grid, operation).unwrap()
    };
    assert_eq!(
        ready(overlay(&[&upper, &pins], OverlayOp::Union))
            .normalize()
            .unwrap(),
        expected,
        "the upper partial mask is independently writable"
    );
    assert_eq!(
        ready(overlay(&[&upper, &lower, &pins], OverlayOp::Union))
            .normalize()
            .unwrap(),
        expected
    );
    assert!(ready(overlay(&[&upper, &lower, &pins], OverlayOp::Intersection)).is_empty());
}

#[test]
fn reciprocal_restoration_keeps_a_witness_through_an_odd_owner_cycle() {
    // Each original shell owns two lenses. Three independently retraced
    // corridors connect them without supplying any competing turn.
    let p = parse(
        "POLYGON ZM((0 0 10 14,0.25 0.125 10 14,1 0.625 10 14,2 -1 10 14,0 0 10 14,0 3 10 14,20 3 100 140,20 0 100 140,20.25 0.125 100 140,21 0.625 100 140,22 -1 100 140,20 0 100 140,20 3 100 140,0 3 10 14,0 0 10 14),(0 0 10 14,0.375 0 10 14,1 0.625 10 14,2 -1 10 14,0 0 10 14),(20 0 100 140,20.375 0 100 140,21 0.625 100 140,22 -1 100 140,20 0 100 140))",
    );
    let q = parse(
        "POLYGON ZM((23 -1 177 1777,22.75 -1.125 177 1777,22 -1.625 177 1777,21 0 177 1777,23 -1 177 1777,23 4 177 1777,40 4 200 240,40 0 200 240,40.25 0.125 200 240,41 0.625 200 240,42 -1 200 240,40 0 200 240,40 4 200 240,23 4 177 1777,23 -1 177 1777),(23 -1 177 1777,22.625 -1 177 1777,22 -1.625 177 1777,21 0 177 1777,23 -1 177 1777),(40 0 200 240,40.375 0 200 240,41 0.625 200 240,42 -1 200 240,40 0 200 240))",
    );
    let r = parse(
        "POLYGON ZM((3 -1 77 777,2.75 -1.125 77 777,2 -1.625 77 777,1 0 77 777,3 -1 77 777,3 -4 77 777,43 -4 277 2777,43 -1 277 2777,42.75 -1.125 277 2777,42 -1.625 277 2777,41 0 277 2777,43 -1 277 2777,43 -4 277 2777,3 -4 77 777,3 -1 77 777),(3 -1 77 777,2.625 -1 77 777,2 -1.625 77 777,1 0 77 777,3 -1 77 777),(43 -1 277 2777,42.625 -1 277 2777,42 -1.625 277 2777,41 0 277 2777,43 -1 277 2777))",
    );
    let point = parse("POINT ZM(8 8 30 16)");
    let expected = parse("GEOMETRYCOLLECTION ZM(POINT ZM(8 8 30 16),MULTIPOLYGON ZM(((0 0 10 14,1 0 10 14,1 1 10 14,0 0 10 14)),((20 0 100 140,21 0 100 140,21 1 100 140,20 0 100 140))))").normalize().unwrap();
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let union = |shapes: &[&Shape]| {
        let inputs = shapes.iter().copied().map(Into::into).collect::<Vec<_>>();
        ready(select(&inputs, grid, OverlayOp::Union).unwrap())
            .normalize()
            .unwrap()
    };
    assert_eq!(
        union(&[&p, &point]),
        expected,
        "the direct original member witness has no corridor artifacts"
    );
    assert_eq!(union(&[&p, &q, &r, &point]), expected);
}

#[test]
fn reciprocal_lobes_keep_their_single_original_owner() {
    let member = parse(
        "POLYGON ZM((0 0 10 14,0.25 0.125 10 14,1 0.625 10 14,2 -1 10 14,0 0 10 14,0 3 10 14,20 3 100 140,20 0 100 140,20.25 0.125 100 140,21 0.625 100 140,22 -1 100 140,20 0 100 140,20 3 100 140,0 3 10 14,0 0 10 14),(0 0 10 14,0.375 0 10 14,1 0.625 10 14,2 -1 10 14,0 0 10 14),(20 0 100 140,20.375 0 100 140,21 0.625 100 140,22 -1 100 140,20 0 100 140))",
    );
    let b = parse(
        "POLYGON ZM((3 -1 77 777,2.75 -1.125 77 777,2 -1.625 77 777,1 0 77 777,3 -1 77 777),(3 -1 77 777,2.625 -1 77 777,2 -1.625 77 777,1 0 77 777,3 -1 77 777))",
    );
    let d = parse(
        "POLYGON ZM((23 -1 177 1777,22.75 -1.125 177 1777,22 -1.625 177 1777,21 0 177 1777,23 -1 177 1777),(23 -1 177 1777,22.625 -1 177 1777,22 -1.625 177 1777,21 0 177 1777,23 -1 177 1777))",
    );
    let point = parse("POINT ZM(8 8 30 16)");
    let expected = parse("GEOMETRYCOLLECTION ZM(POINT ZM(8 8 30 16),MULTIPOLYGON ZM(((0 0 10 14,1 0 10 14,1 1 10 14,0 0 10 14)),((20 0 100 140,21 0 100 140,21 1 100 140,20 0 100 140))))").normalize().unwrap();
    let other = parse("GEOMETRYCOLLECTION ZM(POINT ZM(8 8 30 16),MULTIPOLYGON ZM(((2 -2 77 777,3 -1 77 777,2 -1 77 777,2 -2 77 777)),((22 -2 177 1777,23 -1 177 1777,22 -1 177 1777,22 -2 177 1777))))").normalize().unwrap();
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    assert_eq!(
        ready(select(&[(&member).into(), (&point).into()], grid, OverlayOp::Union).unwrap())
            .normalize()
            .unwrap(),
        expected,
        "keeping the original member preserves both lobes without its bridge"
    );
    assert_eq!(
        ready(
            select(
                &[(&b).into(), (&d).into(), (&point).into()],
                grid,
                OverlayOp::Union
            )
            .unwrap()
        )
        .normalize()
        .unwrap(),
        other,
        "retiring the original member permits both competitors"
    );
    for inputs in [[&member, &b, &d, &point], [&d, &point, &b, &member]] {
        let inputs = inputs.map(Into::into);
        let result = select(&inputs, grid, OverlayOp::Union).unwrap();
        assert_eq!(ready(result).normalize().unwrap(), expected);
        assert!(ready(select(&inputs, grid, OverlayOp::Intersection).unwrap()).is_empty());
    }
}

#[test]
fn reciprocal_restoration_keeps_independently_fixed_partial_loss() {
    let a = parse(
        "POLYGON ZM((0 0 10 14,0.25 0.125 10 14,1 0.625 10 14,2 -1 10 14,0 0 10 14),(0 0 10 14,0.375 0 10 14,1 0.625 10 14,2 -1 10 14,0 0 10 14))",
    );
    let b = parse(
        "POLYGON ZM((3 -1 77 777,2.75 -1.125 77 777,2 -1.625 77 777,1 0 77 777,3 -1 77 777),(3 -1 77 777,2.625 -1 77 777,2 -1.625 77 777,1 0 77 777,3 -1 77 777))",
    );
    let diamond = parse(
        "POLYGON ZM((16 -0.625 40 17,18 0.375 40 17,18 0.75 40 17,16 0 40 17,16 -0.625 40 17),(16.75 -0.25 88 888,16.875 0 88 888,16.75 0.28125 88 888,16.625 0 88 888,16.75 -0.25 88 888))",
    );
    let hosted = parse("POINT ZM(16.75 0 70 17)");
    let preferred = parse("MULTIPOLYGON ZM(((0 0 10 14,1 0 10 14,1 1 10 14,0 0 10 14)),((17 0 50 17,18 0 40 17,18 1 40 17,17 0 50 17)))").normalize().unwrap();
    let alternate = parse("MULTIPOLYGON ZM(((2 -2 77 777,3 -1 77 777,2 -1 77 777,2 -2 77 777)),((17 0 50 17,18 0 40 17,18 1 40 17,17 0 50 17)))").normalize().unwrap();
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    for (survivor, expected) in [(&a, &preferred), (&b, &alternate)] {
        let result = select(
            &[survivor.into(), (&diamond).into(), (&hosted).into()],
            grid,
            OverlayOp::Union,
        )
        .unwrap();
        assert_eq!(&ready(result).normalize().unwrap(), expected);
    }
    for inputs in [[&a, &b, &diamond, &hosted], [&hosted, &diamond, &b, &a]] {
        let inputs = inputs.map(Into::into);
        let result = select(&inputs, grid, OverlayOp::Union).unwrap();
        assert_eq!(ready(result).normalize().unwrap(), preferred);
        assert!(ready(select(&inputs, grid, OverlayOp::Intersection).unwrap()).is_empty());
    }
}

#[test]
fn reciprocal_restoration_selects_one_original_measured_witness() {
    let a = parse(
        "POLYGON ZM((0 0 10 14,0.25 0.125 10 14,1 0.625 10 14,2 -1 10 14,0 0 10 14),(0 0 10 14,0.375 0 10 14,1 0.625 10 14,2 -1 10 14,0 0 10 14))",
    );
    let b = parse(
        "POLYGON ZM((3 -1 77 777,2.75 -1.125 77 777,2 -1.625 77 777,1 0 77 777,3 -1 77 777),(3 -1 77 777,2.625 -1 77 777,2 -1.625 77 777,1 0 77 777,3 -1 77 777))",
    );
    let reversed = parse(
        "POLYGON ZM((1 0 77 777,2 -1.625 77 777,2.75 -1.125 77 777,3 -1 77 777,1 0 77 777),(1 0 77 777,2 -1.625 77 777,2.625 -1 77 777,3 -1 77 777,1 0 77 777))",
    );
    let point = parse("POINT ZM(8 8 30 16)");
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let expected = parse("GEOMETRYCOLLECTION ZM(POINT ZM(8 8 30 16),POLYGON ZM((0 0 10 14,1 0 10 14,1 1 10 14,0 0 10 14)))").normalize().unwrap();
    for shapes in [[&a, &b, &point], [&point, &b, &a], [&reversed, &a, &point]] {
        let inputs = shapes.map(Into::into);
        assert_eq!(
            ready(select(&inputs, grid, OverlayOp::Union).unwrap())
                .normalize()
                .unwrap(),
            expected
        );
        assert!(ready(select(&inputs, grid, OverlayOp::Intersection).unwrap()).is_empty());
    }
    let alternate = parse("GEOMETRYCOLLECTION ZM(POINT ZM(8 8 30 16),POLYGON ZM((2 -2 77 777,3 -1 77 777,2 -1 77 777,2 -2 77 777)))").normalize().unwrap();
    assert_eq!(
        ready(select(&[(&b).into(), (&point).into()], grid, OverlayOp::Union).unwrap())
            .normalize()
            .unwrap(),
        alternate
    );

    let line = parse("LINESTRING ZM(12 2 3 4,14 2 7 8)");
    let remote = parse("POLYGON ZM((8 0 100 5,10 0 100 5,10 2 100 5,8 2 100 5,8 0 100 5))");
    for (survivors, wkt) in [
        (
            &[&line][..],
            "GEOMETRYCOLLECTION ZM(POINT ZM(8 8 30 16),LINESTRING ZM(12 2 3 4,14 2 7 8),POLYGON ZM((0 0 10 14,1 0 10 14,1 1 10 14,0 0 10 14)))",
        ),
        (
            &[&remote][..],
            "GEOMETRYCOLLECTION ZM(POINT ZM(8 8 30 16),MULTIPOLYGON ZM(((0 0 10 14,1 0 10 14,1 1 10 14,0 0 10 14)),((8 0 100 5,10 0 100 5,10 2 100 5,8 2 100 5,8 0 100 5))))",
        ),
        (
            &[&line, &remote][..],
            "GEOMETRYCOLLECTION ZM(POINT ZM(8 8 30 16),LINESTRING ZM(12 2 3 4,14 2 7 8),MULTIPOLYGON ZM(((0 0 10 14,1 0 10 14,1 1 10 14,0 0 10 14)),((8 0 100 5,10 0 100 5,10 2 100 5,8 2 100 5,8 0 100 5))))",
        ),
    ] {
        let mut inputs = survivors
            .iter()
            .copied()
            .chain([&b, &point, &a])
            .map(Into::into)
            .collect::<Vec<_>>();
        let expected = parse(wkt).normalize().unwrap();
        for _ in 0..2 {
            assert_eq!(
                ready(select(&inputs, grid, OverlayOp::Union).unwrap())
                    .normalize()
                    .unwrap(),
                expected
            );
            assert!(ready(select(&inputs, grid, OverlayOp::Intersection).unwrap()).is_empty());
            inputs.reverse();
        }
    }

    let c = parse(
        "POLYGON ZM((20 0 100 140,20.25 0.125 100 140,21 0.625 100 140,22 -1 100 140,20 0 100 140),(20 0 100 140,20.375 0 100 140,21 0.625 100 140,22 -1 100 140,20 0 100 140))",
    );
    let d = parse(
        "POLYGON ZM((23 -1 177 1777,22.75 -1.125 177 1777,22 -1.625 177 1777,21 0 177 1777,23 -1 177 1777),(23 -1 177 1777,22.625 -1 177 1777,22 -1.625 177 1777,21 0 177 1777,23 -1 177 1777))",
    );
    let preferred = parse("GEOMETRYCOLLECTION ZM(POINT ZM(8 8 30 16),MULTIPOLYGON ZM(((0 0 10 14,1 0 10 14,1 1 10 14,0 0 10 14)),((20 0 100 140,21 0 100 140,21 1 100 140,20 0 100 140))))").normalize().unwrap();
    for shapes in [[&a, &b, &c, &d, &point], [&d, &point, &c, &b, &a]] {
        let inputs = shapes.map(Into::into);
        assert_eq!(
            ready(select(&inputs, grid, OverlayOp::Union).unwrap())
                .normalize()
                .unwrap(),
            preferred
        );
        assert!(ready(select(&inputs, grid, OverlayOp::Intersection).unwrap()).is_empty());
    }
    let other = parse("GEOMETRYCOLLECTION ZM(POINT ZM(8 8 30 16),MULTIPOLYGON ZM(((2 -2 77 777,3 -1 77 777,2 -1 77 777,2 -2 77 777)),((22 -2 177 1777,23 -1 177 1777,22 -1 177 1777,22 -2 177 1777))))").normalize().unwrap();
    assert_eq!(
        ready(
            select(
                &[(&b).into(), (&d).into(), (&point).into()],
                grid,
                OverlayOp::Union
            )
            .unwrap()
        )
        .normalize()
        .unwrap(),
        other
    );

    // Moving B's return off A's mandatory turn allows both labels in
    // the same inventory. A singleton no longer has a joint exclusion.
    let shifted = parse(
        "POLYGON ZM((6 -1 77 777,5.75 -1.125 77 777,5 -1.625 77 777,4 0 77 777,6 -1 77 777),(6 -1 77 777,5.625 -1 77 777,5 -1.625 77 777,4 0 77 777,6 -1 77 777))",
    );
    let both = parse("GEOMETRYCOLLECTION ZM(POINT ZM(8 8 30 16),MULTIPOLYGON ZM(((0 0 10 14,1 0 10 14,1 1 10 14,0 0 10 14)),((5 -2 77 777,6 -1 77 777,5 -1 77 777,5 -2 77 777))))").normalize().unwrap();
    assert_eq!(
        ready(
            select(
                &[(&a).into(), (&shifted).into(), (&point).into()],
                grid,
                OverlayOp::Union
            )
            .unwrap()
        )
        .normalize()
        .unwrap(),
        both
    );
}

#[test]
fn independent_withdrawal_can_enable_a_second_restoration_proof() {
    let a = parse(
        "POLYGON ZM((0 0 10 14,0.25 0.125 10 14,1 0.625 10 14,2 -1 10 14,0 0 10 14),(0 0 10 14,0.375 0 10 14,1 0.625 10 14,2 -1 10 14,0 0 10 14))",
    );
    let b = parse(
        "POLYGON ZM((-1 1 99 999,-0.75 1.125 99 999,-0.375 1.375 99 999,0 1.625 99 999,1 0 99 999,-1 1 99 999),(-1 1 99 999,-0.625 1 99 999,0 1.625 99 999,1 0 99 999,-1 1 99 999))",
    );
    let c = parse(
        "POLYGON ZM((1 -1 77 777,1.25 -0.875 77 777,2 -0.375 77 777,3 -2 77 777,1 -1 77 777),(1 -1 77 777,1.375 -1 77 777,2 -0.375 77 777,3 -2 77 777,1 -1 77 777))",
    );
    let point = parse("POINT ZM(8 8 30 16)");
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let expected = parse("GEOMETRYCOLLECTION ZM(POINT ZM(8 8 30 16),POLYGON ZM((0 0 10 14,1 0 10 14,1 1 10 14,0 0 10 14)))").normalize().unwrap();
    for inputs in [[&a, &b, &c, &point], [&point, &c, &b, &a]] {
        let inputs = inputs.map(Into::into);
        assert_eq!(
            ready(select(&inputs, grid, OverlayOp::Union).unwrap())
                .normalize()
                .unwrap(),
            expected
        );
        assert!(ready(select(&inputs, grid, OverlayOp::Intersection).unwrap()).is_empty());
    }
    // C is a genuine positive alternative without A's mandatory mark.
    let survivor = ready(select(&[(&c).into(), (&point).into()], grid, OverlayOp::Union).unwrap());
    assert_eq!(survivor.normalize().unwrap(), parse("GEOMETRYCOLLECTION ZM(POINT ZM(8 8 30 16),POLYGON ZM((1 -1 77 777,2 -1 77 777,2 0 77 777,1 -1 77 777)))").normalize().unwrap());
}

#[test]
fn independent_withdrawal_releases_another_members_restoring_turn() {
    let a = parse(
        "POLYGON ZM((0 0 10 14,0.25 0.125 10 14,1 0.625 10 14,2 -1 10 14,0 0 10 14),(0 0 10 14,0.375 0 10 14,1 0.625 10 14,2 -1 10 14,0 0 10 14))",
    );
    let b = parse(
        "POLYGON ZM((-1 1 99 999,-0.75 1.125 99 999,-0.375 1.375 99 999,0 1.625 99 999,1 0 99 999,-1 1 99 999),(-1 1 99 999,-0.625 1 99 999,0 1.625 99 999,1 0 99 999,-1 1 99 999))",
    );
    let point = parse("POINT ZM(8 8 30 16)");
    let grid = PlanarGrid::new((1., 1.), (0., 0.));
    let expected = parse("GEOMETRYCOLLECTION ZM(POINT ZM(8 8 30 16),POLYGON ZM((0 0 10 14,1 0 10 14,1 1 10 14,0 0 10 14)))").normalize().unwrap();
    for [first, second, last] in [[&a, &b, &point], [&point, &b, &a]] {
        let inputs = [first.into(), second.into(), last.into()];
        assert_eq!(
            ready(select(&inputs, grid, OverlayOp::Union).unwrap())
                .normalize()
                .unwrap(),
            expected
        );
        assert!(ready(select(&inputs, grid, OverlayOp::Intersection).unwrap()).is_empty());
    }
    // Removing B's authored (-3/8,11/8) turn gives B an independent
    // restoring word. The fixed-zero proof cannot borrow A's marks.
    let restoring_b =
        parse("POLYGON((-1 1,-0.75 1.125,0 1.625,1 0,-1 1),(-1 1,-0.625 1,0 1.625,1 0,-1 1))");
    assert_eq!(
        ready(
            select(
                &[(&restoring_b).into(), (&point).into()],
                grid,
                OverlayOp::Union
            )
            .unwrap()
        )
        .area(),
        0.5
    );
}

#[test]
fn cartesian_grid_consumers_share_original_rows_without_pairwise_reduction() {
    let a = parse("LINESTRING Z(0 -0.25 0,4 -0.25 0)");
    let b = parse("LINESTRING Z(4 0 20,0 0 20)");
    let c = parse("LINESTRING Z(0 0.25 100,4 0.25 100)");
    let unrelated = parse("POINT Z(2 0 777)");
    let empty = parse("LINESTRING Z EMPTY");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let array = rows(
        vec![
            a.clone(),
            unrelated.clone(),
            b.clone(),
            c.clone(),
            empty.clone(),
        ],
        &[1],
    );
    let gather = array.select([3, 1, 2, 0].into_iter()).unwrap();
    let joint = ready(aggregate(&gather, grid, OverlayOp::Intersection).unwrap())
        .normalize()
        .unwrap();
    assert_eq!(joint, parse("LINESTRING Z(0 0 40,4 0 40)"));
    let pair = ready(select(&[(&a).into(), (&b).into()], grid, OverlayOp::Intersection).unwrap());
    let folded = ready(
        select(
            &[(&pair).into(), (&c).into()],
            grid,
            OverlayOp::Intersection,
        )
        .unwrap(),
    )
    .normalize()
    .unwrap();
    assert_eq!(folded, parse("LINESTRING Z(0 0 55,4 0 55)"));
    let groups = ready(grouped(&array, &[7, 99, 7, 7, 3], grid).unwrap());
    assert_eq!(groups.iter().map(|(key, _)| *key).collect::<Vec<_>>(), [
        7, 3
    ]);
    assert_eq!(groups[0].1.normalize().unwrap(), joint);
    assert_eq!(groups[1].1, empty);
    let all_missing = array.select(std::iter::once(1)).unwrap();
    assert!(ready(grouped(&all_missing, &[99], grid).unwrap()).is_empty());
    let batch = ready(
        binary(
            Column::Array(&gather),
            Column::Scalar((&unrelated).into()),
            grid,
            OverlayOp::Intersection,
        )
        .unwrap(),
    );
    assert!(batch[1].is_none());
    assert!(
        batch
            .iter()
            .flatten()
            .all(|shape| matches!(shape, Shape::Point(_)))
    );
    // Physical packed storage: these two points bind only to their own
    // binary pairs even though both would be marks in a joint aggregate.
    let packed =
        crate::PyGeometryArray::storage_from_shapes(vec![unrelated, parse("POINT Z(3 0 999)")])
            .unwrap();
    let packed = ArrayRows::admit(Arc::new(packed), None, StorageLayout::LogicalRows).unwrap();
    let binary = ready(
        binary(
            Column::Scalar((&a).into()),
            Column::Array(&packed),
            grid,
            OverlayOp::Union,
        )
        .unwrap(),
    );
    assert!(!binary[0].as_ref().unwrap().any_point(|p| p.x == 3.0));
    assert!(!binary[1].as_ref().unwrap().any_point(|p| p.x == 2.0));
}

#[test]
fn cartesian_grid_absent_aggregate_is_not_a_present_empty() {
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    let empty = parse("POINT Z EMPTY");
    let absent = rows(vec![empty.clone()], &[0]);
    assert!(matches!(
        aggregate(&absent, grid, OverlayOp::Intersection)
            .unwrap_err()
            .kind(),
        crate::error::ErrorKind::Geometry(GeometryErrorKind::EmptyGeometrySequence {
            operation: "intersection_all",
        })
    ));
    let present = rows(vec![empty.clone()], &[]);
    assert_eq!(
        ready(aggregate(&present, grid, OverlayOp::Intersection).unwrap()),
        empty
    );
}

#[test]
fn cartesian_grid_groups_do_not_publish_a_prefix_on_incompatibility() {
    let array = rows(
        vec![
            parse("POINT(9 9)"),
            parse("LINESTRING(0.375 0,1 0.625)"),
            parse("LINESTRING(0.375 0.0625,1 0.6875)"),
            parse("LINESTRING(0.375 0.125,1 0.75)"),
        ],
        &[],
    );
    assert!(matches!(
        grouped(
            &array,
            &[0, 1, 1, 1],
            PlanarGrid::new((1.0, 1.0), (0.0, 0.0))
        )
        .unwrap(),
        GridOutcome::Incompatible(1)
    ));
}

#[test]
fn mixed_private_caller_publishes_lossless_source_candidate_and_native_fields() {
    let area = parse("POLYGON((0 0,0.25 0.125,1 0.625,2 -1,0 0),(0 0,0.375 0,1 0.625,2 -1,0 0))");
    let line = parse("LINESTRING Z(8 0 21,9 0 22)");
    let point = parse("POINT Z(8 2 30)");
    let grid = PlanarGrid::new((1.0, 1.0), (0.0, 0.0));
    // The production publisher groups exact output parts by axes; the
    // XY polygon and the XYZ point/line group are distinct containers.
    let expected = parse("GEOMETRYCOLLECTION(POLYGON((0 0,1 0,1 1,0 0)),GEOMETRYCOLLECTION Z(LINESTRING Z(8 0 21,9 0 22),POINT Z(8 2 30)))").normalize().unwrap();
    let array = rows(vec![line, point, area], &[]);
    let gathered = array.select([2, 0, 1].into_iter()).unwrap();
    for source in [&array, &gathered] {
        assert_eq!(
            ready(aggregate(source, grid, OverlayOp::Union).unwrap())
                .normalize()
                .unwrap(),
            expected
        );
        assert_eq!(
            ready(aggregate(source, grid, OverlayOp::Intersection).unwrap()),
            parse("POINT Z EMPTY")
        );
    }
}
