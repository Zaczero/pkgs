use std::ops::ControlFlow;

use super::super::events::{ContactPoint, compare_cut_events, exact_piece_contacts};
use super::super::{
    ChartNoder, CutEvent, ExactChartPoint, ExactQuotientKey, FallibleAvl, compare_quotient_keys,
    quotient_key,
};
use super::support::{degrees, inventory, line, ring};
use crate::error::ErrorKind;
use crate::geometry::embedding_search::account::EvaluationBudget;
use crate::geometry::generated_budget::GENERATED_ITEM_LIMIT;
use crate::geometry::tessellation::exact::ExactRational;
use crate::geometry::{
    ExpansionBudget, GeometryErrorKind, Polygon, Shape, for_each_candidate_pair,
};
use crate::work::Unmetered;

#[rstest::rstest]
#[case::endpoint_touch("endpoint touch", [(0.0, 0.0), (2.0, 0.0)], [(2.0, 0.0), (2.0, 3.0)], vec![(2.0, 0.0, 1.0, 0.0)])]
#[case::endpoint_on_interior("endpoint on interior", [(0.0, 0.0), (4.0, 0.0)], [(2.0, 0.0), (2.0, 3.0)], vec![(2.0, 0.0, 0.5, 0.0)])]
#[case::collinear_endpoint_touch("collinear endpoint touch", [(0.0, 0.0), (2.0, 0.0)], [(2.0, 0.0), (4.0, 0.0)], vec![(2.0, 0.0, 1.0, 0.0)])]
#[case::partial_overlap("partial overlap", [(0.0, 0.0), (4.0, 0.0)], [(2.0, 0.0), (6.0, 0.0)], vec![(4.0, 0.0, 1.0, 0.5), (2.0, 0.0, 0.5, 0.0)])]
#[case::coincident_reversed("coincident reversed", [(0.0, 0.0), (4.0, 0.0)], [(4.0, 0.0), (0.0, 0.0)], vec![(0.0, 0.0, 0.0, 1.0), (4.0, 0.0, 1.0, 0.0)])]
#[case::coincident_forward("coincident forward", [(0.0, 0.0), (4.0, 0.0)], [(0.0, 0.0), (4.0, 0.0)], vec![(0.0, 0.0, 0.0, 0.0), (4.0, 0.0, 1.0, 1.0)])]
fn pair_contacts_preserve_endpoint_ownership_and_each_exact_parameter(
    #[case] name: &'static str,
    #[case] left: [(f64, f64); 2],
    #[case] right: [(f64, f64); 2],
    #[case] expected: Vec<(f64, f64, f64, f64)>,
) {
    let sources = inventory(degrees(), &[line(&left), line(&right)]);
    let mut actual = Vec::new();
    exact_piece_contacts(
        &sources.pieces[0],
        &sources.pieces[1],
        &mut Unmetered,
        |point, left, right, _work| {
            let ContactPoint::Endpoint(point) = point else {
                panic!("{name}: a source endpoint was reconstructed");
            };
            actual.push((point.clone(), left, right));
            Ok(())
        },
    )
    .expect("exact pair contacts");
    assert_eq!(actual.len(), expected.len(), "{name}");
    for ((point, left, right), (x, y, left_t, right_t)) in actual.iter().zip(expected) {
        let expected =
            ExactChartPoint::from_rationals(ExactRational::from_f64(x), ExactRational::from_f64(y));
        assert!(point.same_position(&expected).unwrap(), "{name}");
        assert!(
            left.try_cmp(&ExactRational::from_f64(left_t))
                .unwrap()
                .is_eq()
        );
        assert!(
            right
                .try_cmp(&ExactRational::from_f64(right_t))
                .unwrap()
                .is_eq()
        );
    }
}

#[test]
fn interior_crossing_remains_constructed_and_refuses_new_node_expansion() {
    let sources = inventory(degrees(), &[
        line(&[(0.0, 0.0), (3.0, 3.0)]),
        line(&[(0.0, 2.0), (3.0, 0.0)]),
    ]);
    let mut contacts = 0;
    exact_piece_contacts(
        &sources.pieces[0],
        &sources.pieces[1],
        &mut Unmetered,
        |point, left, right, _work| {
            let ContactPoint::Constructed(point) = point else {
                panic!("a proper rational crossing is not a seeded endpoint");
            };
            let fifth = ExactRational::from_f64(5.0);
            let coordinate = ExactRational::from_f64(6.0).try_quotient(&fifth).unwrap();
            let parameter = ExactRational::from_f64(2.0).try_quotient(&fifth).unwrap();
            assert!(point.x.try_cmp(&coordinate).unwrap().is_eq());
            assert!(point.y.try_cmp(&coordinate).unwrap().is_eq());
            assert!(left.try_cmp(&parameter).unwrap().is_eq());
            assert!(right.try_cmp(&parameter).unwrap().is_eq());
            contacts += 1;
            Ok(())
        },
    )
    .expect("proper crossing contacts");
    assert_eq!(contacts, 1);

    let mut budget = ExpansionBudget::new("contact_test", "exact chart");
    budget
        .add(GENERATED_ITEM_LIMIT)
        .expect("full generated allowance");
    let error = sources
        .node(&mut budget)
        .expect_err("a new node must be charged");
    assert!(matches!(
        error.kind(),
        ErrorKind::Geometry(GeometryErrorKind::GeneratedOutputTooLarge {
            operation: "contact_test",
            ..
        })
    ));
}

#[test]
fn pair_refinement_refuses_primitive_work_before_emitting_a_contact() {
    let sources = inventory(degrees(), &[
        line(&[(0.0, 0.0), (2.0, 0.0)]),
        line(&[(2.0, 0.0), (2.0, 3.0)]),
    ]);
    let mut work = EvaluationBudget::with_remaining_ticks_for_test("contact_test", 0, 0)
        .expect("exhausted primitive allowance");
    let mut contacts = 0;
    let error = exact_piece_contacts(
        &sources.pieces[0],
        &sources.pieces[1],
        &mut work,
        |_, _, _, _| {
            contacts += 1;
            Ok(())
        },
    )
    .expect_err("exact contact work cannot bypass its supplied account");
    assert_eq!(contacts, 0);
    assert!(matches!(
        error.kind(),
        ErrorKind::Geometry(GeometryErrorKind::ExactEmbeddingSearchLimit {
            operation: "contact_test",
            ..
        })
    ));
}

#[rstest::rstest]
#[case::longitude_0_0(0.0, 0.0)]
#[case::longitude_180_0(180.0, -180.0)]
fn coincident_contacts_keep_each_source_occurrence_across_seam_aliases(
    #[case] longitude: f64,
    #[case] alias: f64,
) {
    let sources = inventory(degrees(), &[
        line(&[(longitude, 0.0), (longitude, 4.0)]),
        line(&[(alias, 4.0), (alias, 0.0)]),
        line(&[(longitude, 0.0), (longitude, 4.0)]),
    ]);
    let mut budget = ExpansionBudget::new("contact_test", "exact chart");
    let chart = sources.node(&mut budget).expect("coincident source noding");
    assert_eq!(chart.nodes.len(), 2);
    let mut owners = chart
        .atoms
        .iter()
        .flat_map(|atom| &atom.owners)
        .map(|owner| {
            assert!(owner.source_range.start.is_zero());
            assert!(owner.source_range.end.is_one());
            owner.source_edge.0
        })
        .collect::<Vec<_>>();
    owners.sort_unstable();
    assert_eq!(owners, [0, 1, 2]);
    assert_eq!(budget.used(), 0);
}

#[test]
fn grid_contacts_reuse_seeded_endpoints_without_constructed_key_search() {
    let shapes = (0..3)
        .flat_map(|y| {
            (0..4).map(move |x| {
                let x = f64::from(x);
                let y = f64::from(y);
                Shape::Polygon(Polygon::new(
                    ring(&[
                        (x, y),
                        (x + 1.0, y),
                        (x + 1.0, y + 1.0),
                        (x, y + 1.0),
                        (x, y),
                    ]),
                    vec![],
                ))
            })
        })
        .collect::<Vec<_>>();
    let sources = inventory(degrees(), &shapes);
    let mut cuts = FallibleAvl::with_capacity(96);
    let mut nodes = FallibleAvl::with_capacity(20);
    let mut work = Unmetered;
    let mut compare_cuts =
        |left: &CutEvent, right: &CutEvent, _: &mut Unmetered| compare_cut_events(left, right);
    for piece in &sources.pieces {
        for (parameter, point) in [
            (ExactRational::zero(), &piece.start),
            (ExactRational::one(), &piece.end),
        ] {
            cuts.insert_with_work(
                CutEvent {
                    piece: piece.id,
                    parameter,
                    point: point.clone(),
                },
                &mut work,
                &mut compare_cuts,
            )
            .unwrap();
            nodes
                .insert(
                    quotient_key(sources.frame, point).unwrap(),
                    &mut compare_quotient_keys,
                )
                .unwrap();
        }
    }
    let mut comparisons = 0;
    let mut compare_keys =
        |left: &ExactQuotientKey, right: &ExactQuotientKey, _: &mut Unmetered| {
            comparisons += 1;
            compare_quotient_keys(left, right)
        };
    let mut budget = ExpansionBudget::new("contact_test", "exact chart");
    let proxies = sources
        .pieces
        .iter()
        .map(|piece| piece.outward_proxy().unwrap().unwrap())
        .collect::<Vec<_>>();
    let mut pairs = 0;
    let mut contacts = 0;
    let noder = ChartNoder {
        frame: sources.frame,
        pieces: &sources.pieces,
        source: &sources,
    };
    let result = for_each_candidate_pair(
        &proxies,
        |index| u32::try_from(index).unwrap(),
        |left, right| {
            pairs += 1;
            exact_piece_contacts(
                &sources.pieces[left],
                &sources.pieces[right],
                &mut work,
                |point, _, _, _| {
                    assert!(matches!(point, ContactPoint::Endpoint(_)));
                    contacts += 1;
                    Ok(())
                },
            )
            .unwrap();
            noder
                .refine_piece_pair(
                    [left, right],
                    None,
                    &mut cuts,
                    &mut nodes,
                    &mut compare_cuts,
                    &mut compare_keys,
                    &mut budget,
                    &mut work,
                )
                .unwrap();
            ControlFlow::<()>::Continue(())
        },
    )
    .unwrap();
    assert_eq!(result, ControlFlow::Continue(()));
    assert!(pairs > 0);
    assert!(contacts > 0);
    assert_eq!(
        comparisons, 0,
        "all grid contact keys were seeded before pair refinement"
    );
    assert_eq!(budget.used(), 0);
    eprintln!("grid pairs={pairs} contacts={contacts} constructed_key_comparisons={comparisons}");
    let mut whole_budget = ExpansionBudget::new("contact_test", "exact chart");
    let chart = sources.node(&mut whole_budget).expect("whole grid nodes");
    assert_eq!(chart.nodes.len(), 20);
    assert_eq!(chart.atoms.len(), 31);
    assert_eq!(
        chart
            .atoms
            .iter()
            .map(|atom| atom.owners.len())
            .sum::<usize>(),
        48
    );
    assert_eq!(whole_budget.used(), 0);
}

#[test]
fn prescribed_partition_requires_no_new_interior_clock() {
    use crate::geometry::Point;
    let meridian = line(&[(36., 68.), (36., 72.)]);
    for (parts, admissible) in [
        // Four-tail chord ending at the fixed pin, with a genuine unlisted
        // crossing, an unlisted endpoint touch, or its backed clearance.
        (
            vec![meridian.clone(), line(&[(1., 70.), (90., 75.)])],
            false,
        ),
        (
            vec![meridian.clone(), line(&[(0., 70.), (90., 75.)])],
            false,
        ),
        (
            vec![meridian, line(&[(0., 70.), (9., 71.), (90., 75.)])],
            true,
        ),
        // Already prescribed endpoint contacts/bundles are reviewed later;
        // an overlap with an interior cut must be declined here.
        (
            vec![line(&[(0., 0.), (1., 1.)]), line(&[(1., 1.), (2., 0.)])],
            true,
        ),
        (
            vec![line(&[(0., 0.), (1., 1.)]), line(&[(1., 1.), (0., 0.)])],
            true,
        ),
        (
            vec![line(&[(0., 0.), (2., 0.)]), line(&[(1., 0.), (3., 0.)])],
            false,
        ),
        // A seam cut already present in the prescribed pieces is not a new
        // interior clock, including when a point occupies its opposite alias.
        (
            vec![
                line(&[(170., 0.), (-170., 2.)]),
                Shape::Point(Point::new_raw_xy(-180., 1.)),
            ],
            true,
        ),
        // Only the opposite seam spelling locates the extra cut. Check both
        // piece/piece refinement and the independent source-point path.
        (
            vec![
                line(&[(180., 0.), (180., 3.)]),
                line(&[(-180., 2.), (-179., 2.)]),
            ],
            false,
        ),
        (
            vec![
                line(&[(180., 0.), (180., 3.)]),
                Shape::Point(Point::new_raw_xy(-180., 2.)),
            ],
            false,
        ),
    ] {
        let sources = inventory(degrees(), &parts);
        let noder = ChartNoder {
            frame: sources.frame,
            pieces: &sources.pieces,
            source: &sources,
        };
        let actual = noder.node_prescribed_partitions(&mut Unmetered).unwrap();
        assert_eq!(actual.is_some(), admissible, "{parts:?}");
        if let Some(actual) = actual {
            let full = sources
                .node(&mut ExpansionBudget::new("contact_test", "exact chart"))
                .unwrap();
            assert_eq!(actual.source_edge_ports, full.source_edge_ports);
            assert_eq!(actual.source_point_ports, full.source_point_ports);
            assert_eq!(actual.ports.len(), full.ports.len());
            for (p, q) in actual.ports.iter().zip(full.ports.iter()) {
                assert_eq!((p.id, p.node), (q.id, q.node));
                assert!(p.point.same_position(&q.point).unwrap());
            }
            assert_eq!(actual.nodes.len(), full.nodes.len());
            for (a, b) in actual.nodes.iter().zip(full.nodes.iter()) {
                assert_eq!(a.id, b.id);
                assert_eq!(actual.ports_at(a.id), full.ports_at(b.id));
                assert!(compare_quotient_keys(&a.key, &b.key).unwrap().is_eq());
            }
            let owners = |chart: &super::super::NodedExactChart| {
                chart
                    .atoms
                    .iter()
                    .flat_map(|atom| {
                        atom.owners.iter().map(move |owner| {
                            (
                                atom.ports,
                                owner.source_edge,
                                owner.reversed,
                                owner.lift,
                                owner.source_range.clone(),
                            )
                        })
                    })
                    .collect::<Vec<_>>()
            };
            assert_eq!(owners(&actual), owners(&full));
        }
    }
}

#[test]
fn prescribed_partition_admits_capacity_and_exact_clock_copies() {
    use super::super::ChartPieceId;
    use crate::geometry::topology::grid_recovery::GridWork;

    let sources = inventory(degrees(), &[line(&[(2., 0.), (0., 0.)])]);
    let small = ExactRational::one()
        .try_quotient_with_work(&ExactRational::from_f64(3.), &mut Unmetered)
        .unwrap();
    let wide = ExactRational::one()
        .try_add_with_work(&ExactRational::from_f64(f64::from_bits(1)), &mut Unmetered)
        .unwrap()
        .try_product_with_work(&small, &mut Unmetered)
        .unwrap();
    // Identical reversed geometry; only the directed interior clock varies.
    let split = |clock: &ExactRational| {
        let [base] = sources.pieces.as_slice() else {
            panic!("one canonical source piece")
        };
        let mut pair = [base.clone(), base.clone()];
        let site = ExactChartPoint::from_rationals(ExactRational::one(), ExactRational::zero());
        pair[0].end = site.clone();
        pair[1].start = site;
        pair[1].id = ChartPieceId(1);
        pair[0].source_range.end = clock.clone();
        pair[1].source_range.start = clock.clone();
        pair
    };
    let small_pieces = split(&small);
    let wide_pieces = split(&wide);
    assert!(wide_pieces[0].source_range.heap_bytes() > small_pieces[0].source_range.heap_bytes());
    let run = |pieces: &[_], work: &mut GridWork| {
        ChartNoder {
            frame: sources.frame,
            pieces,
            source: &sources,
        }
        .node_prescribed_partitions(work)
    };
    let limited = |err: &crate::error::Error| {
        matches!(
            err.kind(),
            ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        )
    };
    let mut before_proxy = GridWork::new("strict proxy reservation", 5);
    assert!(limited(&run(&wide_pieces, &mut before_proxy).unwrap_err()));
    assert_eq!(
        before_proxy.spent(),
        0,
        "reserve all three two-piece columns before any visit"
    );
    let mut before_occurrence = GridWork::new("known piece reservation", 1);
    assert!(limited(
        &ChartNoder {
            frame: sources.frame,
            pieces: &wide_pieces,
            source: &sources
        }
        .known_pieces_with_work(&mut before_occurrence)
        .unwrap_err()
    ));
    assert_eq!(before_occurrence.spent(), 0);
    let mut small_work = GridWork::new("known clock", 100_000);
    assert!(run(&small_pieces, &mut small_work).unwrap().is_some());
    let mut wide_work = GridWork::new("known clock", 100_000);
    let known = run(&wide_pieces, &mut wide_work)
        .unwrap()
        .expect("no unscheduled split");
    assert!(
        wide_work.spent() > small_work.spent(),
        "larger exact clock storage costs actual work"
    );
    assert!(limited(
        &run(
            &wide_pieces,
            &mut GridWork::new("known clock", small_work.spent())
        )
        .unwrap_err()
    ));
    assert!(limited(
        &run(
            &wide_pieces,
            &mut GridWork::new("known clock", wide_work.spent().checked_sub(1).unwrap())
        )
        .unwrap_err()
    ));
    // No new interior cut does not mean zero generated nodes: the staged
    // station is not an original endpoint and still consumes one record.
    let noder = ChartNoder {
        frame: sources.frame,
        pieces: &wide_pieces,
        source: &sources,
    };
    let mut budget = ExpansionBudget::new("contact_test", "exact chart");
    budget.add(GENERATED_ITEM_LIMIT - 1).unwrap();
    let full = noder.node_with_work(&mut budget, &mut Unmetered).unwrap();
    assert_eq!(budget.used(), GENERATED_ITEM_LIMIT);
    let error = noder
        .node_with_work(&mut budget, &mut Unmetered)
        .unwrap_err();
    assert!(matches!(
        error.kind(),
        ErrorKind::Geometry(GeometryErrorKind::GeneratedOutputTooLarge {
            operation: "contact_test",
            ..
        })
    ));
    let owns = |start: &ExactRational, end: &ExactRational| {
        full.atoms
            .iter()
            .flat_map(|atom| atom.owners.iter())
            .any(|owner| {
                owner.source_range.start.try_cmp(start).unwrap().is_eq()
                    && owner.source_range.end.try_cmp(end).unwrap().is_eq()
            })
    };
    assert!(owns(&ExactRational::zero(), &wide));
    assert!(owns(&wide, &ExactRational::one()));
    assert_eq!(known.atoms.len(), 2);
    assert_eq!(known.atoms.len(), full.atoms.len());
    for (a, b) in known.atoms.iter().zip(full.atoms.iter()) {
        let ([x], [y]) = (a.owners.as_ref(), b.owners.as_ref()) else {
            panic!("two singly owned staged intervals")
        };
        assert_eq!(
            (a.ports, x.reversed, x.lift, x.source_edge),
            (b.ports, y.reversed, y.lift, y.source_edge)
        );
        assert!(
            x.source_range
                .start
                .try_cmp(&y.source_range.start)
                .unwrap()
                .is_eq()
        );
        assert!(
            x.source_range
                .end
                .try_cmp(&y.source_range.end)
                .unwrap()
                .is_eq()
        );
    }
}

#[test]
fn full_noding_preserves_source_clocks_across_distinct_interior_cuts() {
    use crate::geometry::Point;
    // The reversed carrier receives two constructed intersections and one
    // isolated original point. The intervening owner clocks are not dyadic.
    let sources = inventory(degrees(), &[
        line(&[(6., 0.), (0., 0.)]),
        line(&[(2., -1.), (2., 1.)]),
        line(&[(4., -1.), (4., 1.)]),
        Shape::Point(Point::new_raw_xy(3., 0.)),
        line(&[(8., 1.), (9., 1.)]),
    ]);
    let chart = sources
        .node(&mut ExpansionBudget::new("contact_test", "exact chart"))
        .unwrap();
    let clock = |x| {
        ExactRational::from_f64(6. - x)
            .try_quotient(&ExactRational::from_f64(6.))
            .unwrap()
    };
    let mut intervals = Vec::new();
    for atom in &chart.atoms {
        for owner in &atom.owners {
            if owner.source_edge.0 == 0 {
                assert!(owner.reversed);
                let [left, right] = atom.ports.map(|id| chart.port(id).point.x.round().unwrap());
                assert!(
                    owner
                        .source_range
                        .start
                        .try_cmp(&clock(right))
                        .unwrap()
                        .is_eq()
                );
                assert!(
                    owner
                        .source_range
                        .end
                        .try_cmp(&clock(left))
                        .unwrap()
                        .is_eq()
                );
                intervals.push((left, right));
            }
        }
    }
    intervals.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
    assert_eq!(intervals, [(0., 2.), (2., 3.), (3., 4.), (4., 6.)]);
    let [root] = chart.source_point_ports.as_ref() else {
        panic!("one original point")
    };
    assert_eq!(chart.port(*root).point.x.round().unwrap(), 3.);
    assert_eq!(chart.atoms.len(), 9);
}
