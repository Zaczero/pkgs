//! Coverage of spherical grid routes, original visits, and field publication.

use super::super::spherical_overlay;
use super::*;
use crate::geometry::XY;

/// Find the one exact proper crossing in the already indexed input words.
fn strict_crossing(original: &OriginalEvents, work: &mut impl Work) -> Result<Option<u32>> {
    let mut crossing = None;
    for (id, event) in original.events().iter().enumerate() {
        work.charge_into_error(1)?;
        if event.origins().iter().any(|origin| {
            matches!(origin, EventOrigin::Crossing {
                sources: [0, 1] | [1, 0]
            })
        }) && crossing.replace(id as u32).is_some()
        {
            return Ok(None);
        }
    }
    Ok(crossing)
}

#[test]
fn absent_turn_source_does_not_take_a_neighboring_link() {
    let links = [1, 1, 3].map(|source| RoutedLink {
        source,
        points: [Point::new_raw_xy(0., 0.), Point::new_raw_xy(0., 1.)],
        stations: [None, None],
        parameters: [ExactRational::zero(), ExactRational::one()],
    });
    let mut work = GridWork::new("turn source lookup", 100);
    let lookup = |source, work: &mut GridWork| {
        first_source_link(&links, source, work)
            .unwrap()
            .map(|(index, link)| (index, link.source))
    };
    assert_eq!(lookup(1, &mut work), Some((0, 1)));
    assert_eq!(lookup(2, &mut work), None);
    assert_eq!(lookup(4, &mut work), None);
}

#[test]
fn forced_meridian_subdivision_keeps_directed_original_clocks() {
    let frame = GeographicFrame::crs84();
    let domain = crate::geometry::TopologyDomain::Spherical(frame);
    let [left, right] = [
        "LINESTRING(0.15 -6,0.15 0,0.15 6)",
        "LINESTRING(0.4 6,0.4 -6)",
    ]
    .map(|wkt| crate::io::parse_wkt(wkt).unwrap());
    let catalog =
        SourceCatalog::collect(domain, [&left, &right].into_iter(), CoordinateAxes::XY).unwrap();
    let grid = Lattice::new((1., 1.), (0., 0.)).unwrap();
    let mut work = GridWork::new("forced meridian source brackets", 1_000_000);
    let original = OriginalEvents::build_with_work(&catalog, &mut work).unwrap();
    let carriers = catalog
        .edges()
        .map(|edge| Carrier::in_frame(frame, edge, &mut work).unwrap().unwrap())
        .collect::<Vec<_>>();
    let links = catalog
        .edges()
        .zip(&carriers)
        .enumerate()
        .map(|(source, (edge, carrier))| {
            let [a, b] = original.words()[source].ends();
            (
                RoutedLink {
                    source,
                    points: edge.map(|p| grid.snap(p, &mut work).unwrap()),
                    stations: [a, b].map(|id| Some(SourceStation::Event(id))),
                    parameters: [ExactRational::zero(), ExactRational::one()],
                },
                carrier,
            )
        })
        .collect();
    let actual =
        subdivide_shared_axis(SharedAxis::Meridian(0.), &original, &grid, links, &mut work)
            .unwrap()
            .unwrap();
    let reverse = actual
        .iter()
        .filter(|link| link.source == 2)
        .collect::<Vec<_>>();
    assert_eq!(reverse.len(), 2);
    assert_eq!(reverse[0].points.map(|p| p.y), [6., 0.]);
    assert_eq!(reverse[1].points.map(|p| p.y), [0., -6.]);
    assert_eq!(reverse[0].parameters[1], reverse[1].parameters[0]);
    assert!(
        reverse[0].parameters[1]
            .try_cmp_with_work(&ExactRational::from_f64(0.49), &mut work)
            .unwrap()
            .is_gt()
    );
    assert!(
        reverse[0].parameters[1]
            .try_cmp_with_work(&ExactRational::from_f64(0.51), &mut work)
            .unwrap()
            .is_lt()
    );
}

#[test]
fn nested_meridian_overlap_retains_both_outer_source_tails() {
    let frame = GeographicFrame::crs84();
    let domain = crate::geometry::TopologyDomain::Spherical(frame);
    let outer = crate::io::parse_wkt("LINESTRING(0 20.25,0 0)").unwrap();
    let inner = crate::io::parse_wkt("LINESTRING(0.25 7,0.25 3)").unwrap();
    let sources =
        SourceCatalog::collect(domain, [&outer, &inner].into_iter(), CoordinateAxes::XY).unwrap();
    let grid = Lattice::new((1., 1.), (0., 0.)).unwrap();
    let mut work = GridWork::new("nested meridian source brackets", 1_000_000);
    let original = OriginalEvents::build_with_work(&sources, &mut work).unwrap();
    let carriers = sources
        .edges()
        .map(|edge| Carrier::in_frame(frame, edge, &mut work).unwrap().unwrap())
        .collect::<Vec<_>>();
    let links = sources
        .edges()
        .zip(&carriers)
        .enumerate()
        .map(|(source, (edge, carrier))| {
            (
                RoutedLink {
                    source,
                    points: edge.map(|p| grid.snap(p, &mut work).unwrap()),
                    stations: original.words()[source]
                        .ends()
                        .map(|id| Some(SourceStation::Event(id))),
                    parameters: [ExactRational::zero(), ExactRational::one()],
                },
                carrier,
            )
        })
        .collect();
    let children =
        subdivide_shared_axis(SharedAxis::Meridian(0.), &original, &grid, links, &mut work)
            .unwrap()
            .unwrap();
    assert_eq!(children.len(), 4);
    assert_eq!(
        children
            .iter()
            .map(|link| (link.source, link.points.map(|p| p.y)))
            .collect::<Vec<_>>(),
        [(0, [20., 7.]), (0, [7., 3.]), (0, [3., 0.]), (1, [7., 3.])]
    );
    assert_eq!(children[0].parameters[1], children[1].parameters[0]);
    assert_eq!(children[1].parameters[1], children[2].parameters[0]);
    assert!(
        children[1].parameters[0]
            .try_cmp_with_work(&children[1].parameters[1], &mut work)
            .unwrap()
            .is_lt()
    );
    assert!(children[3].parameters[0].is_zero() && children[3].parameters[1].is_one());
}

#[test]
fn exact_choice_positions_reuse_recreated_rays_without_merging_repeated_visits() {
    let frame = GeographicFrame::crs84();
    let here = |x, y| Point::new_raw_xy(x, y);
    let mut work = GridWork::new("repeated exact source positions", 5_000_000);
    let grid = Lattice::in_frame(frame, (100., 1.), (0., 0.125)).unwrap();
    let carrier = Carrier::for_line(frame, [here(-65., 0.4), here(65., 0.4)], &mut work)
        .unwrap()
        .unwrap();
    let site = here(0., 0.125);
    let query = [VisitLimit::Probe(0.), VisitLimit::Probe(1.)];
    let domain = carrier
        .exact_components(&grid, site, query, false, &mut work)
        .unwrap()
        .unwrap();
    assert_eq!(domain.len(), 2);
    assert!(domain[0].fraction < 0.5 && 0.5 < domain[1].fraction);
    assert!(
        carrier
            .wall_to_wall(&domain[0], &domain[1], &mut work)
            .unwrap()
            .is_lt()
    );
    let mut positions = ChoicePositions::default();
    let a = positions
        .intern(
            0,
            site,
            &SourceStation::Wall(domain[0].clone()),
            &carrier,
            &mut work,
        )
        .unwrap();
    let b = positions
        .intern(
            0,
            site,
            &SourceStation::Wall(domain[1].clone()),
            &carrier,
            &mut work,
        )
        .unwrap();
    assert_ne!(a, b);
    drop(domain);
    let recreated = carrier
        .exact_components(
            &grid,
            site,
            [VisitLimit::Probe(0.), VisitLimit::Probe(1.)],
            false,
            &mut work,
        )
        .unwrap()
        .unwrap();
    for (station, id) in recreated.into_iter().zip([a, b]) {
        assert_eq!(
            positions
                .intern(0, site, &SourceStation::Wall(station), &carrier, &mut work)
                .unwrap(),
            id
        );
    }
    let exact_mid = carrier.exact_probe(0.5, 0.5, &mut work).unwrap();
    let rational = positions
        .intern(0, site, &SourceStation::Probe(0.5), &carrier, &mut work)
        .unwrap();
    assert_eq!(
        positions
            .intern(
                0,
                site,
                &SourceStation::Wall(exact_mid),
                &carrier,
                &mut work
            )
            .unwrap(),
        rational
    );
}

#[test]
fn shared_split_budget_refusal_keeps_the_whole_directed_word() {
    let [start, site, end] = [-2.0, 0.0, 2.0].map(|x| Point::new_raw_xy(x, 0.0));
    let word = || {
        [false, true]
            .into_iter()
            .enumerate()
            .map(|(source, reversed)| {
                let (points, ids) = if reversed {
                    ([end, start], [1, 0])
                } else {
                    ([start, end], [0, 1])
                };
                RoutedLink {
                    source,
                    points,
                    stations: ids.map(|id| Some(SourceStation::Event(id))),
                    parameters: [ExactRational::zero(), ExactRational::one()],
                }
            })
            .collect::<Vec<_>>()
    };
    let snapshot = |links: &[RoutedLink]| {
        links
            .iter()
            .map(|link| {
                let events = link.stations.each_ref().map(|event| {
                    let Some(SourceStation::Event(id)) = event else {
                        panic!("the planned word uses original events only");
                    };
                    *id
                });
                let clocks = link
                    .parameters
                    .each_ref()
                    .map(|value| value.round().unwrap().to_bits());
                (link.source, link.points, events, clocks)
            })
            .collect::<Vec<_>>()
    };
    let choice = |index| JointChoice {
        edit: JointEdit {
            index,
            site,
            clock: 0.5,
            station: SourceStation::Event(2),
        },
        source: index,
        position: 0,
    };
    let batch = JointBatch {
        first: choice(1),
        rest: vec![choice(0)],
    };
    let mut links = word();
    let original = snapshot(&links);
    let mut full = GridWork::new("shared link split", u64::MAX);
    let undo = batch.apply(&mut links, &mut full).unwrap();
    let split_cost = full.spent();
    assert_eq!(links.len(), 4);
    let edited = snapshot(&links);
    let mut restore = GridWork::new("shared link restore", u64::MAX);
    undo.restore(&mut links, &mut restore).unwrap();
    assert_eq!(snapshot(&links), original);

    let mut short = GridWork::new("shared link split", split_cost.strict_sub(1));
    assert!(batch.apply(&mut links, &mut short).is_err());
    assert_eq!(snapshot(&links), original);

    let undo = batch.apply(&mut links, &mut full).unwrap();
    let mut short = GridWork::new("shared link restore", restore.spent().strict_sub(1));
    assert!(undo.restore(&mut links, &mut short).is_err());
    assert_eq!(snapshot(&links), edited);
}

#[test]
fn exact_visit_rollback_changes_the_interval_available_to_the_later_bend() {
    let frame = GeographicFrame::crs84();
    let domain = crate::geometry::TopologyDomain::Spherical(frame);
    let source = crate::io::parse_wkt("LINESTRING M(-65 0.28 0,65 0.28 100)").unwrap();
    let mut work = GridWork::new("exact visit rollback", 5_000_000);
    let sources =
        SourceCatalog::collect(domain, [&source].into_iter(), CoordinateAxes::XYM).unwrap();
    let original = OriginalEvents::build_with_work(&sources, &mut work).unwrap();
    let edge = sources.edges().next().unwrap();
    let carrier = Carrier::for_line(frame, edge, &mut work).unwrap().unwrap();
    let grid = Lattice::in_frame(frame, (80., 1.), (0., 0.125)).unwrap();
    let point = Point::new_raw_xy;
    let gate = point(0., 0.125);
    let bend = point(0., 1.125);
    let [first, last] = original.words()[0].visits() else {
        panic!("original two-end word");
    };
    let mut links = vec![RoutedLink {
        source: 0,
        points: [
            grid.snap(edge[0], &mut work).unwrap(),
            grid.snap(edge[1], &mut work).unwrap(),
        ],
        stations: [
            Some(SourceStation::Event(*first)),
            Some(SourceStation::Event(*last)),
        ],
        parameters: [ExactRational::zero(), ExactRational::one()],
    }];
    let exact_domain = |literal, work: &mut GridWork| {
        carrier
            .exact_components(
                &grid,
                literal,
                [VisitLimit::Probe(0.), VisitLimit::Probe(1.)],
                false,
                work,
            )
            .unwrap()
            .unwrap()
    };
    let visits = exact_domain(gate, &mut work);
    let [early, late] = visits.as_slice() else {
        panic!("two gate components: {visits:?}");
    };
    let bends = exact_domain(bend, &mut work);
    let [between] = bends.as_slice() else {
        panic!("one central bend: {bends:?}");
    };
    assert!(early.fraction < between.fraction && between.fraction < late.fraction);
    let edit = |site, station: &ExactStation| JointEdit {
        index: 0,
        site,
        clock: station.fraction,
        station: SourceStation::Wall(station.clone()),
    };
    let undo = split_joint_link(&mut links, &edit(gate, early), &mut work).unwrap();
    let xy = links.iter().map(|link| link.points).collect::<Vec<_>>();
    let can_bend = |link: &RoutedLink, work: &mut GridWork| {
        let [Some(lo), Some(hi)] = &link.stations else {
            panic!("lost source interval");
        };
        exact_edit_is_inside([lo, hi], between, &original, &carrier, work).unwrap()
    };
    // The later obligation belongs to the first *drawn* link. The early
    // clock fails there even though this intermediate XY drawing is legal.
    assert!(!can_bend(&links[0], &mut work));
    undo.restore(&mut links, &mut work).unwrap();
    split_joint_link(&mut links, &edit(gate, late), &mut work).unwrap();
    assert_eq!(xy, links.iter().map(|link| link.points).collect::<Vec<_>>());
    assert!(can_bend(&links[0], &mut work));
    split_joint_link(&mut links, &edit(bend, between), &mut work).unwrap();
    assert!(matches!(
        review_link_branches(frame, std::slice::from_ref(&carrier), &links, &mut work).unwrap(),
        Participation::Accepted
    ));
    let events = OriginalEvents::build_routed(frame, links, &[], &mut work).unwrap();
    let drawing = events.routed_view().expect("routed drawing");
    assert!(matches!(
        joint_participation(
            drawing,
            &SiteOwners::new(),
            &[],
            &SharedSpans::new(),
            &mut work
        )
        .unwrap(),
        Participation::Accepted
    ));
    let [first, second, _] = drawing.links() else {
        panic!("expected three links after the two splits");
    };
    assert_eq!(
        first.parameters[1],
        ExactRational::from_f64(between.fraction)
    );
    assert_eq!(second.parameters[1], ExactRational::from_f64(late.fraction));
}

#[test]
fn shared_route_replay_preserves_all_directed_child_bounds_and_refuses_atomically() {
    let frame = GeographicFrame::crs84();
    let domain = crate::geometry::TopologyDomain::Spherical(frame);
    let shapes = [
        "LINESTRING(-75 0.42,75 0.42)",
        "LINESTRING(75 0.42,-75 0.42)",
        "LINESTRING(-75 -0.42,75 -0.42)",
    ]
    .map(|wkt| crate::io::parse_wkt(wkt).unwrap());
    let sources = SourceCatalog::collect(domain, shapes.iter(), CoordinateAxes::XY).unwrap();
    let mut work = GridWork::new("shared route replay", 1_000_000);
    let original = OriginalEvents::build_with_work(&sources, &mut work).unwrap();
    let atoms = SharedRouteAtoms::new(&original, &mut work).unwrap();
    let grid = Lattice::in_frame(frame, (1., 1.), (0., 0.)).unwrap();
    let mut carriers = Vec::new();
    let mut links = Vec::new();
    for (source, edge) in sources.edges().enumerate() {
        carriers.push(Carrier::for_line(frame, edge, &mut work).unwrap().unwrap());
        let ends = original.words()[source].ends();
        assert_eq!(original.words()[source].visits(), ends);
        links.push(RoutedLink {
            source,
            points: edge.map(|p| grid.snap(p, &mut work).unwrap()),
            stations: ends.map(|id| Some(SourceStation::Event(id))),
            parameters: [ExactRational::zero(), ExactRational::one()],
        });
    }
    let drawing = |links: &[RoutedLink]| {
        links
            .iter()
            .map(|l| (l.source, l.points, l.parameters.clone()))
            .collect::<Vec<_>>()
    };
    let direct = drawing(&links);
    assert_eq!(direct[0].1, direct[2].1);
    let propose = |links: &[RoutedLink], index, site, work: &mut GridWork| {
        let link: &RoutedLink = &links[index];
        let carrier = &carriers[link.source];
        let limits = link
            .stations
            .each_ref()
            .map(|s| s.as_ref().unwrap().limit(&original));
        let Visit::Exact(station) = carrier
            .exact_visit_between(&grid, site, limits, work)
            .unwrap()
        else {
            panic!("no source-backed split at {site:?}")
        };
        let edit = JointEdit {
            index,
            site,
            clock: station.fraction,
            station: SourceStation::Wall(station),
        };
        let mut companions = atoms
            .companions(&edit, links, &original, &carriers, work)
            .unwrap()
            .unwrap();
        assert_eq!(companions.len(), 1);
        let companion = companions.pop().unwrap();
        assert_eq!(links[companion.index].source, 1);
        let choice = |edit: JointEdit| {
            let source = links[edit.index].source;
            JointChoice {
                edit,
                source,
                position: 0,
            }
        };
        JointBatch {
            first: choice(companion),
            rest: vec![choice(edit)],
        }
    };
    let crest = propose(&links, 0, Point::new_raw_xy(0., 2.), &mut work);
    let undo_crest = crest.apply(&mut links, &mut work).unwrap();
    let with_crest = drawing(&links);
    let east = propose(&links, 1, Point::new_raw_xy(40., 1.), &mut work);
    assert_eq!(east.first.edit.index, 2);
    let fractions = [east.rest[0].edit.clock, east.first.edit.clock];
    assert!(fractions[0] > 0.5 && fractions[1] < 0.5);
    assert!((fractions.iter().sum::<f64>() - 1.).abs() < 1e-12);
    // Allow preparation of the first replacement, not the second.
    let mut first_only = GridWork::new("first shared replacement", 1_000);
    first_only
        .charge_product_into_error(east.rest.len() + 1, 1)
        .unwrap();
    first_only
        .charge_product_into_error(links.len() + 1 - east.first.edit.index, 1)
        .unwrap();
    split_replacements(
        &links[east.first.edit.index],
        &east.first.edit,
        &mut first_only,
    )
    .unwrap();
    let mut short = GridWork::new("refuse the whole shared edit", 1_000 - first_only.remaining);
    assert!(
        matches!(east.apply(&mut links, &mut short), Err(err) if matches!(err.kind(), ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })))
    );
    assert_eq!(drawing(&links), with_crest);
    let undo_east = east.apply(&mut links, &mut work).unwrap();
    let both = drawing(&links);
    assert_eq!(*both.last().unwrap(), direct[2]);
    undo_east.restore(&mut links, &mut work).unwrap();
    assert_eq!(drawing(&links), with_crest);
    undo_crest.restore(&mut links, &mut work).unwrap();
    assert_eq!(drawing(&links), direct);
    crest.apply(&mut links, &mut work).unwrap();
    east.apply(&mut links, &mut work).unwrap();
    assert_eq!(drawing(&links), both);
}

#[test]
fn ordered_components_route_the_knot_after_a_required_crest() {
    use super::super::grid_cells::VisitBoundary;
    use crate::geometry::TopologyDomain;
    let frame = GeographicFrame::crs84();
    let domain = TopologyDomain::Spherical(frame);
    let metric_model = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&metric_model, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let grid = Lattice::in_frame(frame, (100., 1.), (0., 0.125)).unwrap();
    let literal = Point::new_raw_xy(0., 0.125);
    let crest = Point::new_raw_xy(0., 1.125);
    let root = Shape::Point(crest);
    for (wkt, reverse) in [
        ("LINESTRING M(-65 0.4 0,65 0.4 100)", false),
        ("LINESTRING M(65 0.4 100,-65 0.4 0)", true),
    ] {
        let line = crate::io::parse_wkt(wkt).unwrap();
        let sources =
            SourceCatalog::collect(domain, [&line, &root].into_iter(), CoordinateAxes::XYM)
                .unwrap();
        let edge = sources.edges().next().unwrap();
        let mut work = GridWork::new("ordered crest visits", 1_000_000);
        let carrier = Carrier::in_frame(frame, edge, &mut work).unwrap().unwrap();
        super::super::grid_cells::assert_visit(
            &carrier.visit(&grid, crest, &mut work).unwrap(),
            &Visit::Witness(0.5),
        );
        let mut domain = carrier
            .visit_components(&grid, literal, [0., 1.], &mut work)
            .unwrap();
        let ComponentStep::Visit(first) = domain.next(&carrier, &grid, &mut work).unwrap() else {
            panic!("first component")
        };
        let ComponentStep::Visit(last) = domain.next(&carrier, &grid, &mut work).unwrap() else {
            panic!("second component")
        };
        assert!(first.witness < 0.5 && last.witness > 0.5);
        assert!(
            matches!(first.bounds[1], VisitBoundary::Bracket { .. })
                && matches!(last.bounds[0], VisitBoundary::Bracket { .. })
        );
        assert_eq!(
            domain.next(&carrier, &grid, &mut work).unwrap(),
            ComponentStep::Unresolved
        );
        let extent = edge_extent(frame, carrier.source_endpoints(), &mut work).unwrap();
        let ends = [
            grid.snap(edge[0], &mut work).unwrap(),
            grid.snap(edge[1], &mut work).unwrap(),
        ];
        let mut pending = RetryFrontier::new();
        // A required visit fixes the link being edited to the directed
        // second half. The cursor need not be told where either visit lies.
        pending
            .push(
                JointVisitCursor {
                    sites: [Some(literal), None, None, None].into_iter(),
                    active: None,
                    exact_pending: None,
                    exact_deferred: std::collections::VecDeque::new(),
                    clock: [0., 1.],
                    lazy: None,
                    seen: BTreeSet::new(),
                },
                &mut work,
            )
            .unwrap();
        let actual = pending
            .resolve(
                &mut work,
                |cursor, work| {
                    Ok(
                        match cursor.step(&grid, &carrier, [crest, ends[1]], None, None, work)? {
                            JointVisitStep::Proposal(site, visit) => {
                                CursorStep::Proposal((site, visit))
                            },
                            JointVisitStep::Yield => CursorStep::Yield,
                            JointVisitStep::Drain(IntervalDrain::NominationOnly) => {
                                CursorStep::Drained
                            },
                            JointVisitStep::Drain(_) => {
                                panic!("fast-only cursor cannot assert interval coverage")
                            },
                        },
                    )
                },
                |_| (),
                |((), (site, t)), _, work| {
                    let Visit::Witness(t) = t else {
                        return Ok(Review::Decline);
                    };
                    if t <= 0.5 {
                        return Ok(Review::Decline);
                    }
                    let Some(events) = bind_line_word(
                        frame,
                        ends,
                        &[(crest, 0.5), (site, t)],
                        &[],
                        Some(extent),
                        &[crest],
                        work,
                    )?
                    else {
                        return Ok(Review::Decline);
                    };
                    if direct_participation(&events, &SiteOwners::new(), &[vec![0]], work)? {
                        Ok(Review::Accept(events))
                    } else {
                        Ok(Review::Decline)
                    }
                },
            )
            .unwrap()
            .expect("the later original visit must carry the routed knot");
        let Reconstruction::Selected { shape, .. } = publish(
            sources,
            actual,
            CoordinateAxes::XYM,
            OverlayOp::Union,
            &context,
            &mut work,
            None,
            0,
        )
        .unwrap() else {
            panic!("expected native line selection")
        };
        assert!(shape.any_point(|point| {
            point.xy() == XY::new(0., 0.125)
                && point
                    .m()
                    .is_some_and(|m| if reverse { m < 50. } else { m > 50. })
        }));
    }
}

#[test]
fn routed_line_revisits_a_real_conflict_and_publishes_original_measure() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = crate::geometry::TopologyDomain::Spherical(frame);
    let line = crate::io::parse_wkt("LINESTRING M (-101 1.55 0, 68 -1.45 169)").unwrap();
    let poles = crate::io::parse_wkt("MULTIPOINT ((0 90), (45 0))").unwrap();
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let sources = || {
        SourceCatalog::collect(domain, [&line, &poles].into_iter(), CoordinateAxes::XYM).unwrap()
    };
    let mut small = GridWork::new("test route", 32);
    let result = select(
        sources(),
        (45.0, 1.0),
        (0.0, 0.0),
        CoordinateAxes::XYM,
        OverlayOp::Union,
        &context,
        &mut small,
    );
    assert!(matches!(
        result.unwrap_err().kind(),
        ErrorKind::Geometry(crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
    let mut funded = GridWork::new("test route", 1_000_000);
    let outcome = select(
        sources(),
        (45.0, 1.0),
        (0.0, 0.0),
        CoordinateAxes::XYM,
        OverlayOp::Union,
        &context,
        &mut funded,
    )
    .unwrap();
    let Reconstruction::Selected {
        shape: result,
        witness: Some(t),
        conflicts: 2,
    } = outcome
    else {
        panic!("expected the pole and introduced equatorial conflict, got {outcome:?}");
    };
    assert_eq!(t, 17.0 / 32.0);
    let Shape::GeometryCollection(parts) = result else {
        panic!("union should retain a measured line and separate points: {result:?}")
    };
    let mut line_count = 0;
    let mut point_count = 0;
    for part in &parts {
        if let Shape::LineString(_) = part {
            line_count += 1;
            // M is proportional to physical WGS84 distance along the
            // original spherical arc, not its angular parameter. Independent
            // quadrature of the ellipsoid speed gives this value.
            assert!(
                part.any_point(|point| {
                    point.x == 0.0
                        && point.y == 0.0
                        && point
                            .m()
                            .is_some_and(|m| (m - 117.494_429_729_261_28).abs() < 1e-7)
                }),
                "routed field absent or wrong in {part:?}"
            );
            assert!(!part.any_point(|point| point.xy() == XY::new(0.0, 1.0)));
            assert!(
                !super::super::spherical_relate(part, &poles, frame)
                    .unwrap()
                    .is_intersects()
            );
        } else {
            assert!(matches!(part, Shape::Point(_) | Shape::MultiPoint(_)));
            for (x, y) in [(0.0, 90.0), (45.0, 0.0)] {
                point_count += usize::from(part.any_point(|point| point.xy() == XY::new(x, y)));
            }
        }
    }
    assert_eq!((line_count, point_count), (1, 2));
    let selected = select(
        sources(),
        (45., 1.),
        (0., 0.),
        CoordinateAxes::XYM,
        OverlayOp::Intersection,
        &context,
        &mut funded,
    )
    .unwrap();
    assert!(
        matches!(selected, Reconstruction::Selected { shape, conflicts: 2, .. } if shape.is_empty())
    );
}

#[test]
fn fine_grid_line_uses_only_its_marked_equatorial_station() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = crate::geometry::TopologyDomain::Spherical(frame);
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(domain, None);
    let line = crate::io::parse_wkt("LINESTRING(0 0, 1 0)").unwrap();
    let site = Point::new_raw_xy(0.5, 0.0);
    let point = Shape::Point(site);
    let sources =
        SourceCatalog::collect(domain, [&line, &point].into_iter(), CoordinateAxes::XY).unwrap();
    let mut work = GridWork::new("test fine route", 15000);
    let outcome = select(
        sources,
        (2.0_f64.powi(-40), 2.0_f64.powi(-40)),
        (0.0, 0.0),
        CoordinateAxes::XY,
        OverlayOp::Intersection,
        &context,
        &mut work,
    )
    .unwrap();
    let Reconstruction::Selected {
        shape,
        witness: Some(0.5),
        conflicts: 0,
    } = outcome
    else {
        panic!("expected sparse marked route, got {outcome:?}");
    };
    assert_eq!(shape, point);
}

#[test]
fn original_t_join_splits_only_the_interior_occurrence() {
    let domain = crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let [a, b, ar, br] = [
        "LINESTRING Z(-45 -30 -10,45 30 10)",
        "LINESTRING Z(0 0 30,0 15 999)",
        "LINESTRING Z(45 30 10,-45 -30 -10)",
        "LINESTRING Z(0 15 999,0 0 30)",
    ]
    .map(parse);
    for rows in [[&a, &b], [&br, &ar]] {
        let sources =
            SourceCatalog::collect(domain, rows.into_iter(), CoordinateAxes::XYZ).unwrap();
        let mut work = GridWork::new("original T join", 100_000);
        let Reconstruction::Selected {
            shape: Shape::Point(point),
            ..
        } = select(
            sources,
            (1.0, 1.0),
            (0.25, 0.0),
            CoordinateAxes::XYZ,
            OverlayOp::Intersection,
            &context,
            &mut work,
        )
        .unwrap()
        else {
            panic!("expected the authored T join at its snapped pin");
        };
        assert_eq!([point.x, point.y, point.z().unwrap()], [0.25, 0.0, 15.0]);
    }
}

#[test]
fn off_axis_source_overlap_selects_the_shared_run_after_snapping() {
    let domain = crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let [a, b, ar, br, expected] = [
        "LINESTRING Z(-45 -30 -10,45 30 10)",
        "LINESTRING Z(0 0 30,45 30 30)",
        "LINESTRING Z(45 30 10,-45 -30 -10)",
        "LINESTRING Z(45 30 30,0 0 30)",
        "LINESTRING Z(0 0 15,46 30 20)",
    ]
    .map(parse);
    // The two original endpoints of A have the same x direction component
    // and opposite y/z components. Their halfway ray is exactly (0°, 0°).
    // B is its actual tail, not a chord drawn coincidentally after rounding.
    for rows in [[&a, &b], [&br, &ar]] {
        let sources =
            SourceCatalog::collect(domain, rows.into_iter(), CoordinateAxes::XYZ).unwrap();
        let mut work = GridWork::new("off axis shared run", 1_000_000);
        let Reconstruction::Selected { shape, .. } = select(
            sources,
            (2.0, 2.0),
            (0.0, 0.0),
            CoordinateAxes::XYZ,
            OverlayOp::Intersection,
            &context,
            &mut work,
        )
        .unwrap() else {
            panic!("expected the original shared tail");
        };
        assert_eq!(shape.normalize().unwrap(), expected.normalize().unwrap());
    }
}

#[test]
fn axial_shared_run_marks_keep_authored_and_forward_witness_clocks_distinct() {
    let domain = crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let [a, b, ar, br] = [
        "LINESTRING Z(-3 0 -30,1 0 10)",
        "LINESTRING Z(3 0 30,-1 0 30)",
        "LINESTRING Z(1 0 10,-3 0 -30)",
        "LINESTRING Z(-1 0 30,3 0 30)",
    ]
    .map(parse);
    for point in ["POINT Z(0.125 0 88.75)", "POINT Z(0.125 0.125 90)"] {
        let point = parse(point);
        // Both marks publish at zero. The first is incident at native 0.125
        // (original line Z = 1.25); the second has the checked witness at 0.
        for rows in [[&a, &b, &point], [&point, &br, &ar]] {
            let sources =
                SourceCatalog::collect(domain, rows.into_iter(), CoordinateAxes::XYZ).unwrap();
            let mut work = GridWork::new("marked shared run", 100_000);
            let Reconstruction::Selected {
                shape: Shape::Point(result),
                ..
            } = select(
                sources,
                (1.0, 1.0),
                (0.0, 0.0),
                CoordinateAxes::XYZ,
                OverlayOp::Intersection,
                &context,
                &mut work,
            )
            .unwrap()
            else {
                panic!("expected marked shared run");
            };
            assert_eq!([result.x, result.y], [0.0; 2]);
            assert!((result.z().unwrap() - 40.0).abs() < 1e-11);
        }
    }
}

#[test]
fn partial_axis_shared_run_keeps_both_directed_original_fields() {
    let domain = crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    for case in [
        (
            "LINESTRING Z(-3.125 0 10,1.125 0 10)",
            "LINESTRING Z(3.125 0 30,-1.125 0 30)",
            "LINESTRING Z(1.125 0 10,-3.125 0 10)",
            "LINESTRING Z(-1.125 0 30,3.125 0 30)",
            "LINESTRING Z(-1 0 20,1 0 20)",
        ),
        (
            "LINESTRING Z(0.125 -3.125 10,0.125 1.125 10)",
            "LINESTRING Z(0.125 3.125 30,0.125 -1.125 30)",
            "LINESTRING Z(0.125 1.125 10,0.125 -3.125 10)",
            "LINESTRING Z(0.125 -1.125 30,0.125 3.125 30)",
            "LINESTRING Z(0 -1 20,0 1 20)",
        ),
    ] {
        let [a, b, ar, br, expected] = <[&str; 5]>::from(case).map(parse);
        for rows in [[&a, &b], [&br, &ar]] {
            let run = |work: &mut GridWork| {
                select(
                    SourceCatalog::collect(domain, rows.into_iter(), CoordinateAxes::XYZ).unwrap(),
                    (1.0, 1.0),
                    (0.0, 0.0),
                    CoordinateAxes::XYZ,
                    OverlayOp::Intersection,
                    &context,
                    work,
                )
            };
            let mut low = GridWork::new("axis shared run", 40);
            assert!(matches!(
                run(&mut low).unwrap_err().kind(),
                ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
            ));
            let mut funded = GridWork::new("axis shared run", 100_000);
            let Reconstruction::Selected { shape, .. } = run(&mut funded).unwrap() else {
                panic!("expected partial shared run");
            };
            assert_eq!(shape.normalize().unwrap(), expected.normalize().unwrap());
        }
    }
}

#[test]
fn shared_original_endpoint_selects_both_original_fields() {
    let domain = crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84());
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(domain, None);
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let [a, b, ar, br, mark] = [
        "LINESTRING Z(-2.125 0.125 999,0.125 0.125 0)",
        "LINESTRING Z(0.125 0.125 30,0.125 2.125 999)",
        "LINESTRING Z(0.125 0.125 0,-2.125 0.125 999)",
        "LINESTRING Z(0.125 2.125 999,0.125 0.125 30)",
        "POINT Z(0.25 0.25 90)",
    ]
    .map(parse);
    for rows in [[&a, &b, &mark], [&mark, &br, &ar]] {
        let sources =
            SourceCatalog::collect(domain, rows.into_iter(), CoordinateAxes::XYZ).unwrap();
        let mut work = GridWork::new("shared original endpoint", 100_000);
        let Reconstruction::Selected {
            shape: Shape::Point(point),
            ..
        } = select(
            sources,
            (1.0, 1.0),
            (0.0, 0.0),
            CoordinateAxes::XYZ,
            OverlayOp::Intersection,
            &context,
            &mut work,
        )
        .unwrap()
        else {
            panic!("expected one authored endpoint join");
        };
        assert_eq!([point.x, point.y, point.z().unwrap()], [0.0, 0.0, 40.0]);
    }
}

#[test]
fn disjoint_pair_preserves_two_original_lines_and_withholds_invented_sharing() {
    let domain = crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84());
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(domain, None);
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let [a, b, unrelated, near, expected] = [
        "LINESTRING Z(-4.125 0.125 7,-2.125 0.125 7)",
        "LINESTRING Z(2.125 0.125 13,4.125 0.125 13)",
        "POINT Z(0 3 999)",
        "LINESTRING Z(-4.125 -0.125 13,-2.125 -0.125 13)",
        "GEOMETRYCOLLECTION(POINT Z(0 3 999),LINESTRING Z(-4 0 7,-2 0 7),LINESTRING Z(2 0 13,4 0 13))",
    ]
    .map(parse);
    let run = |rows: [&Shape; 3], op, work: &mut GridWork| {
        select(
            SourceCatalog::collect(domain, rows.into_iter(), CoordinateAxes::XYZ).unwrap(),
            (1.0, 1.0),
            (0.0, 0.0),
            CoordinateAxes::XYZ,
            op,
            &context,
            work,
        )
    };
    for rows in [[&a, &b, &unrelated], [&unrelated, &b, &a]] {
        let mut work = GridWork::new("disjoint pair", 100_000);
        let Reconstruction::Selected { shape, .. } =
            run(rows, OverlayOp::Union, &mut work).unwrap()
        else {
            panic!("expected joint disjoint support");
        };
        assert_eq!(shape.normalize().unwrap(), expected.normalize().unwrap());
        assert!(
            matches!(run(rows, OverlayOp::Intersection, &mut work).unwrap(), Reconstruction::Selected { shape, .. } if shape.is_empty())
        );
    }
    let mut work = GridWork::new("disjoint pair with coalesced pins", 100_000);
    assert!(matches!(
        run([&a, &near, &unrelated], OverlayOp::Union, &mut work).unwrap(),
        Reconstruction::Unresolved
    ));
}

#[test]
fn crossing_mark_selects_the_point_root_without_donating_from_an_excluded_point() {
    let domain = crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let [a, b, ar, br, marks] = [
        "LINESTRING Z(-60 0.4 0,60 0.4 0)",
        "LINESTRING Z(-0.6 -5 30,0.6 5 30)",
        "LINESTRING Z(60 0.4 0,-60 0.4 0)",
        "LINESTRING Z(0.6 5 30,-0.6 -5 30)",
        "MULTIPOINT Z((0.125 1.125 90),(25 10 999))",
    ]
    .map(parse);
    for rows in [[&a, &b, &marks], [&marks, &br, &ar]] {
        let run = |work: &mut GridWork| {
            select(
                SourceCatalog::collect(domain, rows.into_iter(), CoordinateAxes::XYZ).unwrap(),
                (1.0, 1.0),
                (0.0, 0.0),
                CoordinateAxes::XYZ,
                OverlayOp::Intersection,
                &context,
                work,
            )
        };
        let mut low = GridWork::new("crossing with marks", 40);
        assert!(matches!(
            run(&mut low).unwrap_err().kind(),
            ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
        let mut enough = GridWork::new("crossing with marks", 1_000_000);
        let Reconstruction::Selected {
            shape: Shape::Point(point),
            ..
        } = run(&mut enough).unwrap()
        else {
            panic!("expected one marked crossing");
        };
        assert_eq!([point.x, point.y, point.z().unwrap()], [0.0, 1.0, 40.0]);
    }
}

#[test]
fn puntal_seam_aliases_share_only_a_certified_literal() {
    let frame = GeographicFrame::crs84();
    let domain = crate::geometry::TopologyDomain::Spherical(frame);
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(domain, None);
    let a = crate::io::parse_wkt("POINT Z(180 10 10)").unwrap();
    let b = crate::io::parse_wkt("POINT Z(-180 10 30)").unwrap();
    for rows in [[&a, &b], [&b, &a]] {
        let run = |longitude_spacing, longitude_origin, work: &mut GridWork| {
            select(
                SourceCatalog::collect(domain, rows.into_iter(), CoordinateAxes::XYZ).unwrap(),
                (longitude_spacing, 1.0),
                (longitude_origin, 0.0),
                CoordinateAxes::XYZ,
                OverlayOp::Intersection,
                &context,
                work,
            )
        };
        let mut work = GridWork::new("puntal seam", 100_000);
        let Reconstruction::Selected {
            shape: Shape::Point(point),
            ..
        } = run(1.0, 0.0, &mut work).unwrap()
        else {
            panic!("both literal seam spellings should share a canonical grid site");
        };
        assert_eq!([point.x, point.y, point.z().unwrap()], [-180.0, 10.0, 20.0]);
        // Although 8 divides 360, half-away rounding takes the two authored
        // spellings to ±184. Their wrapped rays are not the same original node.
        assert!(matches!(
            run(8.0, 0.0, &mut work).unwrap(),
            Reconstruction::Unresolved
        ));
        // 5 + 25·7 = 180, but the canonical spelling -180 is off-grid.
        assert!(matches!(
            run(7.0, 5.0, &mut work).unwrap(),
            Reconstruction::Unresolved
        ));
    }
}

#[test]
fn exact_wrapped_retry_visits_each_signed_half_in_strict_original_bounds() {
    let frame = GeographicFrame::crs84();
    let grid = Lattice::new((5., 10.), (0., 0.)).unwrap();
    let point = Point::new_raw_xy;
    for ends in [[point(170., 20.), point(-170., 20.)], [
        point(-170., 20.),
        point(170., 20.),
    ]] {
        let mut work = GridWork::new("wrapped exact retry", 1_000_000);
        let carrier = Carrier::in_frame(frame, ends, &mut work).unwrap().unwrap();
        let p = Predicates::new().unwrap();
        let a = p.original_with_work(frame, ends[0], &mut work).unwrap();
        let b = p.original_with_work(frame, ends[1], &mut work).unwrap();
        let limits = [&a, &b].map(|r| VisitLimit::Direction(Direction::Original(r)));
        let focus = point(ends[0].x.signum() * 175., 20.);
        let proposals =
            |bounds: [VisitLimit<'_>; 2], work: &mut GridWork| -> Result<BTreeSet<i32>> {
                let mut cursor = JointVisitCursor {
                    sites: [None; 4].into_iter(),
                    active: None,
                    exact_pending: None,
                    exact_deferred: std::collections::VecDeque::new(),
                    clock: [0., 1.],
                    lazy: Some(LazySites::ExactSeed(focus)),
                    seen: BTreeSet::new(),
                };
                let mut certified = BTreeSet::new();
                let [VisitLimit::Direction(lo), VisitLimit::Direction(hi)] = bounds else {
                    unreachable!()
                };
                loop {
                    let (site, visit) =
                        match cursor.step(&grid, &carrier, ends, Some(bounds), None, work)? {
                            JointVisitStep::Proposal(site, visit) => (site, visit),
                            JointVisitStep::Yield => continue,
                            JointVisitStep::Drain(IntervalDrain::Complete) => break,
                            JointVisitStep::Drain(_) => {
                                panic!("expected complete signed short-lift coverage")
                            },
                        };
                    {
                        let Visit::Exact(station) = visit else {
                            panic!("rounded witness escaped exact wrapped fallback");
                        };
                        assert!(carrier.wall_to_direction(&station, lo, work)?.is_gt());
                        assert!(carrier.wall_to_direction(&station, hi, work)?.is_lt());
                        assert_eq!(site.y, 20.);
                        assert!(certified.insert(if frame.is_literal_seam(site.x) {
                            180
                        } else {
                            site.x as i32
                        }));
                    }
                }
                Ok(certified)
            };
        // Longitude passes both signed 175° meridians and latitude lies
        // between 20° and atan(tan(20°)/cos(10°)) < 25°.
        assert_eq!(
            proposals(limits, &mut work).unwrap(),
            BTreeSet::from([-175, 175, 180])
        );
        let cut = VisitLimit::Direction(Direction::Half([&a, &b]));
        let first = (ends[0].x.signum() * 175.) as i32;
        assert_eq!(
            proposals([limits[0], cut], &mut work).unwrap(),
            BTreeSet::from([first, 180])
        );
        assert_eq!(
            proposals([cut, limits[1]], &mut work).unwrap(),
            BTreeSet::from([-first, 180])
        );
        let mut short = GridWork::new("wrapped exact retry", 1);
        assert!(
            matches!(proposals(limits,&mut short),Err(err) if matches!(err.kind(),ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit{..})))
        );
    }
}

#[test]
fn exact_seam_visit_reaches_the_joint_retry_cursor() {
    let frame = GeographicFrame::crs84();
    let grid = Lattice::new((10., 10.), (0., 0.)).unwrap();
    let point = Point::new_raw_xy;
    for ends in [[point(170., 20.), point(-170., 20.)], [
        point(-170., 20.),
        point(170., 20.),
    ]] {
        let mut work = GridWork::new("exact seam retry", 1_000_000);
        let carrier = Carrier::in_frame(frame, ends, &mut work).unwrap().unwrap();
        let p = Predicates::new().unwrap();
        let a = p.original_with_work(frame, ends[0], &mut work).unwrap();
        let b = p.original_with_work(frame, ends[1], &mut work).unwrap();
        let bounds = [&a, &b].map(|r| VisitLimit::Direction(Direction::Original(r)));
        let focus = point(-180., 20.);
        let mut cursor = JointVisitCursor {
            sites: [None; 4].into_iter(),
            active: None,
            exact_pending: None,
            exact_deferred: std::collections::VecDeque::new(),
            clock: [0., 1.],
            lazy: Some(LazySites::Seed(focus)),
            seen: BTreeSet::new(),
        };
        let mut found = 0;
        loop {
            let (site, visit) = match cursor
                .step(&grid, &carrier, ends, Some(bounds), None, &mut work)
                .unwrap()
            {
                JointVisitStep::Proposal(site, visit) => (site, visit),
                JointVisitStep::Yield => continue,
                JointVisitStep::Drain(IntervalDrain::NominationOnly) => break,
                JointVisitStep::Drain(_) => panic!("broad cursor cannot assert interval coverage"),
            };
            if frame.is_literal_seam(site.x) {
                let Visit::Exact(station) = visit else {
                    panic!("expected one exact seam occurrence");
                };
                assert_eq!(site.y, 20.);
                assert!(
                    carrier
                        .wall_to_direction(&station, Direction::Original(&a), &mut work)
                        .unwrap()
                        .is_gt()
                );
                assert!(
                    carrier
                        .wall_to_direction(&station, Direction::Original(&b), &mut work)
                        .unwrap()
                        .is_lt()
                );
                assert!(carrier.admits_link([ends[0], site], &mut work).unwrap());
                assert!(carrier.admits_link([site, ends[1]], &mut work).unwrap());
                found += 1;
            }
        }
        assert_eq!(found, 1);
    }
}

#[test]
fn seam_contact_composes_literal_windows_on_both_closed_lifts() {
    let domain = crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84());
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(domain, None);
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    for (line, point, expected) in [
        (
            "LINESTRING Z(170 10 0,180 10 10)",
            "POINT Z(-180 10 30)",
            Some(20.0),
        ),
        (
            "LINESTRING Z(-180 10 10,-170 10 0)",
            "POINT Z(180 10 30)",
            Some(20.0),
        ),
        (
            "LINESTRING Z(170 10 0,179 10 10)",
            "POINT Z(-180 10 30)",
            None,
        ),
    ] {
        let [line, point] = [parse(line), parse(point)];
        for rows in [[&line, &point], [&point, &line]] {
            let mut work = GridWork::new("point and line seam", 100_000);
            let Reconstruction::Selected { shape, .. } = select(
                SourceCatalog::collect(domain, rows.into_iter(), CoordinateAxes::XYZ).unwrap(),
                (1.0, 1.0),
                (0.0, 0.0),
                CoordinateAxes::XYZ,
                OverlayOp::Intersection,
                &context,
                &mut work,
            )
            .unwrap() else {
                panic!("expected a decided direct seam word");
            };
            if let Some(z) = expected {
                let Shape::Point(point) = shape else {
                    panic!("expected original endpoint contact");
                };
                assert_eq!([point.x, point.y, point.z().unwrap()], [-180.0, 10.0, z]);
            } else {
                assert!(shape.is_empty());
            }
        }
    }
}

#[test]
fn wrapped_direct_arc_keeps_the_original_branch_without_a_seam_vertex() {
    let domain = crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let marks = parse("MULTIPOINT Z((0 0 99), (175 2 99), (-175 2 99))");
    let seam = parse("POINT Z(-180 0 99)");
    let stations = parse("MULTIPOINT Z((175 0 99), (-180 0 99), (-175 0 99))");
    for line in [
        "LINESTRING Z(170 0 10,-170 0 30)",
        "LINESTRING Z(-170 0 30,170 0 10)",
    ] {
        let line = parse(line);
        let run = |marks, operation| {
            let mut work = GridWork::new("wrapped source cover", 100_000);
            select(
                SourceCatalog::collect(domain, [&line, marks].into_iter(), CoordinateAxes::XYZ)
                    .unwrap(),
                (1.0, 1.0),
                (0.0, 0.0),
                CoordinateAxes::XYZ,
                operation,
                &context,
                &mut work,
            )
            .unwrap()
        };
        let Reconstruction::Selected {
            shape: Shape::LineString(line),
            ..
        } = run(&marks, OverlayOp::Difference)
        else {
            panic!("the short wrapped arc misses all three foreign marks");
        };
        let mut coordinates = line
            .points()
            .map(|p| [p.x, p.y, p.z().unwrap()])
            .collect::<Vec<_>>();
        coordinates.sort_unstable_by(|a, b| a[0].total_cmp(&b[0]));
        assert_eq!(coordinates, [[-170.0, 0.0, 30.0], [170.0, 0.0, 10.0]]);
        let Reconstruction::Selected {
            shape: Shape::Point(point),
            ..
        } = run(&seam, OverlayOp::Intersection)
        else {
            panic!("the independently sourced seam mark requires a knot");
        };
        assert_eq!([point.x, point.y], [-180.0, 0.0]);
        // On the equator Z rises one unit per degree. Every source witness
        // in the two seam cells is within half a degree of Z=20.
        assert!((point.z().unwrap() - 59.5).abs() <= 0.25);
        let Reconstruction::Selected {
            shape: Shape::MultiPoint(points),
            ..
        } = run(&stations, OverlayOp::Intersection)
        else {
            panic!("required visits on both sheets must keep one directed order");
        };
        let mut actual = points
            .iter()
            .map(|p| (p.x, p.y, p.z().unwrap()))
            .collect::<Vec<_>>();
        actual.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        let expected = [(-180.0, 59.5), (-175.0, 62.0), (175.0, 57.0)];
        assert_eq!(actual.len(), expected.len());
        for ((x, y, z), (want_x, want_z)) in actual.into_iter().zip(expected) {
            assert_eq!([x, y], [want_x, 0.0]);
            assert!((z - want_z).abs() <= 0.25);
        }
    }
}

#[test]
fn mixed_wrapped_arc_admits_its_ordinary_signed_visit() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = GeographicFrame::crs84();
    let domain = TopologyDomain::Spherical(frame);
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(domain, None);
    let parse = |text| crate::io::parse_wkt(text).unwrap();
    let Shape::Polygon(raw) = parse("POLYGON((0 -12,10 -12,10 -7,0 -12))") else {
        unreachable!()
    };
    let area = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
        vec![],
    ));
    let marks = parse("MULTIPOINT((175 20),(-175 20),(175 21))");
    let latitude_in_column = (20.2_f64.to_radians().tan() * 5_f64.to_radians().cos()
        / 10_f64.to_radians().cos())
    .atan()
    .to_degrees();
    assert!((20. ..20.5).contains(&latitude_in_column));
    let mixed = |line| Shape::geometry_collection(vec![line, area.clone()]).unwrap();
    let written = mixed(parse("LINESTRING(170 20,175 20,-175 20,-170 20)"));
    let intersection = spherical_overlay(
        &[&written, &marks],
        OverlayOp::Intersection,
        false,
        &context,
    )
    .unwrap();
    let expected = parse("MULTIPOINT((175 20),(-175 20))");
    assert!(
        super::super::spherical_relate(&intersection, &expected, frame)
            .unwrap()
            .is_equal_topo()
    );
    let run = |operand: &Shape, op, limit| {
        let sources =
            SourceCatalog::collect(domain, [operand, &marks].into_iter(), CoordinateAxes::XY)
                .unwrap();
        let mut work = GridWork::new("mixed wrapped ordinary visit", limit);
        select(
            sources,
            (5., 1.),
            (0., 0.),
            CoordinateAxes::XY,
            op,
            &context,
            &mut work,
        )
    };
    let selected = |result: Result<Reconstruction>| {
        let result = result.unwrap();
        let Reconstruction::Selected { shape, .. } = result else {
            panic!("{result:?}");
        };
        shape
    };
    let expected_union = Shape::geometry_collection(vec![written, parse("POINT(175 21)")]).unwrap();
    for raw in [
        "LINESTRING(170 20.2,-170 20.2)",
        "LINESTRING(-170 20.2,170 20.2)",
    ] {
        let line = parse(raw);
        assert!(
            !super::super::spherical_relate(&line, &marks, frame)
                .unwrap()
                .is_intersects()
        );
        let operand = mixed(line);
        for (op, expected) in [
            (OverlayOp::Intersection, &expected),
            (OverlayOp::Union, &expected_union),
        ] {
            let shape = selected(run(&operand, op, 1_000_000));
            assert!(
                super::super::spherical_relate(&shape, expected, frame)
                    .unwrap()
                    .is_equal_topo(),
                "{shape:?}"
            );
        }
        assert!(matches!(
            run(&operand, OverlayOp::Intersection, 25)
                .unwrap_err()
                .kind(),
            ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn mixed_turn_realization_admits_its_source_backed_tip() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = GeographicFrame::crs84();
    let domain = TopologyDomain::Spherical(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |text| crate::io::parse_wkt(text).unwrap();
    let Shape::Polygon(raw) = parse("POLYGON((0 0,100 0,0 10,0 0))") else {
        unreachable!()
    };
    let area = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
        vec![],
    ));
    let line = parse("LINESTRING ZM(-40 33 10 7,40 33 110 7)");
    let root = parse("POINT ZM(0 40 20 7)");
    let tip = parse("LINESTRING(0 30,0 40)");
    assert!(
        !super::super::spherical_relate(&line, &root, frame)
            .unwrap()
            .is_intersects()
    );
    let crest = (33_f64.to_radians().tan() / 40_f64.to_radians().cos())
        .atan()
        .to_degrees();
    assert!((40. ..45.).contains(&crest));
    let expected = Shape::geometry_collection(vec![area.clone(), tip]).unwrap();
    let sources = || {
        SourceCatalog::collect(
            domain,
            [&area, &line, &root].into_iter(),
            CoordinateAxes::XYZM,
        )
        .unwrap()
    };
    let run = |limit| {
        let mut work = GridWork::new("mixed fold with source-backed tip", limit);
        select(
            sources(),
            (100., 10.),
            (0., 0.),
            CoordinateAxes::XYZM,
            OverlayOp::Union,
            &context,
            &mut work,
        )
    };
    let result = run(1_000_000).unwrap();
    let Reconstruction::Selected { shape, .. } = result else {
        panic!("{result:?}");
    };
    assert!(
        super::super::spherical_relate(&shape.force_2d().unwrap(), &expected, frame)
            .unwrap()
            .is_equal_topo()
    );
    assert!(
        shape.any_point(|p| p.xy() == XY::new(0., 40.)
            && (p.z().unwrap() - 40.).abs() < 1e-8
            && p.m() == Some(7.)),
        "{shape:?}"
    );
    assert!(matches!(
        run(25).unwrap_err().kind(),
        ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn mixed_late_fold_binds_mark_on_both_passes() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = GeographicFrame::crs84();
    let domain = TopologyDomain::Spherical(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |text| crate::io::parse_wkt(text).unwrap();
    let Shape::Polygon(raw) = parse("POLYGON((0 0,100 0,0 10,0 0))") else {
        unreachable!()
    };
    let area = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
        vec![],
    ));
    let line = parse("LINESTRING(-49 34,49 34)");
    let root = parse("POINT(0 40)");
    assert!(
        !super::super::spherical_relate(&line, &root, frame)
            .unwrap()
            .is_intersects()
    );
    let crest = (34_f64.to_radians().tan() / 49_f64.to_radians().cos())
        .atan()
        .to_degrees();
    // Each original half crosses 40°, and the unmarked tip is in row 45°.
    assert!((45. ..47.5).contains(&crest));
    let written = parse("LINESTRING(0 35,0 40,0 45,0 40,0 35)");
    let hold = |line| Shape::geometry_collection(vec![area.clone(), line]).unwrap();
    let expected = spherical_overlay(
        &[&hold(written), &root],
        OverlayOp::Intersection,
        false,
        &context,
    )
    .unwrap();
    assert_eq!(expected, root);
    let run = |operand: &Shape, root: &Shape, axes, op, limit| {
        let sources = SourceCatalog::collect(domain, [operand, root].into_iter(), axes).unwrap();
        let mut work = GridWork::new("mixed late fold interior visit", limit);
        select(sources, (100., 5.), (0., 0.), axes, op, &context, &mut work)
    };
    let operand = hold(line);
    let selected = |result: Result<Reconstruction>| {
        let result = result.unwrap();
        let Reconstruction::Selected { shape, .. } = result else {
            panic!("{result:?}");
        };
        shape
    };
    let union = selected(run(
        &operand,
        &root,
        CoordinateAxes::XY,
        OverlayOp::Union,
        1_000_000,
    ));
    let written_support = hold(parse("LINESTRING(0 35,0 45)"));
    assert!(
        super::super::spherical_relate(&union, &written_support, frame)
            .unwrap()
            .is_equal_topo()
    );
    assert_eq!(
        selected(run(
            &operand,
            &root,
            CoordinateAxes::XY,
            OverlayOp::Intersection,
            1_000_000
        )),
        expected
    );
    assert!(matches!(
        run(
            &operand,
            &root,
            CoordinateAxes::XY,
            OverlayOp::Intersection,
            25
        )
        .unwrap_err()
        .kind(),
        ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
    let mark = parse("POINT ZM(0 40 20 7)");
    let mut value = None;
    for line in [
        "LINESTRING ZM(-49 34 10 7,49 34 110 7)",
        "LINESTRING ZM(49 34 110 7,-49 34 10 7)",
    ] {
        let shape = selected(run(
            &hold(parse(line)),
            &mark,
            CoordinateAxes::XYZM,
            OverlayOp::Intersection,
            1_000_000,
        ));
        let Shape::Point(p) = shape else {
            panic!("{shape:?}");
        };
        assert_eq!([p.x, p.y], [0., 40.]);
        assert_eq!(p.m(), Some(7.));
        let z = p.z().unwrap();
        // The western line vote is strictly below its midpoint Z60,
        // and the independent stored Point votes once at Z20.
        assert!((15. ..40.).contains(&z), "{p:?}");
        if let Some(previous) = value.replace(z) {
            assert!((previous - z).abs() < 1e-8, "{previous} != {z}");
        }
    }
}

#[test]
fn mixed_turn_does_not_hide_an_independent_required_visit() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = GeographicFrame::crs84();
    let domain = TopologyDomain::Spherical(frame);
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(domain, None);
    let parse = |text| crate::io::parse_wkt(text).unwrap();
    let Shape::Polygon(raw) = parse("POLYGON((0 0,100 0,0 10,0 0))") else {
        unreachable!()
    };
    let area = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
        vec![],
    ));
    let turn = parse("LINESTRING(-40 30,40 30)");
    let line = parse("LINESTRING(-30 -23,60 -23)");
    let root = parse("POINT(0 -30)");
    let witness = Shape::geometry_collection(vec![
        area.clone(),
        parse("LINESTRING(0 30,0 40)"),
        parse("LINESTRING(0 -20,0 -30,100 -20)"),
    ])
    .unwrap();
    assert!(
        !super::super::spherical_relate(&line, &root, frame)
            .unwrap()
            .is_intersects()
    );
    assert!(
        !super::super::spherical_relate(&line, &turn, frame)
            .unwrap()
            .is_intersects()
    );
    let latitude = -(23_f64.to_radians().tan() / 45_f64.to_radians().cos())
        .atan()
        .to_degrees();
    assert!((-35. ..-25.).contains(&latitude));
    let run = |limit| {
        let sources = SourceCatalog::collect(
            domain,
            [&area, &turn, &line, &root].into_iter(),
            CoordinateAxes::XY,
        )
        .unwrap();
        let mut work = GridWork::new("induced visit beside independent fold", limit);
        select(
            sources,
            (100., 10.),
            (0., 0.),
            CoordinateAxes::XY,
            OverlayOp::Union,
            &context,
            &mut work,
        )
    };
    let got = run(1_000_000).unwrap();
    let Reconstruction::Selected { shape, .. } = got else {
        panic!("{got:?}");
    };
    assert!(
        super::super::spherical_relate(&shape, &witness, frame)
            .unwrap()
            .is_equal_topo(),
        "{shape:?}"
    );
    assert!(matches!(
        run(25).unwrap_err().kind(),
        ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn mixed_independent_spans_share_only_a_certified_native_point() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = GeographicFrame::crs84();
    let domain = TopologyDomain::Spherical(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |text| crate::io::parse_wkt(text).unwrap();
    let Shape::Polygon(raw) = parse("POLYGON((0 20,10 20,10 25,0 25,0 20))") else {
        unreachable!()
    };
    let area = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
        vec![],
    ));
    let a = parse("LINESTRING ZM(-1 0.4 10 7,0.49 -0.55 10 7)");
    let b = parse("LINESTRING ZM(-0.49 0.55 80 7,1 -0.4 80 7)");
    let root = parse("POINT ZM(0 0 30 7)");
    for (a, b) in [(&a, &b), (&a, &root), (&b, &root), (&area, &root)] {
        assert!(
            !super::super::spherical_relate(a, b, frame)
                .unwrap()
                .is_intersects()
        );
    }
    // The two source meridian hits have latitude about ±0.238°;
    // they independently own the unit cell. The written drawing shares
    // a node, not a span: the west/south and north/east fans are adjacent.
    let expected = Shape::geometry_collection(vec![
        area.clone(),
        parse("MULTILINESTRING((-1 0,0 0,0 -1),(0 1,0 0,1 0))"),
    ])
    .unwrap();
    let other = Shape::geometry_collection(vec![area, b]).unwrap();
    let sources = || {
        SourceCatalog::collect(
            domain,
            [&a, &other, &root].into_iter(),
            CoordinateAxes::XYZM,
        )
        .unwrap()
    };
    let run = |limit| {
        let mut work = GridWork::new("independent source spans at one point", limit);
        select(
            sources(),
            (1., 1.),
            (0., 0.),
            CoordinateAxes::XYZM,
            OverlayOp::Union,
            &context,
            &mut work,
        )
    };
    let got = run(1_000_000).unwrap();
    let Reconstruction::Selected { shape, .. } = got else {
        panic!("{got:?}");
    };
    assert!(
        super::super::spherical_relate(&shape.force_2d().unwrap(), &expected, frame)
            .unwrap()
            .is_equal_topo()
    );
    let mut found = 0;
    shape.any_point(|p| {
        if [p.x, p.y] == [0., 0.] {
            found += 1;
            assert_eq!((p.z(), p.m()), (Some(40.), Some(7.)));
        }
        false
    });
    assert!(found > 0);
    assert!(matches!(
        run(25).unwrap_err().kind(),
        ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn shared_mixed_line_atoms_keep_all_original_point_and_edge_votes() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = GeographicFrame::crs84();
    let domain = TopologyDomain::Spherical(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |text| crate::io::parse_wkt(text).unwrap();
    let Shape::Polygon(raw) = parse("POLYGON((0 20,10 20,10 25,0 25,0 20))") else {
        unreachable!()
    };
    let area = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
        vec![],
    ));
    for (text, point, expected, originally_attached) in [
        (
            "MULTILINESTRING ZM((-45 0.4 10 7,45 0.4 10 7),(45 0.4 80 7,-45 0.4 80 7))",
            "POINT ZM(0 1 30 7)",
            [0., 1.],
            false,
        ),
        (
            "MULTILINESTRING ZM((0 -4.2 10 7,0 4.2 10 7),(0 4.2 80 7,0 -4.2 80 7))",
            "POINT ZM(0 0 30 7)",
            [0., 0.],
            true,
        ),
    ] {
        let lines = parse(text);
        let point = parse(point);
        assert_eq!(
            super::super::spherical_relate(&lines, &point, frame)
                .unwrap()
                .is_intersects(),
            originally_attached
        );
        let mixed = Shape::geometry_collection(vec![area.clone(), lines.clone()]).unwrap();
        for operands in [[&lines, &point], [&point, &mixed]] {
            let axes = CoordinateAxes::XYZM;
            let sources = SourceCatalog::collect(domain, operands.into_iter(), axes).unwrap();
            let mut work = GridWork::new("shared original line point attachment", 1_000_000);
            let result = select(
                sources,
                (5., 1.),
                (0., 0.),
                axes,
                OverlayOp::Intersection,
                &context,
                &mut work,
            )
            .unwrap();
            let Reconstruction::Selected {
                shape: Shape::Point(p),
                ..
            } = result
            else {
                panic!("{text}: {result:?}");
            };
            assert_eq!([p.x, p.y], expected);
            assert_eq!(p.z(), Some(40.));
            assert_eq!(p.m(), Some(7.));
        }
    }
}

#[test]
fn mixed_ordinary_line_induction_must_reach_native_review() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = GeographicFrame::crs84();
    let domain = TopologyDomain::Spherical(frame);
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(domain, None);
    let parse = |text| crate::io::parse_wkt(text).unwrap();
    let Shape::Polygon(raw) = parse("POLYGON((0 20,10 20,10 25,0 25,0 20))") else {
        unreachable!()
    };
    let area = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
        vec![],
    ));
    let line = parse("LINESTRING(-45 0.4,45 0.4)");
    let drawing = parse("LINESTRING(-45 0,0 1,45 0)");
    let root = parse("POINT(0 1)");
    let with_area =
        |line: &Shape| Shape::geometry_collection(vec![area.clone(), line.clone()]).unwrap();
    assert!(
        !super::super::spherical_relate(&line, &root, frame)
            .unwrap()
            .is_intersects()
    );
    assert!(
        !super::super::spherical_relate(&area, &root, frame)
            .unwrap()
            .is_intersects()
    );
    let crest = (0.4_f64.to_radians().tan() / 45_f64.to_radians().cos())
        .atan()
        .to_degrees();
    assert!((0.5..1.5).contains(&crest));
    let run = |first: &Shape, limit| {
        let sources =
            SourceCatalog::collect(domain, [first, &root].into_iter(), CoordinateAxes::XY).unwrap();
        let mut work = GridWork::new("ordinary mixed induced visit", limit);
        select(
            sources,
            (5., 1.),
            (0., 0.),
            CoordinateAxes::XY,
            OverlayOp::Intersection,
            &context,
            &mut work,
        )
    };
    for input in [&line, &with_area(&drawing)] {
        let got = run(input, 1_000_000).unwrap();
        let Reconstruction::Selected { shape, .. } = got else {
            panic!("{got:?}");
        };
        assert!(
            super::super::spherical_relate(&shape, &root, frame)
                .unwrap()
                .is_equal_topo()
        );
    }
    let mixed = with_area(&line);
    let got = run(&mixed, 1_000_000).unwrap();
    let Reconstruction::Selected { shape, .. } = got else {
        panic!("{got:?}");
    };
    assert!(
        super::super::spherical_relate(&shape, &root, frame)
            .unwrap()
            .is_equal_topo()
    );
    assert!(matches!(
        run(&mixed, 25).unwrap_err().kind(),
        ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn mixed_confined_contact_run_is_not_limited_to_a_pair() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = GeographicFrame::crs84();
    let domain = TopologyDomain::Spherical(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |text| crate::io::parse_wkt(text).unwrap();
    let polygon = |text| {
        let Shape::Polygon(raw) = parse(text) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
            vec![],
        ))
    };
    let area = polygon("POLYGON ZM((0 -10 0 7,20 -10 0 7,20 10 100 7,0 10 100 7,0 -10 0 7))");
    let literal_area = polygon("POLYGON((0 -10,20 -10,20 10,0 10,0 0,0 -10))");
    let lines = parse(
        "GEOMETRYCOLLECTION ZM(LINESTRING(0 -0.25 20 7,5 -3 20 7),LINESTRING(0 0.25 60 7,5 3 60 7),LINESTRING(0 0.125 40 7,5 0 40 7),LINESTRING(7 0 70 7,10.1 0 100 7,10.2 0 140 7,14 0 200 7),POINT(9 4 90 7))",
    );
    let literal_lines = parse(
        "GEOMETRYCOLLECTION(LINESTRING(0 0,5 -3),LINESTRING(0 0,5 3),LINESTRING(0 0,5 0),LINESTRING(7 0,10 0,14 0),POINT(9 4))",
    );
    let run = |a, b, limit| {
        let axes = CoordinateAxes::XYZM;
        let sources = SourceCatalog::collect(domain, [a, b].into_iter(), axes).unwrap();
        let mut work = GridWork::new("disjoint original event classes", limit);
        select(
            sources,
            (1., 1.),
            (0., 0.),
            axes,
            OverlayOp::Intersection,
            &context,
            &mut work,
        )
    };
    let result = run(&literal_area, &literal_lines, 1_000_000).unwrap();
    let Reconstruction::Selected { shape, .. } = result else {
        panic!("{result:?}");
    };
    assert!(
        super::super::spherical_relate(&shape.force_2d().unwrap(), &literal_lines, frame)
            .unwrap()
            .is_equal_topo()
    );
    let result = run(&area, &lines, 1_000_000).unwrap();
    let Reconstruction::Selected { shape, .. } = result else {
        panic!("{result:?}");
    };
    assert!(
        super::super::spherical_relate(&shape.force_2d().unwrap(), &literal_lines, frame)
            .unwrap()
            .is_equal_topo()
    );
    for ([x, y], z) in [
        ([0., 0.], (20. + 40. + 60. + 50.625) / 4.),
        ([10., 0.], 120.),
        ([9., 4.], 90.),
    ] {
        assert!(
            shape.any_point(|p| p.xy() == XY::new(x, y)
                && (p.z().unwrap() - z).abs() < 1e-8
                && p.m() == Some(7.)),
            "{shape:?}"
        );
    }
    assert!(matches!(
        run(&area, &lines, 25).unwrap_err().kind(),
        ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn mixed_disjoint_original_equivalences_have_a_writable_drawing() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = GeographicFrame::crs84();
    let domain = TopologyDomain::Spherical(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |text| crate::io::parse_wkt(text).unwrap();
    let polygon = |text| {
        let Shape::Polygon(raw) = parse(text) else {
            unreachable!()
        };
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
            vec![],
        ))
    };
    let area = polygon("POLYGON ZM((0 -10 0 7,20 -10 0 7,20 10 100 7,0 10 100 7,0 -10 0 7))");
    let literal_area = polygon("POLYGON((0 -10,20 -10,20 10,0 10,0 0,0 -10))");
    let lines = parse(
        "GEOMETRYCOLLECTION ZM(LINESTRING(0 -0.25 20 7,5 -3 20 7),LINESTRING(0 0.25 60 7,5 3 60 7),LINESTRING(7 0 70 7,10.1 0 100 7,10.2 0 140 7,14 0 200 7),POINT(9 4 90 7))",
    );
    let literal_lines = parse(
        "GEOMETRYCOLLECTION(LINESTRING(0 0,5 -3),LINESTRING(0 0,5 3),LINESTRING(7 0,10 0,14 0),POINT(9 4))",
    );
    let run = |a, b, limit| {
        let axes = CoordinateAxes::XYZM;
        let sources = SourceCatalog::collect(domain, [a, b].into_iter(), axes).unwrap();
        let mut work = GridWork::new("disjoint original event classes", limit);
        select(
            sources,
            (1., 1.),
            (0., 0.),
            axes,
            OverlayOp::Intersection,
            &context,
            &mut work,
        )
    };
    let result = run(&literal_area, &literal_lines, 1_000_000).unwrap();
    let Reconstruction::Selected { shape, .. } = result else {
        panic!("{result:?}");
    };
    assert!(
        super::super::spherical_relate(&shape.force_2d().unwrap(), &literal_lines, frame)
            .unwrap()
            .is_equal_topo()
    );
    let result = run(&area, &lines, 1_000_000).unwrap();
    let Reconstruction::Selected { shape, .. } = result else {
        panic!("{result:?}");
    };
    assert!(
        super::super::spherical_relate(&shape.force_2d().unwrap(), &literal_lines, frame)
            .unwrap()
            .is_equal_topo()
    );
    for ([x, y], z) in [
        ([0., 0.], (20. + 60. + 48.75) / 3.),
        ([10., 0.], 120.),
        ([9., 4.], 90.),
    ] {
        assert!(
            shape.any_point(|p| p.xy() == XY::new(x, y)
                && (p.z().unwrap() - z).abs() < 1e-8
                && p.m() == Some(7.)),
            "{shape:?}"
        );
    }
    assert!(matches!(
        run(&area, &lines, 25).unwrap_err().kind(),
        ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn mixed_disjoint_rim_receipts_compose_in_one_selection() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = GeographicFrame::crs84();
    let domain = TopologyDomain::Spherical(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |text| crate::io::parse_wkt(text).unwrap();
    let ring = |text, side| {
        let Shape::Polygon(p) = parse(text) else {
            unreachable!()
        };
        SurfaceRing::new(p.shell().unwrap().clone(), side)
    };
    let area = Shape::Polygon(Polygon::surface(
        ring(
            "POLYGON ZM((0 -10 0 7,20 -10 0 7,20 10 100 7,0 10 100 7,0 -10 0 7))",
            SurfaceSide::Left,
        ),
        vec![ring(
            "POLYGON ZM((12 -4.25 0 7,16 -4 0 7,16 5 100 7,12 5 100 7,12 -4.25 0 7))",
            SurfaceSide::Right,
        )],
    ));
    let lines = parse("MULTILINESTRING ZM((0 -0.25 20 7,5 -3 20 7),(0 0.25 60 7,5 3 60 7))");
    let point = parse("POINT ZM(11.75 0 30 7)");
    assert_eq!(
        super::super::spherical_relate(&area, &point, frame)
            .unwrap()
            .0[0],
        b'0'
    );
    let other = Shape::geometry_collection(vec![lines.clone(), point.clone()]).unwrap();
    let run = |b| {
        let axes = CoordinateAxes::XYZM;
        let sources = SourceCatalog::collect(domain, [&area, b].into_iter(), axes).unwrap();
        let mut work = GridWork::new("composed original rim receipts", 1_000_000);
        select(
            sources,
            (1., 1.),
            (0., 0.),
            axes,
            OverlayOp::Intersection,
            &context,
            &mut work,
        )
        .unwrap()
    };
    for (input, [x, y], z) in [
        (&lines, [0., 0.], (20. + 60. + 48.75) / 3.),
        (&point, [12., 0.], f64::midpoint(30., 100. * 4.25 / 9.25)),
    ] {
        let out = run(input);
        let Reconstruction::Selected { shape, .. } = out else {
            panic!("{out:?}");
        };
        assert!(
            shape.any_point(|p| p.xy() == XY::new(x, y)
                && (p.z().unwrap() - z).abs() < 1e-8
                && p.m() == Some(7.)),
            "{shape:?}"
        );
    }
    let out = run(&other);
    let Reconstruction::Selected { shape, .. } = out else {
        panic!("{out:?}");
    };
    let expected =
        parse("GEOMETRYCOLLECTION(LINESTRING(0 0,5 -3),LINESTRING(0 0,5 3),POINT(12 0))");
    assert!(
        super::super::spherical_relate(&shape.force_2d().unwrap(), &expected, frame)
            .unwrap()
            .is_equal_topo()
    );
    for ([x, y], z) in [
        ([0., 0.], (20. + 60. + 48.75) / 3.),
        ([12., 0.], f64::midpoint(30., 100. * 4.25 / 9.25)),
    ] {
        assert!(
            shape.any_point(|p| p.xy() == XY::new(x, y)
                && (p.z().unwrap() - z).abs() < 1e-8
                && p.m() == Some(7.)),
            "{shape:?}"
        );
    }
}

#[test]
fn mixed_field_receipt_clocks_conflict_only_on_the_same_source_and_site() {
    let site = crate::geometry::PointKey::new(Point::new_raw_xy(0., 0.));
    let elsewhere = crate::geometry::PointKey::new(Point::new_raw_xy(1., 0.));
    let base = SourceSiteClocks::from([((0, site), ExactRational::from_f64(0.25))]);
    let mut merged = SourceSiteClocks::from([
        ((1, site), ExactRational::from_f64(0.5)),
        ((0, elsewhere), ExactRational::from_f64(0.5)),
        ((0, site), ExactRational::from_f64(0.25)),
    ]);
    let mut work = GridWork::new("exact clock agreement", 10_000);
    assert!(merge_source_site_clocks(&base, &mut merged, &mut work).unwrap());
    assert_eq!(merged.len(), 3);
    merged.insert((0, site), ExactRational::from_f64(0.25_f64.next_up()));
    assert!(!merge_source_site_clocks(&base, &mut merged, &mut work).unwrap());
}

#[test]
fn confined_rim_contacts_keep_distinct_original_clocks_and_select() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = GeographicFrame::crs84();
    let domain = TopologyDomain::Spherical(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |text| crate::io::parse_wkt(text).unwrap();
    let expected =
        parse("GEOMETRYCOLLECTION(LINESTRING(0 0,5 -3),LINESTRING(0 0,5 3),POINT(10 2))");
    let lines = parse(
        "GEOMETRYCOLLECTION ZM(LINESTRING(0 -0.25 20 7,5 -3 20 7),LINESTRING(0 0.25 60 7,5 3 60 7),POINT(10 2 90 7))",
    );
    let lines_rev = parse(
        "GEOMETRYCOLLECTION ZM(POINT(10 2 90 7),LINESTRING(5 3 60 7,0 0.25 60 7),LINESTRING(5 -3 20 7,0 -0.25 20 7))",
    );
    for (text, side, other, reverse) in [
        (
            "POLYGON ZM((0 -10 0 7,20 -10 0 7,20 10 100 7,0 10 100 7,0 -10 0 7))",
            SurfaceSide::Left,
            &lines,
            false,
        ),
        (
            "POLYGON ZM((0 -10 0 7,0 10 100 7,20 10 100 7,20 -10 0 7,0 -10 0 7))",
            SurfaceSide::Right,
            &lines_rev,
            true,
        ),
    ] {
        let Shape::Polygon(raw) = parse(text) else {
            unreachable!()
        };
        let shell = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(raw.shell().unwrap().clone(), side),
            vec![],
        ));
        let operands = if reverse {
            [other, &shell]
        } else {
            [&shell, other]
        };
        let axes = CoordinateAxes::XYZM;
        let run = |mut work: GridWork| {
            let sources = SourceCatalog::collect(domain, operands.into_iter(), axes).unwrap();
            select(
                sources,
                (1., 1.),
                (0., 0.),
                axes,
                OverlayOp::Intersection,
                &context,
                &mut work,
            )
        };
        let result = run(GridWork::new("confined rim interval", 1_000_000)).unwrap();
        let Reconstruction::Selected { shape, .. } = result else {
            panic!("{result:?}");
        };
        assert!(
            super::super::spherical_relate(&shape.force_2d().unwrap(), &expected, frame)
                .unwrap()
                .is_equal_topo()
        );
        assert!(
            shape.any_point(|p| p.xy() == XY::new(10., 2.)
                && p.z() == Some(90.)
                && p.m() == Some(7.))
        );
        let mut found = 0;
        shape.any_point(|p| {
            if [p.x, p.y] == [0., 0.] {
                found += 1;
                // Exact equal-distance contacts; canonical ray chooses south.
                assert!(
                    (p.z().unwrap() - (20. + 60. + 48.75) / 3.).abs() < 1e-8,
                    "{p:?}"
                );
                assert_eq!(p.m(), Some(7.));
            }
            false
        });
        assert!(found > 0);
        assert!(matches!(
            run(GridWork::new("confined rim short debit", 25))
                .unwrap_err()
                .kind(),
            ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn mixed_aligned_carriers_select_original_polygon_side() {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = GeographicFrame::crs84();
    let domain = TopologyDomain::Spherical(frame);
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(domain, None);
    let parse = |text| crate::io::parse_wkt(text).unwrap();
    let Shape::Polygon(raw) = parse("POLYGON((0 -10,20 -10,20 10,0 10,0 -10))") else {
        unreachable!()
    };
    let area = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
        vec![],
    ));
    let lines = parse("MULTILINESTRING((-5.2 0,5.2 0),(-5.2 -3.2,5.2 3.2))");
    let Shape::Polygon(raw) = parse("POLYGON((0 -10,20 -10,20 10,0 10,0 0,0 -10))") else {
        unreachable!()
    };
    let literal_area = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
        vec![],
    ));
    let literal = parse("MULTILINESTRING((-5 0,0 0,5 0),(-5 -3,0 0,5 3))");
    let expected = parse("MULTILINESTRING((0 0,5 0),(0 0,5 3))");
    let origin = parse("POINT(0 0)");
    assert!(
        super::super::spherical_relate(&area, &origin, frame)
            .unwrap()
            .is_intersects()
    );
    for line in ["LINESTRING(-5.2 0,5.2 0)", "LINESTRING(-5.2 -3.2,5.2 3.2)"] {
        assert!(
            super::super::spherical_relate(&parse(line), &origin, frame)
                .unwrap()
                .is_intersects()
        );
    }
    let run = |area, lines, work: &mut GridWork| {
        let sources =
            SourceCatalog::collect(domain, [area, lines].into_iter(), CoordinateAxes::XY).unwrap();
        select(
            sources,
            (1., 1.),
            (0., 0.),
            CoordinateAxes::XY,
            OverlayOp::Intersection,
            &context,
            work,
        )
    };
    let result = run(
        &literal_area,
        &literal,
        &mut GridWork::new("aligned three-carrier drawing", 1_000_000),
    )
    .unwrap();
    let Reconstruction::Selected { shape, .. } = result else {
        panic!("{result:?}");
    };
    assert!(
        super::super::spherical_relate(&shape, &expected, frame)
            .unwrap()
            .is_equal_topo()
    );
    let actual = run(
        &area,
        &lines,
        &mut GridWork::new("moved three-carrier crossing", 1_000_000),
    )
    .unwrap();
    let Reconstruction::Selected { shape, .. } = actual else {
        panic!("{actual:?}");
    };
    assert!(
        super::super::spherical_relate(&shape, &expected, frame)
            .unwrap()
            .is_equal_topo()
    );
    // Ordinary set selection of the independently written drawing still
    // has the same selected polygon side and both inside line tails.
    let ordinary = spherical_overlay;
    let intersection = ordinary(
        &[&literal_area, &literal],
        OverlayOp::Intersection,
        false,
        &context,
    )
    .unwrap();
    assert!(
        super::super::spherical_relate(&intersection, &expected, frame)
            .unwrap()
            .is_equal_topo()
    );
    let union = ordinary(
        &[&literal_area, &literal],
        OverlayOp::Union,
        false,
        &context,
    )
    .unwrap();
    assert!(matches!(
        run(
            &area,
            &lines,
            &mut GridWork::new("three-carrier cutoff", 25)
        )
        .unwrap_err()
        .kind(),
        ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
    let exterior = parse("MULTILINESTRING((-5 0,0 0),(-5 -3,0 0))");
    let expected_union = Shape::geometry_collection(vec![literal_area, exterior]).unwrap();
    assert!(
        super::super::spherical_relate(&union, &expected_union, frame)
            .unwrap()
            .is_equal_topo()
    );
    assert!(
        !super::super::spherical_relate(&union, &parse("POINT(-2 2)"), frame)
            .unwrap()
            .is_intersects()
    );
}

#[test]
fn mixed_shifted_carriers_confine_the_original_sector_and_locate_both_hosts() {
    use super::super::decomposition::original::{OriginalCell, SpanNominations};
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = GeographicFrame::crs84();
    let domain = TopologyDomain::Spherical(frame);
    let parse = |text| crate::io::parse_wkt(text).unwrap();
    let Shape::Polygon(raw) = parse("POLYGON((0 -10,20 -10,20 10,0 10,0 -10))") else {
        unreachable!()
    };
    let area = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
        vec![],
    ));
    // A shifted equatorial input now crosses the rim at a different
    // original event, although their published cells compete for one site.
    let shifted = parse("MULTILINESTRING((-5.2 0.2,5.2 0.2),(-5.2 -3.2,5.2 3.2))");
    // The three distinct contacts have one physical image, but they bound
    // an actual original open sector. Test the source certificates before
    // asking the routed overlay to make any selection.
    let mut proof_work = GridWork::new("three-carrier sector evidence", 1_000_000);
    let grid = Lattice::new((1., 1.), (0., 0.)).unwrap();
    let catalog =
        SourceCatalog::collect(domain, [&area, &shifted].into_iter(), CoordinateAxes::XY).unwrap();
    let events = OriginalEvents::build_with_work(&catalog, &mut proof_work).unwrap();
    let atlas = OriginalAtlas::from_events(events, &mut proof_work).unwrap();
    let events = atlas.events();
    let crossings = events
        .events()
        .iter()
        .enumerate()
        .filter_map(|(id, event)| {
            event
                .origins()
                .iter()
                .any(|origin| matches!(origin, EventOrigin::Crossing { .. }))
                .then_some(id as u32)
        })
        .collect::<Vec<_>>();
    assert_eq!(crossings.len(), 3);
    let site = Point::new_raw_xy(0., 0.);
    // This ownership check applies to both closed endpoints of every
    // interval examined below, independently of its interior sweep.
    for &node in &crossings {
        assert_eq!(
            grid.event_cell(
                events.predicates(),
                events.direction(node),
                [-5.2, 5.2],
                site,
                &mut proof_work
            )
            .unwrap(),
            EventCell::Certified
        );
    }
    let world = &atlas.semantic;
    let mut internal = BTreeSet::new();
    for (span, &atom) in world.span_atoms().iter().enumerate() {
        let ends = world.span_nodes(events.atoms(), span);
        if !ends.iter().all(|id| crossings.contains(id)) {
            continue;
        }
        let uses = events
            .atoms()
            .occurrences(events.atoms().atom(atom as usize));
        let &[occurrence] = uses else {
            panic!("each short interval has one original owner");
        };
        let (_, word) = events.occurrence_with_word(occurrence);
        let SourceFragment::Edge { source, .. } = word.source() else {
            unreachable!()
        };
        let (_, path) = catalog.original_edge_path(source).unwrap();
        let edge = path.edge_points(source);
        let carrier = Carrier::in_frame(frame, edge, &mut proof_work)
            .unwrap()
            .unwrap();
        let directed = word
            .visits()
            .array_windows::<2>()
            .copied()
            .find(|pair| *pair == ends || *pair == [ends[1], ends[0]])
            .expect("closed interval must be consecutive in its directed original word");
        let [first, last] = edge;
        if same_topological_coordinate(first.x, last.x) {
            // Endpoint ownership plus monotone latitude and this fixed
            // longitude column cover the whole intervening source interval.
            assert!(
                carrier
                    .confined_to_meridian(&grid, site.x, &mut proof_work)
                    .unwrap()
            );
        } else {
            let bounds = directed.map(|id| VisitLimit::Direction(events.direction(id)));
            assert!(
                carrier
                    .exact_components(&grid, site, bounds, false, &mut proof_work)
                    .unwrap()
                    .is_some_and(|visits| visits.len() == 1)
            );
        }
        internal.insert(span);
    }
    assert_eq!(internal.len(), 3);
    let closed = (0..world.face_count() as u32)
        .filter(|&face| {
            let boundary = world
                .darts()
                .iter()
                .enumerate()
                .filter(|(_, dart)| dart.face == face)
                .map(|(id, _)| id / 2)
                .collect::<BTreeSet<_>>();
            boundary == internal
        })
        .collect::<Vec<_>>();
    let &[sector] = closed.as_slice() else {
        panic!("expected one original intervening sector, got {closed:?}");
    };
    // Locate both original open hosts independently of either point's
    // image. These two records are in the same affine cell but different faces.
    let [inside, outside] = [Point::new_raw_xy(0.1, 0.13), Point::new_raw_xy(0.1, 0.35)];
    let mut nominations = SpanNominations::default();
    assert_eq!(
        atlas.locate_point(frame, inside, &mut nominations).unwrap(),
        OriginalCell::Face(sector)
    );
    let OriginalCell::Face(other) = atlas
        .locate_point(frame, outside, &mut nominations)
        .unwrap()
    else {
        panic!("neighbor is not an open host");
    };
    assert_ne!(sector, other);
    let mut collar = BTreeSet::new();
    for (dart, side) in world.darts().iter().enumerate() {
        if side.face != other || internal.contains(&(dart / 2)) {
            continue;
        }
        let ends = world.span_nodes(events.atoms(), dart / 2);
        if !crossings.contains(&ends[dart % 2]) || crossings.contains(&ends[1 - dart % 2]) {
            continue;
        }
        for origin in events.event_at_id(ends[1 - dart % 2]).origins() {
            if let EventOrigin::Endpoint { source, end } = *origin {
                let (_, path) = catalog.original_edge_path(source).unwrap();
                let raw = path.edge_endpoint(source, end);
                collar.insert(crate::geometry::PointKey::new(
                    grid.snap(raw, &mut proof_work).unwrap(),
                ));
            }
        }
    }
    // This open face wraps around both interior line tips: those wires
    // contribute outgoing darts as well as the selected rim side.
    assert_eq!(
        collar,
        [[5., 3.], [5., 0.], [0., -10.]]
            .map(|[x, y]| crate::geometry::PointKey::new(Point::new_raw_xy(x, y)))
            .into_iter()
            .collect()
    );

    for point in [inside, outside] {
        assert!(crate::geometry::same_point(
            grid.snap(point, &mut proof_work).unwrap(),
            site
        ));
    }
    let winding =
        super::super::validity::admit_simple_original_polygons(&catalog, &atlas, &mut proof_work)
            .unwrap()
            .unwrap();
    for face in [sector, other] {
        assert!(winding.occupies(0, face, &mut proof_work).unwrap());
    }
}

fn check_mixed_shifted_fields(host: Option<&str>, union: bool) {
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{Polygon, TopologyDomain};
    let frame = GeographicFrame::crs84();
    let domain = TopologyDomain::Spherical(frame);
    let parse = |text| crate::io::parse_wkt(text).unwrap();
    let Shape::Polygon(raw) = parse("POLYGON((0 -10,20 -10,20 10,0 10,0 0,0 -10))") else {
        unreachable!()
    };
    let literal_area = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
        vec![],
    ));
    let exterior = parse("MULTILINESTRING((-5 0,0 0),(-5 -3,0 0))");
    let expected_union = Shape::geometry_collection(vec![literal_area, exterior]).unwrap();
    let expected_tails = parse("MULTILINESTRING((0 0,5 0),(0 0,5 3))");
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let measured = SourceArcContext::new(domain, Some(&access));
    for (shell, side, lines, reverse) in [
        (
            "POLYGON ZM((0 -10 0 7,20 -10 0 7,20 10 100 7,0 10 100 7,0 -10 0 7))",
            SurfaceSide::Left,
            "MULTILINESTRING ZM((-5.2 0.2 10 7,5.2 0.2 10 7),(-5.2 -3.2 0 7,5.2 3.2 100 7))",
            false,
        ),
        (
            "POLYGON ZM((0 -10 0 7,0 10 100 7,20 10 100 7,20 -10 0 7,0 -10 0 7))",
            SurfaceSide::Right,
            "MULTILINESTRING ZM((5.2 3.2 100 7,-5.2 -3.2 0 7),(5.2 0.2 10 7,-5.2 0.2 10 7))",
            true,
        ),
    ] {
        let Shape::Polygon(raw) = parse(shell) else {
            unreachable!()
        };
        let shell = Shape::Polygon(Polygon::surface(
            SurfaceRing::new(raw.shell().unwrap().clone(), side),
            vec![],
        ));
        let lines = parse(lines);
        let point = host.map(parse);
        let origin = parse("POINT(0 0)");
        let run = |op, limit| {
            let mut operands = if reverse {
                vec![&lines, &shell]
            } else {
                vec![&shell, &lines]
            };
            if let Some(point) = &point {
                operands.insert(usize::from(reverse), point);
            }
            let sources =
                SourceCatalog::collect(domain, operands.into_iter(), CoordinateAxes::XYZM).unwrap();
            let mut work = GridWork::new("closed original sectors", limit);
            select(
                sources,
                (1., 1.),
                (0., 0.),
                CoordinateAxes::XYZM,
                op,
                &measured,
                &mut work,
            )
        };
        let z = if host.is_some() { 50. } else { 110. / 3. };
        let ops = [OverlayOp::Intersection, OverlayOp::Union];
        for op in ops.into_iter().take(if union { 2 } else { 1 }) {
            let wanted = if op == OverlayOp::Union {
                &expected_union
            } else if host.is_some() {
                &origin
            } else {
                &expected_tails
            };
            let result = run(op, 1_000_000).unwrap();
            let Reconstruction::Selected { shape, .. } = result else {
                panic!("{op:?}: {result:?}");
            };
            assert!(
                super::super::spherical_relate(&shape.force_2d().unwrap(), wanted, frame)
                    .unwrap()
                    .is_equal_topo(),
                "{shape:?}"
            );
            // Rim and diagonal each vote Z50 from their mutual contact;
            // the shifted line votes Z10 and any hosted Point votes Z90.
            assert!(
                shape.any_point(|p| [p.x, p.y] == [0., 0.]
                    && p.z().is_some_and(|value| (value - z).abs() < 1e-8)
                    && p.m() == Some(7.)),
                "{shape:?}"
            );
            if matches!(op, OverlayOp::Union) {
                let readback = spherical_overlay(
                    &[&shape, &origin],
                    OverlayOp::Intersection,
                    false,
                    &measured,
                )
                .unwrap();
                let Shape::Point(p) = readback else {
                    panic!("{readback:?}");
                };
                assert!(
                    (p.z().unwrap() - z).abs() < 1e-8 && p.m() == Some(7.),
                    "{p:?}"
                );
            }
        }
        assert!(matches!(
            run(OverlayOp::Intersection, 25).unwrap_err().kind(),
            ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn mixed_shifted_carriers_keep_original_contact_fields() {
    check_mixed_shifted_fields(None, true);
}

#[test]
fn mixed_shifted_sector_keeps_the_stored_point_of_an_erased_host() {
    check_mixed_shifted_fields(Some("POINT ZM(0.1 0.13 90 7)"), false);
}

#[test]
fn mixed_shifted_sector_transports_the_surviving_point_host() {
    check_mixed_shifted_fields(Some("POINT ZM(0.1 0.35 90 7)"), true);
}

#[test]
fn joint_meridian_return_revisits_an_induced_site_in_source_order() {
    let frame = GeographicFrame::crs84();
    let domain = crate::geometry::TopologyDomain::Spherical(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |text| crate::io::parse_wkt(text).unwrap();
    let marks = parse("MULTIPOINT ZM((-30 45 5 50),(30 45 10 50),(0 47 20 50),(0 49 0 50))");
    let filter = parse("POINT(0 47)");
    let explicit = parse("LINESTRING(-105 -1,0 45,0 47,0 49,0 47,0 45,105 31)");
    let detached = parse("LINESTRING ZM(0 -40 0 50,105 -40 0 50)");
    let detached_xy = parse("LINESTRING(0 -41,105 -41)");
    let expected = spherical_overlay(
        &[&explicit, &detached_xy],
        OverlayOp::Union,
        false,
        &context,
    )
    .unwrap();
    // tan(lat)=cos(lon)/cos(30°): the first west-to-east component
    // starts at the owned 46° wall, then row 49 separates its return.
    let cos_30 = 30_f64.to_radians().cos();
    let lat = 46_f64.to_radians();
    let west = -(lat.tan() * cos_30).acos();
    let extent = (150_f64.to_radians().cos() * cos_30).acos();
    let fraction = ((90_f64.to_radians() + west).cos() * lat.cos()).acos() / extent;
    let expected_z = f64::midpoint(20., 100. * fraction);
    // Either physical branch could win a distance ranking merely by moving
    // its representative within row 47. In particular east at +18° is
    // closer than west at −25°, yet the west component must still win.
    let similarity = |lon: f64| {
        let lon = lon.to_radians();
        let lat = (lon.cos() / cos_30).atan();
        assert!((46. ..48.).contains(&lat.to_degrees()));
        let site_lat = 47_f64.to_radians();
        site_lat.sin() * lat.sin() + site_lat.cos() * lat.cos() * lon.cos()
    };
    assert!(similarity(18.) > similarity(-25.));
    assert!(similarity(-18.) > similarity(25.));
    for (constant, union, input) in [
        (false, true, "LINESTRING ZM(-90 0 0 0,60 30 100 100)"),
        (false, false, "LINESTRING ZM(60 30 100 100,-90 0 0 0)"),
        (true, false, "LINESTRING ZM(-90 0 0 50,60 30 100 50)"),
        (true, false, "LINESTRING ZM(60 30 100 50,-90 0 0 50)"),
    ] {
        let line = parse(input);
        let aggregate;
        let rows = if union {
            [&line, &detached, &marks]
        } else {
            // Keep the detached member in the line operand for Intersection.
            aggregate =
                crate::geometry::Shape::geometry_collection(vec![line, detached.clone()]).unwrap();
            [&filter, &marks, &aggregate]
        };
        let axes = CoordinateAxes::XYZM;
        let sources = SourceCatalog::collect(domain, rows.into_iter(), axes).unwrap();
        let mut work = GridWork::new("ordered source visit components", 1_000_000);
        let op = if union {
            OverlayOp::Union
        } else {
            OverlayOp::Intersection
        };
        let got = select(sources, (105., 2.), (0., 1.), axes, op, &context, &mut work).unwrap();
        let Reconstruction::Selected { shape, .. } = got else {
            panic!("{got:?}");
        };
        if union {
            assert!(
                super::super::spherical_relate(&shape.force_2d().unwrap(), &expected, frame)
                    .unwrap()
                    .is_equal_topo()
            );
        } else {
            assert!(matches!(shape, Shape::Point(_)), "{shape:?}");
        }
        let mut seen = 0;
        shape.any_point(|point| {
            if point.xy() == XY::new(0., 47.) {
                assert!((point.z().unwrap() - expected_z).abs() < 1e-8, "{point:?}");
                assert_eq!(point.m(), constant.then_some(50.));
                seen += 1;
            }
            false
        });
        assert!(seen > 0);
    }
}

#[test]
fn joint_authored_run_publishes_a_certified_meridian_return() {
    let frame = GeographicFrame::crs84();
    let domain = crate::geometry::TopologyDomain::Spherical(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |text| crate::io::parse_wkt(text).unwrap();
    let marks = parse("MULTIPOINT ZM((-30 45 20 50),(30 45 60 50),(0 48 0 50))");
    // An XY-only replica selects the returning site alone, without another
    // field vote or suppressing the obligation to draw the distant turn.
    let filter = parse("POINT(-30 45)");
    let explicit = parse("LINESTRING(-105 0,0 44,0 48,0 44,105 32)");
    let detached = parse("LINESTRING(0 -40,105 -40)");
    let expected = spherical_overlay(&[&explicit, &detached], OverlayOp::Union, false, &context)
        .unwrap()
        .normalize()
        .unwrap();
    let query = parse("MULTIPOINT((0 44),(0 46),(0 48))");
    let authors_only = parse("MULTIPOINT((-30 45),(30 45))");
    // The carrier has tan(lat)=cos(lon)/cos(30°). Both authored contacts
    // select row 44, but every visit to row 48 lies strictly between them.
    for (reverse, text) in [
        (
            false,
            "MULTILINESTRING ZM((-90 0 0 0,60 30 100 100),(0 -40 0 0,105 -40 0 0))",
        ),
        (
            true,
            "MULTILINESTRING ZM((105 -40 0 0,0 -40 0 0),(60 30 100 100,-90 0 0 0))",
        ),
    ] {
        let lines = parse(text);
        let mut operands = vec![&lines, &marks];
        if reverse {
            operands.push(&filter);
        }
        let sources =
            SourceCatalog::collect(domain, operands.into_iter(), CoordinateAxes::XYZM).unwrap();
        let mut work = GridWork::new("measured joint authored return", 1_000_000);
        let op = if reverse {
            OverlayOp::Intersection
        } else {
            OverlayOp::Union
        };
        let got = select(
            sources,
            (105., 4.),
            (0., 0.),
            CoordinateAxes::XYZM,
            op,
            &context,
            &mut work,
        )
        .unwrap();
        let Reconstruction::Selected { shape, .. } = got else {
            panic!("{got:?}");
        };
        if reverse {
            assert!(matches!(shape, Shape::Point(_)), "{shape:?}");
        }
        let mut found = 0;
        shape.any_point(|p| {
            if p.xy() == XY::new(0., 44.) {
                found += 1;
                assert!(
                    (p.z().unwrap() - (20. + 60. + 50.) / 3.).abs() < 1e-8,
                    "{p:?}"
                );
                assert_eq!(
                    p.m(),
                    None,
                    "an unqualified angular sample does not certify agreement"
                );
            }
            false
        });
        assert!(found > 0);
        if reverse {
            continue;
        }
        assert!(
            super::super::spherical_relate(&shape.force_2d().unwrap(), &expected, frame)
                .unwrap()
                .is_equal_topo()
        );
        let read =
            spherical_overlay(&[&shape, &query], OverlayOp::Intersection, false, &context).unwrap();
        for y in [44., 46., 48.] {
            assert!(read.any_point(|p| p.xy() == XY::new(0., y)), "{read:?}");
        }
        let sources = SourceCatalog::collect(
            domain,
            [&lines, &authors_only].into_iter(),
            CoordinateAxes::XY,
        )
        .unwrap();
        let mut unfixed = GridWork::new("joint return without a witnessed turn", 1_000_000);
        assert!(matches!(
            select(
                sources,
                (105., 4.),
                (0., 0.),
                CoordinateAxes::XY,
                OverlayOp::Union,
                &context,
                &mut unfixed
            )
            .unwrap(),
            Reconstruction::Unresolved
        ));
    }
}

#[test]
fn joint_authored_run_keeps_induced_visits_on_both_sides() {
    let frame = GeographicFrame::crs84();
    let domain = crate::geometry::TopologyDomain::Spherical(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |text| crate::io::parse_wkt(text).unwrap();
    let marks = parse("MULTIPOINT Z((-0.125 0 20),(0.375 0 60),(-1 0.125 100),(1 0.125 200))");
    for text in [
        "MULTILINESTRING Z((-2 0 0,2 0 100),(10 10 0,11 10 0))",
        "MULTILINESTRING Z((11 10 0,10 10 0),(2 0 100,-2 0 0))",
    ] {
        let lines = parse(text);
        let run = |work: &mut GridWork| {
            let sources =
                SourceCatalog::collect(domain, [&lines, &marks].into_iter(), CoordinateAxes::XYZ)
                    .unwrap();
            select(
                sources,
                (1., 1.),
                (0., 0.),
                CoordinateAxes::XYZ,
                OverlayOp::Intersection,
                &context,
                work,
            )
        };
        let mut funded = GridWork::new("joint authored run with adjacent visits", 1_000_000);
        let got = run(&mut funded).unwrap();
        let Reconstruction::Selected { shape, .. } = got else {
            panic!("{got:?}");
        };
        assert!(
            shape.any_point(|p| [p.x, p.y] == [0., 0.]
                && (p.z().unwrap() - (20. + 60. + 46.875) / 3.).abs() < 1e-8),
            "{shape:?}"
        );
        // The induced samples need not be at the cell centers. Remove the
        // independently authored vote and check the remaining line value
        // against its legal equatorial interval, on the correct side.
        for (x, point_z, interval) in [(-1., 100., 12.5..=37.5), (1., 200., 62.5..=87.5)] {
            assert!(
                shape.any_point(|p| p.xy() == XY::new(x, 0.)
                    && interval.contains(&(2. * p.z().unwrap() - point_z))),
                "{shape:?}"
            );
        }
        let mut short = GridWork::new(
            "joint authored run with adjacent visits",
            funded.limit - funded.remaining - 1,
        );
        assert!(matches!(
            run(&mut short).unwrap_err().kind(),
            ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn compact_and_joint_coalesced_authored_contacts_select_the_same_original_vote() {
    let frame = GeographicFrame::crs84();
    let domain = crate::geometry::TopologyDomain::Spherical(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |text| crate::io::parse_wkt(text).unwrap();
    let marks = parse("MULTIPOINT ZM((-0.125 0 20 50),(0.375 0 60 50))");
    for (text, line_z) in [
        ("LINESTRING ZM(-2 0 0 0,2 0 100 100)", 46.875),
        ("LINESTRING ZM(2 0 100 100,-2 0 0 0)", 46.875),
        (
            "MULTILINESTRING ZM((-2 0 0 0,2 0 100 100),(10 10 0 0,11 10 0 0))",
            46.875,
        ),
        (
            "MULTILINESTRING ZM((11 10 0 0,10 10 0 0),(2 0 100 100,-2 0 0 0))",
            46.875,
        ),
    ] {
        let lines = parse(text);
        let sources =
            SourceCatalog::collect(domain, [&lines, &marks].into_iter(), CoordinateAxes::XYZM)
                .unwrap();
        let mut work = GridWork::new("compact and joint retained contact", 1_000_000);
        let got = select(
            sources,
            (1., 1.),
            (0., 0.),
            CoordinateAxes::XYZM,
            OverlayOp::Intersection,
            &context,
            &mut work,
        )
        .unwrap();
        let Reconstruction::Selected {
            shape: Shape::Point(p),
            ..
        } = got
        else {
            panic!("{text}: {got:?}");
        };
        assert_eq!([p.x, p.y], [0., 0.]);
        assert!(
            (p.z().unwrap() - (20. + 60. + line_z) / 3.).abs() < 1e-8,
            "{p:?}"
        );
        assert_eq!(p.m(), None);
    }
}

#[test]
fn coalesced_interior_mark_has_one_visit_and_all_original_fields() {
    let frame = GeographicFrame::crs84();
    let domain = crate::geometry::TopologyDomain::Spherical(frame);
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let forward = parse("LINESTRING Z(0 0 0,2 0 0)");
    let reverse = parse("LINESTRING Z(2 0 0,0 0 0)");
    let a = parse("POINT Z(0.875 0.125 30)");
    let b = parse("POINT Z(1.125 -0.125 90)");
    for rows in [[&forward, &a, &b], [&b, &reverse, &a]] {
        let run = |work: &mut GridWork| {
            select(
                SourceCatalog::collect(domain, rows.into_iter(), CoordinateAxes::XYZ).unwrap(),
                (1.0, 1.0),
                (0.0, 0.0),
                CoordinateAxes::XYZ,
                OverlayOp::Intersection,
                &context,
                work,
            )
        };
        let mut low = GridWork::new("coalesced mark", 40);
        assert!(matches!(
            run(&mut low).unwrap_err().kind(),
            ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
        let mut funded = GridWork::new("coalesced mark", 100_000);
        let Reconstruction::Selected {
            shape: Shape::Point(point),
            witness: Some(0.5),
            conflicts: 0,
        } = run(&mut funded).unwrap()
        else {
            panic!("the common literal must require one interior visit");
        };
        assert_eq!([point.x, point.y, point.z().unwrap()], [1.0, 0.0, 40.0]);
    }
}

#[test]
fn distinct_interior_marks_select_both_original_fields_in_directed_order() {
    let domain = crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    for case in [
        (
            "LINESTRING Z(-3 0 0,3 0 0)",
            "LINESTRING Z(3 0 0,-3 0 0)",
            "MULTIPOINT Z((1.125 -0.125 90),(-1.125 0.125 30))",
            "MULTIPOINT Z((-1 0 15),(1 0 45))",
        ),
        (
            "LINESTRING Z(0 -3 0,0 3 0)",
            "LINESTRING Z(0 3 0,0 -3 0)",
            "MULTIPOINT Z((0.125 1.125 90),(-0.125 -1.125 30))",
            "MULTIPOINT Z((0 -1 15),(0 1 45))",
        ),
    ] {
        let [line, reversed, points, expected] = <[&str; 4]>::from(case).map(parse);
        for rows in [[&line, &points], [&points, &reversed]] {
            let run = |work: &mut GridWork| {
                select(
                    SourceCatalog::collect(domain, rows.into_iter(), CoordinateAxes::XYZ).unwrap(),
                    (1.0, 1.0),
                    (0.0, 0.0),
                    CoordinateAxes::XYZ,
                    OverlayOp::Intersection,
                    &context,
                    work,
                )
            };
            let mut low = GridWork::new("distinct marks", 40);
            assert!(matches!(
                run(&mut low).unwrap_err().kind(),
                ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
            ));
            let mut funded = GridWork::new("distinct marks", 100_000);
            let Reconstruction::Selected {
                shape,
                conflicts: 0,
                ..
            } = run(&mut funded).unwrap()
            else {
                panic!("expected both directed interior marks");
            };
            assert_eq!(shape.normalize().unwrap(), expected.normalize().unwrap());
        }
    }
}

#[test]
fn middle_link_repairs_a_foreign_contact_without_replacing_required_marks() {
    let domain = crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84());
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(domain, None);
    let line = crate::io::parse_wkt("LINESTRING(-60 0.26,60 0.26)").unwrap();
    let points = crate::io::parse_wkt("MULTIPOINT((-40 0),(0 0),(40 0))").unwrap();
    let grid = Lattice::new((1.0, 1.0), (0.0, 0.0)).unwrap();
    let mut work = GridWork::new("no foreign chord contact", 100_000);
    let carrier = Carrier::new(
        [
            Point::new_raw_xy(-60.0, 0.26),
            Point::new_raw_xy(60.0, 0.26),
        ],
        &mut work,
    )
    .unwrap()
    .unwrap();
    for longitude in [-40.0, 40.0] {
        assert!(matches!(
            carrier
                .visit(&grid, Point::new_raw_xy(longitude, 0.0), &mut work)
                .unwrap(),
            Visit::Witness(_)
        ));
    }
    super::super::grid_cells::assert_visit(
        &carrier
            .visit(&grid, Point::new_raw_xy(0.0, 0.0), &mut work)
            .unwrap(),
        &Visit::Excluded,
    );
    let expected = crate::io::parse_wkt("MULTIPOINT((-40 0),(40 0))")
        .unwrap()
        .normalize()
        .unwrap();
    for line in [
        &line,
        &crate::io::parse_wkt("LINESTRING(60 0.26,-60 0.26)").unwrap(),
    ] {
        for operands in [[line, &points], [&points, line]] {
            let sources =
                SourceCatalog::collect(domain, operands.into_iter(), CoordinateAxes::XY).unwrap();
            // Two mandatory visits must survive, but the interior equatorial
            // point cannot be selected. The optional north site is not a field donor.
            let Reconstruction::Selected {
                shape,
                conflicts: 1,
                ..
            } = select(
                sources,
                (1.0, 1.0),
                (0.0, 0.0),
                CoordinateAxes::XY,
                OverlayOp::Intersection,
                &context,
                &mut work,
            )
            .unwrap()
            else {
                panic!("expected source-supported middle-link repair");
            };
            assert_eq!(shape.normalize().unwrap(), expected);
        }
    }
}

#[test]
fn marked_middle_link_completes_after_every_fast_cell_is_excluded() {
    let frame = GeographicFrame::crs84();
    let domain = crate::geometry::TopologyDomain::Spherical(frame);
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(domain, None);
    let point = Point::new_raw_xy;
    let grid = Lattice::new((10., 1.), (0., 0.)).unwrap();
    let ends = [point(-89.5, 0.0225), point(89.5, 0.0225)];
    let mut evidence = GridWork::new("marked fast cells", 1_000_000);
    let carrier = Carrier::new(ends, &mut evidence).unwrap().unwrap();
    let conflict = point(70., 0.);
    for site in trial_sites(&grid, &carrier, conflict, &mut evidence)
        .unwrap()
        .into_iter()
        .flatten()
    {
        assert!(matches!(
            carrier.visit(&grid, site, &mut evidence).unwrap(),
            Visit::Excluded
        ));
    }
    assert!(matches!(
        carrier.visit(&grid, point(70., 1.), &mut evidence).unwrap(),
        Visit::Witness(_)
    ));
    let marks = crate::io::parse_wkt("MULTIPOINT((-80 0),(70 0),(80 0))").unwrap();
    let expected = crate::io::parse_wkt("MULTIPOINT((-80 0),(80 0))")
        .unwrap()
        .normalize()
        .unwrap();
    for line in [
        "LINESTRING(-89.5 0.0225,89.5 0.0225)",
        "LINESTRING(89.5 0.0225,-89.5 0.0225)",
    ] {
        let line = crate::io::parse_wkt(line).unwrap();
        let sources =
            SourceCatalog::collect(domain, [&line, &marks].into_iter(), CoordinateAxes::XY)
                .unwrap();
        let mut work = GridWork::new("complete marked interval", 1_000_000);
        let Reconstruction::Selected {
            shape,
            conflicts: 1,
            ..
        } = select(
            sources,
            (10., 1.),
            (0., 0.),
            CoordinateAxes::XY,
            OverlayOp::Intersection,
            &context,
            &mut work,
        )
        .unwrap()
        else {
            panic!(
                "original middle-link repair did not finish; used {} work",
                work.spent()
            );
        };
        assert_eq!(shape.normalize().unwrap(), expected);
    }
}

#[test]
fn contiguous_authored_events_share_a_marked_site_without_losing_roots() {
    let frame = GeographicFrame::crs84();
    let domain = crate::geometry::TopologyDomain::Spherical(frame);
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(domain, None);
    let parse = |text| crate::io::parse_wkt(text).unwrap();
    let line = parse("LINESTRING(-90 0,60 30)");
    let marks = parse("MULTIPOINT((-30 45),(30 45),(0 36),(0 42))");
    for authored in ["POINT(-30 45)", "POINT(30 45)"] {
        assert!(
            super::super::spherical_relate(&line, &parse(authored), frame)
                .unwrap()
                .is_intersects()
        );
    }
    let expected = parse("MULTIPOINT((0 36),(0 42),(0 48))");
    let witness = parse("LINESTRING(-105 0,0 36,0 42,0 48,105 30)");
    let run = |a: &Shape, b: &Shape, limit| {
        let sources =
            SourceCatalog::collect(domain, [a, b].into_iter(), CoordinateAxes::XY).unwrap();
        let mut work = GridWork::new("contiguous original events at one marked site", limit);
        select(
            sources,
            (105., 6.),
            (0., 0.),
            CoordinateAxes::XY,
            OverlayOp::Intersection,
            &context,
            &mut work,
        )
    };
    let Reconstruction::Selected { shape, .. } = run(&witness, &marks, 1_000_000).unwrap() else {
        panic!("the explicit path must re-enter")
    };
    assert_eq!(shape.normalize().unwrap(), expected.normalize().unwrap());
    for original in [line.clone(), parse("LINESTRING(60 30,-90 0)")] {
        let Reconstruction::Selected { shape, .. } = run(&original, &marks, 1_000_000).unwrap()
        else {
            panic!("the confined original anchor run must publish")
        };
        assert_eq!(shape.normalize().unwrap(), expected.normalize().unwrap());
    }
    assert!(matches!(
        run(&line, &marks, 25).unwrap_err().kind(),
        ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn coalesced_authored_contacts_select_one_original_line_vote() {
    let frame = GeographicFrame::crs84();
    let domain = crate::geometry::TopologyDomain::Spherical(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |text| crate::io::parse_wkt(text).unwrap();
    let a = parse("LINESTRING ZM(-90 0 0 0,60 30 100 100)");
    let b = parse("LINESTRING ZM(60 30 100 100,-90 0 0 0)");
    let angle = |lon: f64, lat: f64| (lon.to_radians().cos() * lat.to_radians().cos()).acos();
    let east = 100. * angle(120., 45.) / angle(150., 30.);
    // At x=0 reflection gives an exact distance tie. The canonical ray
    // comparator chooses negative Y (west). At x=5 east is closer.
    for (x, line_z) in [(0., 50.), (5., east)] {
        let text =
            format!("MULTIPOINT ZM((-30 45 20 50),(30 45 60 50),({x} 36 3 50),({x} 42 4 50))");
        let marks = crate::io::parse_wkt(&text).unwrap();
        for rows in [[&a, &marks], [&marks, &b]] {
            let sources =
                SourceCatalog::collect(domain, rows.into_iter(), CoordinateAxes::XYZM).unwrap();
            let mut work = GridWork::new("closest retained authored contact", 1_000_000);
            let got = select(
                sources,
                (105., 6.),
                (x, 0.),
                CoordinateAxes::XYZM,
                OverlayOp::Intersection,
                &context,
                &mut work,
            )
            .unwrap();
            let Reconstruction::Selected { shape, .. } = got else {
                panic!("{got:?} at {x}");
            };
            let mut vote = None;
            shape.any_point(|p| {
                if p.xy() == XY::new(x, 48.) {
                    vote = Some(p);
                    true
                } else {
                    false
                }
            });
            let p = vote.expect("coalesced authored point");
            assert!(
                (p.z().unwrap() - (20. + 60. + line_z) / 3.).abs() < 1e-8,
                "{p:?}"
            );
            assert_eq!(
                p.m(),
                None,
                "unqualified line clock cannot certify agreement"
            );
        }
    }
}

#[test]
fn equal_site_authored_anchors_with_an_intervening_cell_are_not_one_visit() {
    let frame = GeographicFrame::crs84();
    let domain = crate::geometry::TopologyDomain::Spherical(frame);
    let parse = |text| crate::io::parse_wkt(text).unwrap();
    let line = parse("LINESTRING(-90 0,60 30)");
    let marks = parse("MULTIPOINT((-30 45),(30 45))");
    let sources =
        SourceCatalog::collect(domain, [&line, &marks].into_iter(), CoordinateAxes::XY).unwrap();
    let grid = Lattice::in_frame(frame, (105., 4.), (0., 0.)).unwrap();
    let mut work = GridWork::new("disconnected same-site authored anchors", 1_000_000);
    let p = Point::new_raw_xy;
    let site = grid.snap(p(-30., 45.), &mut work).unwrap();
    assert_eq!(site, p(0., 44.));
    assert_eq!(grid.snap(p(30., 45.), &mut work).unwrap(), site);
    // The carrier has tan(lat) = cos(lon) / cos(30°), so its crest
    // between the two authored rays is strictly beyond the 46° cell wall.
    assert!(1.0 / 30_f64.to_radians().cos() > 46_f64.to_radians().tan());
    let carrier = Carrier::in_frame(frame, [p(-90., 0.), p(60., 30.)], &mut work)
        .unwrap()
        .unwrap();
    assert!(
        marked_original_anchors(
            &sources,
            &grid,
            &carrier,
            false,
            &[(site, 0.5)],
            &[site; 2],
            &mut work
        )
        .unwrap()
        .is_none()
    );
}

#[test]
fn fixed_original_mark_does_not_hide_a_later_induced_assignment() {
    const LIMIT: u64 = 1_000_000;

    let frame = GeographicFrame::crs84();
    let domain = crate::geometry::TopologyDomain::Spherical(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |text| crate::io::parse_wkt(text).unwrap();
    let line = parse("LINESTRING(-90 0,45 0.75)");
    let anchor = parse("POINT(-45 0.75)");
    let marks = parse("MULTIPOINT((-45 0.75),(0 0.9375),(0 1),(0 1.0625))");
    let expected = parse("MULTIPOINT((-50 0.75),(0 0.9375),(0 1),(0 1.0625))");
    let witness = parse("LINESTRING(-100 0,-50 0.75,0 0.9375,0 1,0 1.0625,50 0.75)");
    assert!(
        super::super::spherical_relate(&line, &anchor, frame)
            .unwrap()
            .is_intersects()
    );
    let run = |a: &Shape, b: &Shape, axes, op, budget| {
        let sources = SourceCatalog::collect(domain, [a, b].into_iter(), axes).unwrap();
        let mut work = GridWork::new(
            "same-column induced visits after a fixed original mark",
            budget,
        );
        select(
            sources,
            (50., 0.0625),
            (0., 0.),
            axes,
            op,
            &context,
            &mut work,
        )
    };
    let Reconstruction::Selected { shape, .. } = run(
        &witness,
        &marks,
        CoordinateAxes::XY,
        OverlayOp::Intersection,
        1_000_000,
    )
    .unwrap() else {
        panic!("literal drawing should read back");
    };
    assert_eq!(shape.normalize().unwrap(), expected.normalize().unwrap());
    let i = OverlayOp::Intersection;
    let u = OverlayOp::Union;
    let Reconstruction::Selected { shape, .. } =
        run(&line, &marks, CoordinateAxes::XY, i, LIMIT).unwrap()
    else {
        panic!("fixed original mark should not block a hosted interval");
    };
    assert_eq!(shape.normalize().unwrap(), expected.normalize().unwrap());
    let dot = |lon: f64| lon.to_radians().cos() * 0.75_f64.to_radians().cos();
    let anchor_m = 135. * dot(45.).acos() / dot(135.).acos();
    let mut previous = None;
    for text in [
        "LINESTRING M(-90 0 0,45 0.75 135)",
        "LINESTRING M(45 0.75 135,-90 0 0)",
    ] {
        let measured = parse(text);
        let Reconstruction::Selected { shape: drawn, .. } =
            run(&marks, &measured, CoordinateAxes::XYM, u, LIMIT).unwrap()
        else {
            panic!("anchored drawing must publish");
        };
        let Reconstruction::Selected { shape: read, .. } =
            run(&drawn, &marks, CoordinateAxes::XYM, i, LIMIT).unwrap()
        else {
            panic!("anchored line must re-enter");
        };
        let values = [(-50., 0.75), (0., 0.9375), (0., 1.), (0., 1.0625)].map(|(x, y)| {
            let mut value = None;
            read.any_point(|p| {
                if p.xy() == XY::new(x, y) {
                    value = p.m();
                    true
                } else {
                    false
                }
            });
            value.expect("retained original field")
        });
        assert!((values[0] - anchor_m).abs() < 1e-8, "{values:?}");
        assert!(
            values.array_windows::<2>().all(|[a, b]| a < b),
            "{values:?}"
        );
        if let Some(prior) = previous {
            assert!(
                values
                    .into_iter()
                    .zip(prior)
                    .all(|(a, b): (f64, f64)| (a - b).abs() < 1e-8)
            );
        }
        previous = Some(values);
    }
    assert!(matches!(
        run(&line, &marks, CoordinateAxes::XY, i, 25)
            .unwrap_err()
            .kind(),
        ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn required_spherical_marks_choose_a_joint_order_within_one_column() {
    const LIMIT: u64 = 1_000_000;

    let frame = GeographicFrame::crs84();
    let domain = crate::geometry::TopologyDomain::Spherical(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let line = parse("LINESTRING(-60 0.15,60 0.2)");
    let marks = parse("MULTIPOINT((0 0.30000000000000004),(0 0.325),(0 0.35000000000000003))");
    let witnessed = parse(
        "LINESTRING(-50 0.15000000000000002,0 0.30000000000000004,0 0.325,0 0.35000000000000003,50 0.2)",
    );
    let run = |a: &Shape, b: &Shape, axes, op, budget| {
        let sources = SourceCatalog::collect(domain, [a, b].into_iter(), axes).unwrap();
        let mut work = GridWork::new("joint source visits of same-column marks", budget);
        select(
            sources,
            (50., 0.025),
            (0., 0.),
            axes,
            op,
            &context,
            &mut work,
        )
    };
    let Reconstruction::Selected { shape, .. } = run(
        &witnessed,
        &marks,
        CoordinateAxes::XY,
        OverlayOp::Intersection,
        LIMIT,
    )
    .unwrap() else {
        panic!("monotone witnessed route must re-enter");
    };
    assert_eq!(shape.normalize().unwrap(), marks.normalize().unwrap());
    let i = OverlayOp::Intersection;
    let u = OverlayOp::Union;
    let Reconstruction::Selected { shape, .. } =
        run(&line, &marks, CoordinateAxes::XY, i, LIMIT).unwrap()
    else {
        panic!("joint exact assignment must retain every required site");
    };
    assert_eq!(shape.normalize().unwrap(), marks.normalize().unwrap());
    let mut observed: Option<[f64; 3]> = None;
    for source in [
        "LINESTRING M(-60 0.15 0,60 0.2 100)",
        "LINESTRING M(60 0.2 100,-60 0.15 0)",
    ] {
        let author = parse(source);
        let Reconstruction::Selected { shape: drawn, .. } =
            run(&marks, &author, CoordinateAxes::XYM, u, LIMIT).unwrap()
        else {
            panic!("measured assignment must publish");
        };
        let Reconstruction::Selected { shape, .. } =
            run(&drawn, &marks, CoordinateAxes::XYM, i, LIMIT).unwrap()
        else {
            panic!("chosen original measures must re-enter");
        };
        let measures = [0.300_000_000_000_000_04, 0.325, 0.350_000_000_000_000_03].map(|lat| {
            let mut measure = None;
            shape.any_point(|p| {
                if p.xy() == XY::new(0., lat) {
                    measure = p.m();
                    true
                } else {
                    false
                }
            });
            measure.expect("a selected original clock")
        });
        assert!(
            measures[0] < measures[1] && measures[1] < measures[2] && measures[2] < 55.,
            "{measures:?}"
        );
        if let Some(prior) = observed {
            assert!(
                prior
                    .into_iter()
                    .zip(measures)
                    .all(|(a, b)| (a - b).abs() < 1e-9),
                "{prior:?} != {measures:?}"
            );
        }
        observed = Some(measures);
    }
    assert!(matches!(
        run(&line, &marks, CoordinateAxes::XY, i, 25)
            .unwrap_err()
            .kind(),
        ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn ringless_marked_word_can_advance_within_a_grid_column() {
    const LIMIT: u64 = 1_000_000;

    let frame = GeographicFrame::crs84();
    let domain = crate::geometry::TopologyDomain::Spherical(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let line = parse("LINESTRING(-60 0.26,60 0.26)");
    let marks = parse("MULTIPOINT((-60 0.5),(0 0.5))");
    let witnessed = parse("LINESTRING(-60 0.25,-60 0.5,0 0.5,60 0.25)");
    let run = |a: &Shape, b: &Shape, axes, operation, budget| {
        let sources = SourceCatalog::collect(domain, [a, b].into_iter(), axes).unwrap();
        let mut work = GridWork::new("ordered same-column marks", budget);
        select(
            sources,
            (60., 0.25),
            (0., 0.),
            axes,
            operation,
            &context,
            &mut work,
        )
    };
    let i = OverlayOp::Intersection;
    let Reconstruction::Selected { shape, .. } =
        run(&witnessed, &marks, CoordinateAxes::XY, i, LIMIT).unwrap()
    else {
        panic!("published vertical link must re-enter");
    };
    assert_eq!(shape.normalize().unwrap(), marks.normalize().unwrap());
    let Reconstruction::Selected { shape, .. } =
        run(&line, &marks, CoordinateAxes::XY, i, LIMIT).unwrap()
    else {
        panic!("ordered vertical link should preserve both marks");
    };
    assert_eq!(shape.normalize().unwrap(), marks.normalize().unwrap());
    // The mark in the start column is a later source visit, not the stored
    // endpoint clock. The marked output must retain that clock on re-entry.
    let measured = parse("LINESTRING M(60 0.26 100,-60 0.26 0)");
    let Reconstruction::Selected { shape: drawn, .. } = run(
        &marks,
        &measured,
        CoordinateAxes::XYM,
        OverlayOp::Union,
        LIMIT,
    )
    .unwrap() else {
        panic!("reversed measured route should draw");
    };
    let Reconstruction::Selected { shape, .. } =
        run(&drawn, &marks, CoordinateAxes::XYM, i, LIMIT).unwrap()
    else {
        panic!("drawn marked route should re-enter");
    };
    assert!(shape.any_point(
        |p| p.xy() == XY::new(-60., 0.5) && p.m().is_some_and(|m| (10. ..26.).contains(&m))
    ));
    assert!(shape.any_point(
        |p| p.xy() == XY::new(0., 0.5) && p.m().is_some_and(|m| (24. ..76.).contains(&m))
    ));
    let mut work = GridWork::new("backtracking in one column", LIMIT);
    let p = Point::new_raw_xy;
    assert!(
        !ordered_marked_chain(
            frame,
            p(-60., 0.25),
            p(60., 0.25),
            &[(p(-60., 0.75), 0.1), (p(-60., 0.5), 0.2)],
            false,
            &mut work
        )
        .unwrap()
    );
    assert!(matches!(
        run(&line, &marks, CoordinateAxes::XY, i, 20)
            .unwrap_err()
            .kind(),
        ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn one_required_mark_survives_exact_ringless_continuation() {
    const LIMIT: u64 = 1_000_000;

    let frame = GeographicFrame::crs84();
    let domain = crate::geometry::TopologyDomain::Spherical(frame);
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(domain, None);
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let line = parse("LINESTRING(-60 0.26,60 0.26)");
    let marks = parse("MULTIPOINT((-40 0),(0 0))");
    let witnessed = parse("LINESTRING(-60 0,-40 0,0 1,60 0)");
    let run = |items: [&Shape; 2], operation, limit| {
        let sources =
            SourceCatalog::collect(domain, items.into_iter(), CoordinateAxes::XY).unwrap();
        let mut work = GridWork::new("one required station", limit);
        select(
            sources,
            (1., 1.),
            (0., 0.),
            CoordinateAxes::XY,
            operation,
            &context,
            &mut work,
        )
    };
    let i = OverlayOp::Intersection;
    let Reconstruction::Selected { shape, .. } = run([&witnessed, &marks], i, LIMIT).unwrap()
    else {
        panic!("source-backed witness must read back");
    };
    let Shape::Point(point) = shape else {
        panic!("{shape:?}")
    };
    assert_eq!([point.x, point.y], [-40., 0.]);
    // The centre chord would falsely pick up (0,0). The same source
    // visits its row-one cell, strictly beyond the required (-40,0) mark.
    let reverse = parse("LINESTRING(60 0.26,-60 0.26)");
    let expected = parse("POINT(-40 0)");
    for items in [[&line, &marks], [&marks, &reverse]] {
        let Reconstruction::Selected {
            shape,
            conflicts: 1,
            ..
        } = run(items, i, LIMIT).unwrap()
        else {
            panic!("the required station survives its child's retry");
        };
        assert_eq!(shape, expected);
    }
    let Reconstruction::Selected {
        shape: Shape::GeometryCollection(parts),
        ..
    } = run([&line, &marks], OverlayOp::Union, LIMIT).unwrap()
    else {
        panic!("the repaired line and its detached point must both survive");
    };
    let mut drawable = parts
        .iter()
        .filter(|part| matches!(part, Shape::LineString(_)));
    let drawn = drawable.next().expect("one surviving line");
    assert!(drawable.next().is_none());
    let Reconstruction::Selected { shape, .. } = run([drawn, &marks], i, LIMIT).unwrap() else {
        panic!("the published line must re-enter");
    };
    assert_eq!(shape, expected);
    assert!(matches!(
        run([&line, &marks], i, 20).unwrap_err().kind(),
        ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[test]
fn held_radian_frame_routes_an_ordinary_native_arc() {
    use crate::geographic::{AngularFactor, GeographicAxisOrientation};
    use crate::geometry::TopologyDomain;
    let radians = AngularFactor::try_new("radian", 1.).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        radians,
        radians,
        0.27,
        GeographicAxisOrientation::from_axis_directions(false, false),
    )
    .unwrap();
    assert!(!super::super::grid_cells::native_window_axes(frame));
    assert!(Lattice::in_frame(frame, (0.125, 0.125), (0., 0.)).is_some());
    let domain = TopologyDomain::Spherical(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let expected = parse("LINESTRING ZM(-0.5 0 0 7,0.5 0 100 7)");
    let point = parse("POINT ZM(0 0 30 7)");
    let run = |line: &Shape, size, limit| {
        let sources =
            SourceCatalog::collect(domain, [line].into_iter(), CoordinateAxes::XYZM).unwrap();
        let mut work = GridWork::new("ordinary held angular word", limit);
        select(
            sources,
            size,
            (0., 0.),
            CoordinateAxes::XYZM,
            OverlayOp::Union,
            &context,
            &mut work,
        )
    };
    for raw in [
        "LINESTRING ZM(-0.54 0 0 7,0.54 0 100 7)",
        "LINESTRING ZM(0.54 0 100 7,-0.54 0 0 7)",
    ] {
        let line = parse(raw);
        let result = run(&line, (0.125, 0.125), 1_000_000).unwrap();
        assert!(matches!(
            run(&line, (0.125, 0.125), 1).unwrap_err().kind(),
            ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
        let Reconstruction::Selected { shape, .. } = result else {
            panic!("{result:?}");
        };
        assert_eq!(shape.normalize().unwrap(), expected.normalize().unwrap());
        let read =
            spherical_overlay(&[&shape, &point], OverlayOp::Intersection, false, &context).unwrap();
        let Shape::Point(p) = read else {
            panic!("{read:?}");
        };
        assert_eq!([p.x, p.y], [0., 0.]);
        assert!((p.z().unwrap() - 40.).abs() < 1e-8);
        assert_eq!(p.m(), Some(7.));
    }
    // The authored point's clock belongs to native x=0.0625, not its
    // owned half-tie image at x=0.125. The detached point is on another row.
    let on = parse("POINT ZM(0.0625 0 30 7)");
    let off = parse("POINT ZM(0.0625 0.25 90 7)");
    for raw in [
        "LINESTRING ZM(-0.625 0 0 7,0.625 0 100 7)",
        "LINESTRING ZM(0.625 0 100 7,-0.625 0 0 7)",
    ] {
        let line = parse(raw);
        for (points, op, expected) in [
            (
                [&line, &on],
                OverlayOp::Intersection,
                "POINT ZM(0.125 0 42.5 7)",
            ),
            (
                [&line, &off],
                OverlayOp::Union,
                "GEOMETRYCOLLECTION ZM(POINT ZM(0.125 0.25 90 7),LINESTRING ZM(-0.625 0 0 7,0.625 0 100 7))",
            ),
        ] {
            let sources =
                SourceCatalog::collect(domain, points.into_iter(), CoordinateAxes::XYZM).unwrap();
            let mut work = GridWork::new("held angular authored points", 1_000_000);
            let result = select(
                sources,
                (0.125, 0.125),
                (0., 0.),
                CoordinateAxes::XYZM,
                op,
                &context,
                &mut work,
            )
            .unwrap();
            let Reconstruction::Selected { shape, .. } = result else {
                panic!("{result:?}");
            };
            let expected = parse(expected);
            if let (Shape::Point(p), Shape::Point(q)) = (&shape, &expected) {
                assert_eq!([p.x, p.y], [q.x, q.y]);
                assert!((p.z().unwrap() - q.z().unwrap()).abs() < 1e-8);
                assert_eq!(p.m(), q.m());
            } else {
                assert_eq!(shape.normalize().unwrap(), expected.normalize().unwrap());
            }
        }
    }
    let wrapped = parse("LINESTRING ZM(-2.9 0 0 7,2.9 0 100 7)");
    assert!(matches!(
        run(&wrapped, (0.125, 0.125), 1_000_000).unwrap(),
        Reconstruction::Unresolved
    ));
}

#[test]
fn held_radian_joint_word_keeps_stored_vertices_and_original_crossing_clocks() {
    use crate::geographic::{AngularFactor, GeographicAxisOrientation};
    use crate::geometry::TopologyDomain;
    let radians = AngularFactor::try_new("radian", 1.).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        radians,
        radians,
        0.27,
        GeographicAxisOrientation::from_axis_directions(false, false),
    )
    .unwrap();
    let domain = TopologyDomain::Spherical(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let run = |inputs: &[&Shape], op, limit| {
        let sources =
            SourceCatalog::collect(domain, inputs.iter().copied(), CoordinateAxes::XYZM).unwrap();
        let mut work = GridWork::new("held angular joint word", limit);
        select(
            sources,
            (0.125, 0.125),
            (0., 0.),
            CoordinateAxes::XYZM,
            op,
            &context,
            &mut work,
        )
    };
    let select_shape = |inputs: &[&Shape], op| {
        let result = run(inputs, op, 1_000_000).unwrap();
        let Reconstruction::Selected { shape, .. } = result else {
            panic!("{op:?}: {result:?}");
        };
        shape
    };
    let line = parse("LINESTRING ZM(-0.625 0 0 7,0.625 0 100 7)");
    assert_eq!(
        select_shape(&[&line], OverlayOp::Union)
            .normalize()
            .unwrap(),
        line.normalize().unwrap()
    );
    let polyline = parse("LINESTRING ZM(-0.625 0 0 7,0.12 0 83 9,0.625 0 100 11)");
    let reversed = parse("LINESTRING ZM(0.625 0 100 11,0.12 0 83 9,-0.625 0 0 7)");
    let expected = parse("LINESTRING ZM(-0.625 0 0 7,0.125 0 83 9,0.625 0 100 11)");
    for input in [&polyline, &reversed] {
        let actual = select_shape(&[input], OverlayOp::Union);
        assert_eq!(actual.normalize().unwrap(), expected.normalize().unwrap());
        let filter = parse("POINT(0.125 0)");
        let readback = spherical_overlay(
            &[&actual, &filter],
            OverlayOp::Intersection,
            false,
            &context,
        )
        .unwrap();
        let Shape::Point(p) = readback else {
            panic!("{readback:?}");
        };
        assert_eq!((p.z(), p.m()), (Some(83.), Some(9.)));
    }
    let crossing = parse("LINESTRING ZM(0.2 -0.5 40 7,0.2 0.5 40 7)");
    let backwards = parse("LINESTRING ZM(0.2 0.5 40 7,0.2 -0.5 40 7)");
    for inputs in [[&line, &crossing], [&backwards, &line]] {
        let actual = select_shape(&inputs, OverlayOp::Intersection);
        let Shape::Point(p) = actual else {
            panic!("{actual:?}");
        };
        assert_eq!([p.x, p.y], [0.25, 0.]);
        assert!((p.z().unwrap() - 53.).abs() < 1e-8 && p.m() == Some(7.));
    }
    let disjoint = parse("LINESTRING ZM(1.01 -0.5 40 7,1.01 0.5 40 7)");
    let actual = select_shape(&[&line, &disjoint], OverlayOp::Union);
    let expected =
        parse("MULTILINESTRING ZM((-0.625 0 0 7,0.625 0 100 7),(1 -0.5 40 7,1 0.5 40 7))");
    assert_eq!(actual.normalize().unwrap(), expected.normalize().unwrap());
    assert!(matches!(
        run(&[&line, &crossing], OverlayOp::Intersection, 1)
            .unwrap_err()
            .kind(),
        ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
}

#[rstest::rstest]
#[case::forward("LINESTRING ZM(-0.9 0.5 0 7,0.9 0.5 100 7)")]
#[case::reversed("LINESTRING ZM(0.9 0.5 100 7,-0.9 0.5 0 7)")]
fn held_marked_fold_reuses_one_original_vote_across_both_visits(#[case] raw: &str) {
    use crate::geographic::{AngularFactor, GeographicAxisOrientation};
    use crate::geometry::TopologyDomain;
    let radians = AngularFactor::try_new("radian", 1.).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        radians,
        radians,
        0.27,
        GeographicAxisOrientation::from_axis_directions(false, false),
    )
    .unwrap();
    let domain = TopologyDomain::Spherical(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let marks = parse("MULTIPOINT ZM((0 0.625 20 7),(0 0.75 30 7))");
    let expected = parse("LINESTRING(0 0.5,0 0.75)");
    // Native x increases physically westward. The first physical
    // west-to-east component enters row .625 on the positive-x side,
    // at the owned lower wall y=.5625. A stored Point at x=0 instead
    // lies away from the original crest and is not an arc contact.
    let [x, y] = [0.9_f64, 0.5_f64];
    let crest = (y.tan() / x.cos()).atan();
    assert!((0.6875..0.8125).contains(&crest));
    let wall = 0.5625_f64;
    let entry = (wall.tan() * x.cos() / y.tan()).acos();
    let angle = |dx: f64, lat: f64| (dx.cos() * y.cos() * lat.cos() + y.sin() * lat.sin()).acos();
    let fraction = 1. - angle(x - entry, wall) / angle(2. * x, y);
    let expected_z = f64::midpoint(20., 100. * fraction);
    let line = parse(raw);
    let original_contact = super::super::spherical_relate(&line, &marks, frame).unwrap();
    assert!(!original_contact.is_intersects());
    let sources =
        SourceCatalog::collect(domain, [&line, &marks].into_iter(), CoordinateAxes::XYZM).unwrap();
    let mut work = GridWork::new("original measured marked fold", 1_000_000);
    let actual = select(
        sources,
        (2., 0.125),
        (0., 0.),
        CoordinateAxes::XYZM,
        OverlayOp::Union,
        &context,
        &mut work,
    )
    .unwrap();
    let Reconstruction::Selected { shape, .. } = actual else {
        panic!("{actual:?}");
    };
    assert!(
        super::super::spherical_relate(&shape.force_2d().unwrap(), &expected, frame)
            .unwrap()
            .is_equal_topo()
    );
    let filter = parse("POINT(0 0.625)");
    let read =
        spherical_overlay(&[&shape, &filter], OverlayOp::Intersection, false, &context).unwrap();
    let Shape::Point(p) = read else {
        panic!("{read:?}");
    };
    assert!(
        (p.z().unwrap() - expected_z).abs() < 1e-8 && p.m() == Some(7.),
        "{p:?}, expected Z={expected_z}"
    );
}

#[test]
fn held_radian_equal_pins_retire_only_a_confined_source() {
    use crate::geographic::{AngularFactor, GeographicAxisOrientation};
    use crate::geometry::TopologyDomain;
    let radians = AngularFactor::try_new("radian", 1.).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        radians,
        radians,
        0.27,
        GeographicAxisOrientation::from_axis_directions(false, false),
    )
    .unwrap();
    let domain = TopologyDomain::Spherical(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let run = |line: &Shape, size, limit| {
        let sources =
            SourceCatalog::collect(domain, [line].into_iter(), CoordinateAxes::XYZM).unwrap();
        let mut work = GridWork::new("held equal pins", limit);
        select(
            sources,
            size,
            (0., 0.),
            CoordinateAxes::XYZM,
            OverlayOp::Union,
            &context,
            &mut work,
        )
    };
    // Latitude of the open minor arc peaks at native longitude zero.
    // Its crest lies outside the fine grid's base row but inside the
    // coarse base row. Both grids have exactly one source-owned column.
    let crest = (0.061_f64.tan() / 0.9_f64.cos()).atan();
    assert!((0.0625..0.125).contains(&crest));
    let exact = parse("LINESTRING(0 0,0 0.125)");
    let point = parse("POINT ZM(0 0.125 30 7)");
    for raw in [
        "LINESTRING ZM(-0.9 0.061 0 7,0.9 0.061 100 7)",
        "LINESTRING ZM(0.9 0.061 100 7,-0.9 0.061 0 7)",
    ] {
        let line = parse(raw);
        let folded = run(&line, (2., 0.125), 1_000_000).unwrap();
        let Reconstruction::Selected { shape, .. } = folded else {
            panic!("{folded:?}");
        };
        assert!(
            super::super::spherical_relate(&shape.force_2d().unwrap(), &exact, frame)
                .unwrap()
                .is_equal_topo()
        );
        let readback =
            spherical_overlay(&[&shape, &point], OverlayOp::Intersection, false, &context).unwrap();
        let Shape::Point(p) = readback else {
            panic!("{readback:?}");
        };
        assert!(
            (p.z().unwrap() - 40.).abs() < 1e-8 && p.m() == Some(7.),
            "{p:?}"
        );
        if raw.starts_with("LINESTRING ZM(-") {
            let confined = run(&line, (2., 0.25), 1_000_000).unwrap();
            assert!(matches!(confined, Reconstruction::Selected { shape, .. } if shape.is_empty()));
        }
        assert!(matches!(
            run(&line, (4., 0.125), 1_000_000).unwrap(),
            Reconstruction::Unresolved
        ));
        assert!(matches!(
            run(&line, (2., 0.125), 1).unwrap_err().kind(),
            ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn held_radian_oblique_walls_distinguish_original_crest_from_drawn_chord() {
    use crate::geographic::{AngularFactor, GeographicAxisOrientation};
    use crate::geometry::TopologyDomain;
    let radians = AngularFactor::try_new("radian", 1.).unwrap();
    let frame = GeographicFrame::try_new_with_orientation(
        radians,
        radians,
        0.27,
        GeographicAxisOrientation::from_axis_directions(false, false),
    )
    .unwrap();
    let domain = TopologyDomain::Spherical(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let shape = parse("LINESTRING ZM(-1.1 0.061 0 7,1.1 0.061 100 7)");
    let detached = parse("POINT ZM(0 0 90 7)");
    let size = (0.125, 0.125);
    // tan(latitude) = tan(0.061) cos(longitude) / cos(1.1)
    // throughout the minor arc. The complete central column is in the
    // upper row; the direct snapped equator would instead hit (0,0).
    let latitude = |x: f64| (0.061_f64.tan() * x.cos() / 1.1_f64.cos()).atan();
    assert!(latitude(0.0625) > 0.0625 && latitude(0.) < 0.1875);
    let direct = parse("LINESTRING(-1.125 0,1.125 0)");
    let chord_hit = spherical_overlay(
        &[&direct, &detached],
        OverlayOp::Intersection,
        false,
        &context,
    )
    .unwrap();
    assert!(matches!(chord_hit, Shape::Point(_)));
    let marks = parse("MULTIPOINT ZM((0 0 90 7),(0 0.125 30 7))");
    let run = |op, limit| {
        let sources =
            SourceCatalog::collect(domain, [&shape, &marks].into_iter(), CoordinateAxes::XYZM)
                .unwrap();
        let mut work = GridWork::new("held oblique marked operation", limit);
        select(
            sources,
            size,
            (0., 0.),
            CoordinateAxes::XYZM,
            op,
            &context,
            &mut work,
        )
    };
    assert!(matches!(
        run(OverlayOp::Intersection, 1).unwrap_err().kind(),
        ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
    ));
    let result = run(OverlayOp::Union, 1_000_000).unwrap();
    let Reconstruction::Selected { shape: union, .. } = result else {
        panic!("{result:?}");
    };
    // Half-away ties leave both longitude walls open in this central
    // slot. The symmetric original arc's retained interior probe is its
    // arclength midpoint (Z50), independently of the snapped chord.
    assert!(
        union.any_point(|p| p.xy() == XY::new(0., 0.125)
            && p.z().is_some_and(|z| (z - 40.).abs() < 1e-8)
            && p.m() == Some(7.)),
        "{union:?}"
    );
    assert!(union.any_point(|p| [p.x, p.y] == [0., 0.] && p.z() == Some(90.) && p.m() == Some(7.)));
    let expected = parse("GEOMETRYCOLLECTION(POINT(0 0),LINESTRING(-1.125 0,0 0.125,1.125 0))");
    let support_difference = spherical_overlay(
        &[&union, &expected],
        OverlayOp::SymmetricDifference,
        false,
        &context,
    )
    .unwrap();
    assert!(support_difference.is_empty(), "{support_difference:?}");
}

#[test]
fn single_antipodal_word_requires_complete_original_interval_coverage() {
    const LIMIT: u64 = 1_000_000;

    let frame = GeographicFrame::crs84();
    let domain = crate::geometry::TopologyDomain::Spherical(frame);
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(domain, None);
    let run = |line, dx, budget| {
        let line = crate::io::parse_wkt(line).unwrap();
        let sources =
            SourceCatalog::collect(domain, [&line].into_iter(), CoordinateAxes::XY).unwrap();
        let mut work = GridWork::new("whole antipodal line interval", budget);
        select(
            sources,
            (dx, 1.),
            (10., 0.),
            CoordinateAxes::XY,
            OverlayOp::Union,
            &context,
            &mut work,
        )
    };
    // Both source directions use only the antipodal endpoint literals. A
    // half-away tie at the left endpoint still has one compulsory image.
    let negative = "LINESTRING(-80.25 0.1,-79.75 0.1)";
    let tie = "LINESTRING(-79.75 0.1,-80 0.1)";
    let equator = "LINESTRING(-80.25 0,-79.75 0)";
    for line in [
        negative,
        tie,
        equator,
        "LINESTRING(-79.75 0,-80.25 0)",
        "LINESTRING(-79.75 0,-80 0)",
    ] {
        assert!(matches!(
            run(line, 180., LIMIT).unwrap(),
            Reconstruction::Incompatible
        ));
    }
    for line in [negative, equator] {
        assert!(matches!(
            run(line, 180., 10).unwrap_err().kind(),
            ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
    let middle = crate::io::parse_wkt("POINT(-80 0)").unwrap();
    let expected = crate::io::parse_wkt("LINESTRING(-170 0,-80 0,10 0)")
        .unwrap()
        .normalize()
        .unwrap();
    // Exercise the exact factory independently of the cheap midpoint
    // proposal used by the operation's three-site positive below. At the
    // latitude tie, zero belongs to the lower half-away affine row only.
    let mut work = GridWork::new("equatorial inverse row", LIMIT);
    let grid = Lattice::new((90., 1.), (10., 0.5)).unwrap();
    let carrier = Carrier::in_frame(
        frame,
        [
            Point::new_raw_xy(-125.25, 0.),
            Point::new_raw_xy(-34.75, 0.),
        ],
        &mut work,
    )
    .unwrap()
    .unwrap();
    let span = [0., 1.].map(VisitLimit::Probe);
    let Visit::Exact(station) = carrier
        .exact_interior_visit(&grid, Point::new_raw_xy(-80., -0.5), span, &mut work)
        .unwrap()
    else {
        panic!("the owned row has a strict original visit");
    };
    assert!((0. ..1.).contains(&station.fraction));
    assert!(matches!(
        carrier
            .exact_interior_visit(&grid, Point::new_raw_xy(-80., 0.5), span, &mut work)
            .unwrap(),
        Visit::Excluded
    ));
    for line in [
        "LINESTRING(-125.25 0.1,-34.75 0.1)",
        "LINESTRING(-125.25 0,-34.75 0)",
        "LINESTRING(-34.75 0,-125.25 0)",
    ] {
        let Reconstruction::Selected { shape, .. } = run(line, 90., LIMIT).unwrap() else {
            panic!("the original arc visits the middle column");
        };
        assert_eq!(shape.normalize().unwrap(), expected);
        let sources =
            SourceCatalog::collect(domain, [&shape, &middle].into_iter(), CoordinateAxes::XY)
                .unwrap();
        let mut work = GridWork::new("read the retained third site", LIMIT);
        let Reconstruction::Selected {
            shape: selected, ..
        } = select(
            sources,
            (90., 1.),
            (10., 0.),
            CoordinateAxes::XY,
            OverlayOp::Intersection,
            &context,
            &mut work,
        )
        .unwrap()
        else {
            panic!("selected ordinary site must re-enter");
        };
        assert_eq!(selected, middle);
    }
}

#[test]
fn compact_pole_incompatibility_is_not_an_empty_result_or_work_limit() {
    let domain = crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84());
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(domain, None);
    let line = crate::io::parse_wkt("LINESTRING(60 10,120 10)").unwrap();
    let pole = Shape::Point(Point::new_raw_xy(0.0, 90.0));
    let sources =
        SourceCatalog::collect(domain, [&line, &pole].into_iter(), CoordinateAxes::XY).unwrap();
    let mut work = GridWork::new("two-site pole", 1000);
    assert!(matches!(
        select(
            sources,
            (180.0, 10.0),
            (0.0, 0.0),
            CoordinateAxes::XY,
            OverlayOp::Intersection,
            &context,
            &mut work
        )
        .unwrap(),
        Reconstruction::Incompatible
    ));
}

#[test]
fn certified_empty_intersection_is_a_finished_result() {
    let domain = crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84());
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(domain, None);
    let line = crate::io::parse_wkt("LINESTRING(-60 0.4,60 0.4)").unwrap();
    let point = Shape::Point(Point::new_raw_xy(0.0, 0.0));
    let sources =
        SourceCatalog::collect(domain, [&line, &point].into_iter(), CoordinateAxes::XY).unwrap();
    let mut work = GridWork::new("empty intersection", 1_000_000);
    let outcome = select(
        sources,
        (1.0, 1.0),
        (0.0, 0.0),
        CoordinateAxes::XY,
        OverlayOp::Intersection,
        &context,
        &mut work,
    )
    .unwrap();
    let Reconstruction::Selected {
        shape,
        witness: Some(_),
        conflicts: 1,
    } = outcome
    else {
        panic!("expected certified empty selection, got {outcome:?}");
    };
    assert!(shape.is_empty());
}

#[test]
fn indexed_crossing_publishes_the_original_field_clocks_under_reversal() {
    use crate::geometry::TopologyDomain;
    let frame = GeographicFrame::crs84();
    let domain = TopologyDomain::Spherical(frame);
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    // The shared M policy must retain either sole donor; it must not
    // average the two disagreeing measures when both donors are present.
    for (a, b, expected) in [
        (
            [
                "LINESTRING M(-60 0.4 0,60 0.4 120)",
                "LINESTRING M(60 0.4 120,-60 0.4 0)",
            ],
            ["LINESTRING(-0.6 -5,0.6 5)", "LINESTRING(0.6 5,-0.6 -5)"],
            Some(60.0..61.0),
        ),
        (
            ["LINESTRING(-60 0.4,60 0.4)", "LINESTRING(60 0.4,-60 0.4)"],
            [
                "LINESTRING M(-0.6 -5 100,0.6 5 200)",
                "LINESTRING M(0.6 5 200,-0.6 -5 100)",
            ],
            Some(157.0..159.0),
        ),
        (
            [
                "LINESTRING M(-60 0.4 0,60 0.4 120)",
                "LINESTRING M(60 0.4 120,-60 0.4 0)",
            ],
            [
                "LINESTRING M(-0.6 -5 100,0.6 5 200)",
                "LINESTRING M(0.6 5 200,-0.6 -5 100)",
            ],
            None,
        ),
    ] {
        for [a, b] in [[a[0], b[0]], [b[1], a[1]]] {
            let [a, b] = [a, b].map(|text| crate::io::parse_wkt(text).unwrap());
            let sources = || {
                SourceCatalog::collect(domain, [&a, &b].into_iter(), CoordinateAxes::XYM).unwrap()
            };
            let Shape::Point(original) = OriginalCells::build(sources())
                .unwrap()
                .overlay(
                    OverlayOp::Intersection,
                    CoordinateAxes::XYM,
                    false,
                    &context,
                )
                .unwrap()
            else {
                panic!("expected one original event");
            };
            assert!((original.y - 0.8).abs() < 0.01);
            let mut work = GridWork::new("two-edge crossing", 1_000_000);
            let result = select(
                sources(),
                (1.0, 1.0),
                (0.0, 0.0),
                CoordinateAxes::XYM,
                OverlayOp::Intersection,
                &context,
                &mut work,
            )
            .unwrap();
            let Reconstruction::Selected {
                shape: Shape::Point(routed),
                ..
            } = result
            else {
                panic!("expected one qualified grid crossing, got {result:?}");
            };
            assert_eq!([routed.x, routed.y], [0.0, 1.0]);
            if let Some(range) = &expected {
                let measured = routed.m().expect("sole routed source measure");
                assert!(range.contains(&measured), "unexpected measure {measured}");
                assert!(
                    (measured - original.m().expect("sole original source measure")).abs() < 1e-7
                );
            } else {
                assert!(original.m().is_none());
                assert!(routed.m().is_none());
            }
        }
    }
}

#[test]
fn two_visits_do_not_make_the_same_crossing_cell_and_only_proved_axes_own_the_wall() {
    use crate::geometry::TopologyDomain;
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    let grid = Lattice::new((1.0, 1.0), (-1.0, 0.0)).unwrap();
    let a = crate::io::parse_wkt("LINESTRING(-5 0,7 0)").unwrap();
    let b = crate::io::parse_wkt("LINESTRING(1.37500095367431640625 -1,1.62500095367431640625 1)")
        .unwrap();
    let sources = SourceCatalog::collect(domain, [&a, &b].into_iter(), CoordinateAxes::XY).unwrap();
    let mut work = GridWork::new("crossing cell", 1_000_000);
    let original = OriginalEvents::build_with_work(&sources, &mut work).unwrap();
    let id = strict_crossing(&original, &mut work).unwrap().unwrap();
    let wrong = Point::new_raw_xy(1.0, 0.0);
    for edge in sources.edges() {
        let carrier = Carrier::new(edge, &mut work).unwrap().unwrap();
        assert!(matches!(
            carrier.visit(&grid, wrong, &mut work).unwrap(),
            Visit::Witness(_)
        ));
    }
    let lift = [1.375_000_953_674_316_4, 1.625_000_953_674_316_4];
    assert_eq!(
        grid.event_cell(
            original.predicates(),
            original.direction(id),
            lift,
            wrong,
            &mut work
        )
        .unwrap(),
        EventCell::Excluded
    );
    assert_eq!(
        grid.event_cell(
            original.predicates(),
            original.direction(id),
            lift,
            Point::new_raw_xy(2.0, 0.0),
            &mut work
        )
        .unwrap(),
        EventCell::Certified
    );
    assert!(
        grid.axis_crossing_site(
            original.predicates(),
            original.direction(id),
            sources.edges(),
            &mut work
        )
        .unwrap()
        .is_none()
    );
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    for [a, b] in [
        [
            "LINESTRING ZM(-5 0 0 7,7 0 120 7)",
            "LINESTRING ZM(1.5 -1 10 7,1.5 1 10 7)",
        ],
        [
            "LINESTRING ZM(7 0 120 7,-5 0 0 7)",
            "LINESTRING ZM(1.5 1 10 7,1.5 -1 10 7)",
        ],
    ] {
        let [a, b] = [a, b].map(|text| crate::io::parse_wkt(text).unwrap());
        let run = |work: &mut GridWork| {
            select(
                SourceCatalog::collect(domain, [&a, &b].into_iter(), CoordinateAxes::XYZM).unwrap(),
                (1., 1.),
                (-1., 0.),
                CoordinateAxes::XYZM,
                OverlayOp::Intersection,
                &context,
                work,
            )
        };
        let mut work = GridWork::new("axis crossing cell", 1_000_000);
        let outcome = run(&mut work).unwrap();
        let Reconstruction::Selected {
            shape: Shape::Point(p),
            ..
        } = outcome
        else {
            panic!("{outcome:?}");
        };
        assert_eq!([p.x, p.y], [2., 0.]);
        // Z65 at original x=1.5, not Z70 at the published x=2.
        assert!((p.z().unwrap() - 37.5).abs() < 1e-8, "{p:?}");
        assert_eq!(p.m(), Some(7.));
        let mut tiny = GridWork::new("crossing cell", 2);
        assert!(matches!(
            run(&mut tiny).unwrap_err().kind(),
            ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn geographic_crossing_refuses_during_source_settlement_and_finishes_when_funded() {
    use crate::geometry::TopologyDomain;
    let domain = TopologyDomain::Spherical(GeographicFrame::crs84());
    let context = SourceArcContext::<crate::crs::GeodesicMetric>::new(domain, None);
    let a = crate::io::parse_wkt("LINESTRING(-60 0.4,60 0.4)").unwrap();
    let b = crate::io::parse_wkt("LINESTRING(-0.6 -5,0.6 5)").unwrap();
    let sources =
        || SourceCatalog::collect(domain, [&a, &b].into_iter(), CoordinateAxes::XY).unwrap();
    // Calibrate against the work actually spent up to source settlement, then
    // make the same operation one tick short before any route is attempted.
    let sources_for_prefix = sources();
    let mut prefix = GridWork::new("crossing source events", 1_000_000);
    for edge in sources_for_prefix.edges() {
        assert!(Carrier::new(edge, &mut prefix).unwrap().is_some());
    }
    let after_carriers = prefix.remaining;
    let events = OriginalEvents::build_with_work(&sources_for_prefix, &mut prefix).unwrap();
    assert!(
        strict_crossing(&events, &mut crate::work::Unmetered)
            .unwrap()
            .is_some()
    );
    let settlement_ticks = after_carriers - prefix.remaining;
    assert!(settlement_ticks > 1);
    let refusal = |error: &crate::error::Error| {
        matches!(
            error.kind(),
            ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        )
    };
    let operation = |work: &mut GridWork| {
        select(
            sources(),
            (1.0, 1.0),
            (0.0, 0.0),
            CoordinateAxes::XY,
            OverlayOp::Intersection,
            &context,
            work,
        )
    };
    let mut low = GridWork::new(
        "crossing reconstruction",
        prefix.limit - prefix.remaining - 1,
    );
    assert!(refusal(&operation(&mut low).unwrap_err()));
    let mut funded = GridWork::new("crossing reconstruction", 1_000_000);
    let Reconstruction::Selected {
        shape: Shape::Point(point),
        ..
    } = operation(&mut funded).unwrap()
    else {
        panic!("funded source event must select its unique crossing");
    };
    assert_eq!([point.x, point.y], [0.0, 1.0]);
}

#[test]
fn distinct_crossings_at_one_site_keep_the_closest_original_clock() {
    let domain = crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let [a, b, c, ar, br, cr] = [
        "LINESTRING Z(-2 0 0,2 0 100)",
        "LINESTRING Z(-2 -1.8 30,2 2.2 30)",
        "LINESTRING Z(-2 2.3 60,2 -1.7 60)",
        "LINESTRING Z(2 0 100,-2 0 0)",
        "LINESTRING Z(2 2.2 30,-2 -1.8 30)",
        "LINESTRING Z(2 -1.7 60,-2 2.3 60)",
    ]
    .map(parse);
    for rows in [[&a, &b, &c], [&cr, &br, &ar]] {
        let sources =
            SourceCatalog::collect(domain, rows.into_iter(), CoordinateAxes::XYZ).unwrap();
        let mut work = GridWork::new("coalesced crossing roots", 1_000_000);
        let result = select(
            sources,
            (1.0, 1.0),
            (0.0, 0.0),
            CoordinateAxes::XYZ,
            OverlayOp::Intersection,
            &context,
            &mut work,
        )
        .unwrap();
        let Reconstruction::Selected {
            shape: Shape::Point(point),
            ..
        } = result
        else {
            panic!("expected three certified coalesced crossings, got {result:?}");
        };
        assert_eq!([point.x, point.y], [0.0, 0.0]);
        assert!((44.5..45.5).contains(&point.z().unwrap()), "{point:?}");
    }
}

#[test]
fn spherical_crossing_distance_uses_angle_and_oriented_direction_ties() {
    use std::cmp::Ordering;
    let predicates = Predicates::new().unwrap();
    let frame = GeographicFrame::crs84();
    let [site, longitude, latitude] = [(0.0, 80.0), (0.9, 80.0), (0.0, 80.5)]
        .map(|(x, y)| predicates.original(frame, Point::new_raw_xy(x, y)).unwrap());
    let mut work = crate::work::Unmetered;
    assert_eq!(
        predicates
            .compare_central_angles_with_work(
                Direction::Original(&site),
                Direction::Original(&longitude),
                Direction::Original(&latitude),
                &mut work,
            )
            .unwrap(),
        Ordering::Less
    );
    let site = Direction::Native([1.0, 0.0, 0.0]);
    let positive = Direction::Native([1.0, 1.0, 0.0]);
    let negative = Direction::Native([-1.0, 1.0, 0.0]);
    let farther = Direction::Native([-2.0, 1.0, 0.0]);
    let tie = Direction::Native([1.0, -1.0, 0.0]);
    for (a, b, expected) in [
        (positive, negative, Ordering::Less),
        (negative, farther, Ordering::Less),
        (positive, tie, Ordering::Equal),
        // The farther ray has the larger raw dot product with the site.
        (
            Direction::Native([2., 1., 0.]),
            Direction::Native([8., 8., 0.]),
            Ordering::Less,
        ),
        (positive, Direction::Native([8., -8., 0.]), Ordering::Equal),
        // Distinct angles whose binary64 normalized projections overlap.
        (
            positive,
            Direction::Native([1., 1.0_f64.next_up(), 0.]),
            Ordering::Less,
        ),
    ] {
        assert_eq!(
            predicates
                .compare_central_angles_with_work(site, a, b, &mut work)
                .unwrap(),
            expected
        );
        assert_eq!(
            predicates
                .compare_central_angles_with_work(site, b, a, &mut work)
                .unwrap(),
            expected.reverse()
        );
    }
    assert_eq!(
        predicates
            .compare_directions_with_work(tie, positive, &mut work)
            .unwrap(),
        Ordering::Less
    );
    assert_ne!(
        predicates
            .compare_directions_with_work(positive, Direction::Native([-1.0, -1.0, 0.0]), &mut work)
            .unwrap(),
        Ordering::Equal
    );
}

#[test]
fn coalesced_crossings_retain_independently_forced_meridian_runs() {
    use crate::geometry::TopologyDomain;
    let frame = GeographicFrame::crs84();
    let domain = TopologyDomain::Spherical(frame);
    let sphere = geographiclib_rs::Geodesic::new(6_371_000., 0.);
    let metric = crate::crs::EllipsoidMetric::for_geodesic_at_frame(&sphere, 0, frame);
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let [a, b, c, ar, br, cr] = [
        "LINESTRING ZM(-2 0 0 7,2 0 100 7)",
        "LINESTRING ZM(-0.2 -2 10 7,-0.2 2 10 7)",
        "LINESTRING ZM(0.3 -2 80 7,0.3 2 80 7)",
        "LINESTRING ZM(2 0 100 7,-2 0 0 7)",
        "LINESTRING ZM(-0.2 2 10 7,-0.2 -2 10 7)",
        "LINESTRING ZM(0.3 2 80 7,0.3 -2 80 7)",
    ]
    .map(parse);
    assert!(
        !super::super::spherical_relate(&b, &c, frame)
            .unwrap()
            .is_intersects()
    );
    for (line, x) in [(&b, -0.2), (&c, 0.3)] {
        let touch =
            spherical_overlay(&[&a, line], OverlayOp::Intersection, false, &context).unwrap();
        let Shape::Point(point) = touch else {
            panic!("{touch:?}");
        };
        assert_eq!(point.y, 0.);
        assert!((point.x - x).abs() < 1e-12);
    }
    // Both separate source runs can draw the written meridian, while the
    // equator retains only its two contacts (coalesced at the central node).
    let horizontal = parse("LINESTRING(-2 0,0 0,2 0)");
    let vertical = parse("LINESTRING(0 -2,0 0,0 2)");
    let origin = parse("POINT(0 0)");
    let expected_union = parse("MULTILINESTRING((-2 0,0 0),(0 0,2 0),(0 -2,0 0),(0 0,0 2))");
    assert_eq!(
        spherical_overlay(
            &[&horizontal, &vertical, &vertical],
            OverlayOp::Intersection,
            false,
            &context
        )
        .unwrap(),
        origin
    );
    let run = |rows: [&Shape; 3], op, limit| {
        let mut work = GridWork::new("coalesced crossings", limit);
        select(
            SourceCatalog::collect(domain, rows.into_iter(), CoordinateAxes::XYZM).unwrap(),
            (1., 1.),
            (0., 0.),
            CoordinateAxes::XYZM,
            op,
            &context,
            &mut work,
        )
    };
    let selected = |result: Result<Reconstruction>| {
        let result = result.unwrap();
        let Reconstruction::Selected { shape, .. } = result else {
            panic!("{result:?}");
        };
        shape
    };
    for rows in [[&a, &b, &c], [&cr, &br, &ar]] {
        let result = selected(run(rows, OverlayOp::Intersection, 1_000_000));
        let Shape::Point(point) = result else {
            panic!("{result:?}");
        };
        assert_eq!([point.x, point.y], [0., 0.]);
        // The equator votes at the closest genuine crossing (-0.2): Z45.
        // Each separate meridian contributes once, despite two incident arms.
        assert!((point.z().unwrap() - 45.).abs() < 1e-8, "{point:?}");
        assert_eq!(point.m(), Some(7.));
        let union = selected(run(rows, OverlayOp::Union, 1_000_000));
        assert!(
            super::super::spherical_relate(&union, &expected_union, frame)
                .unwrap()
                .is_equal_topo(),
            "{union:?}"
        );
        let read = spherical_overlay(&[&union, &origin], OverlayOp::Intersection, false, &context)
            .unwrap();
        assert_eq!(read.force_2d().unwrap(), origin);
        assert!(matches!(
            run(rows, OverlayOp::Intersection, 1).unwrap_err().kind(),
            ErrorKind::Geometry(GeometryErrorKind::GeographicGridWorkLimit { .. })
        ));
    }
}

#[test]
fn tied_original_crossings_use_physical_direction_order() {
    let domain = crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let [a, b, c, ar, br, cr] = [
        "LINESTRING Z(-2 0 0,2 0 100)",
        "LINESTRING Z(-2 -1.75 30,2 2.25 30)",
        "LINESTRING Z(-2 2.25 60,2 -1.75 60)",
        "LINESTRING Z(2 0 100,-2 0 0)",
        "LINESTRING Z(2 2.25 30,-2 -1.75 30)",
        "LINESTRING Z(2 -1.75 60,-2 2.25 60)",
    ]
    .map(parse);
    for rows in [[&a, &b, &c], [&cr, &br, &ar]] {
        let mut work = GridWork::new("tied original crossings", 1_000_000);
        let result = select(
            SourceCatalog::collect(domain, rows.into_iter(), CoordinateAxes::XYZ).unwrap(),
            (1.0, 1.0),
            (0.0, 0.0),
            CoordinateAxes::XYZ,
            OverlayOp::Intersection,
            &context,
            &mut work,
        )
        .unwrap();
        let Reconstruction::Selected {
            shape: Shape::Point(point),
            ..
        } = result
        else {
            panic!("expected tied original crossings to be selected, got {result:?}");
        };
        assert_eq!([point.x, point.y], [0.0, 0.0]);
        assert!((44.4..44.8).contains(&point.z().unwrap()), "{point:?}");
    }
}

#[test]
fn stored_endpoint_precedes_coalesced_crossing_on_same_original_edge() {
    let domain = crate::geometry::TopologyDomain::Spherical(GeographicFrame::crs84());
    let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
    let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
    let access = || Ok(&metric);
    let context = SourceArcContext::new(domain, Some(&access));
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let [a, b, c, ar, br, cr] = [
        "LINESTRING Z(0.1 0 100,2 0 0)",
        "LINESTRING Z(0.1 0 30,2 1.9 30)",
        "LINESTRING Z(-2 2.3 60,2 -1.7 60)",
        "LINESTRING Z(2 0 0,0.1 0 100)",
        "LINESTRING Z(2 1.9 30,0.1 0 30)",
        "LINESTRING Z(2 -1.7 60,-2 2.3 60)",
    ]
    .map(parse);
    for rows in [[&a, &b, &c], [&cr, &br, &ar]] {
        let mut work = GridWork::new("stored coalesced endpoint", 1_000_000);
        let result = select(
            SourceCatalog::collect(domain, rows.into_iter(), CoordinateAxes::XYZ).unwrap(),
            (1.0, 1.0),
            (0.0, 0.0),
            CoordinateAxes::XYZ,
            OverlayOp::Intersection,
            &context,
            &mut work,
        )
        .unwrap();
        let Reconstruction::Selected {
            shape: Shape::Point(point),
            ..
        } = result
        else {
            panic!("expected stored coalesced endpoint, got {result:?}");
        };
        assert_eq!([point.x, point.y], [0.0, 0.0]);
        assert!((point.z().unwrap() - 190.0 / 3.0).abs() < 1e-8);
    }
}
