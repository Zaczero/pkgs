//! Coverage of crossing recovery, selected witnesses, and visit bounds.

use super::*;
use crate::geometry::constructive::PlanarGrid;
use crate::geometry::topology::spherical_overlay;

#[test]
fn mixed_refinement_cannot_move_a_knot_past_the_required_meridian_event() {
    use super::super::super::{GridWork, SourceStation, Visit, exact_edit_is_inside};
    use crate::geographic::GeographicFrame;
    use crate::geometry::{CoordinateAxes, TopologyDomain};
    let frame = GeographicFrame::crs84();
    let domain = TopologyDomain::Spherical(frame);
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let bow = parse("LINESTRING(-75 0.42,75 0.42)");
    let meridian = parse("LINESTRING(73 -3,73 3)");
    let sources =
        SourceCatalog::collect(domain, [&bow, &meridian].into_iter(), CoordinateAxes::XY).unwrap();
    let mut work = GridWork::new("required crossing exact bounds", 1_000_000);
    let original = OriginalEvents::build_with_work(&sources, &mut work).unwrap();
    let grid = Lattice::new((1., 1.), (0., 0.)).unwrap();
    let carrier =
        super::super::Carrier::in_frame(frame, sources.edges().next().unwrap(), &mut work)
            .unwrap()
            .unwrap();
    let &[start, mark, end] = original.words()[0].visits() else {
        panic!("expected a required original crossing")
    };
    let Visit::Witness(t) = carrier
        .visit(&grid, Point::new_raw_xy(0., 2.), &mut work)
        .unwrap()
    else {
        panic!("expected the original crest witness")
    };
    let visit = carrier.exact_probe(t, 0.5, &mut work).unwrap();
    let [start, mark, end] = [start, mark, end].map(SourceStation::Event);
    assert!(exact_edit_is_inside([&start, &mark], &visit, &original, &carrier, &mut work).unwrap());
    assert!(!exact_edit_is_inside([&mark, &end], &visit, &original, &carrier, &mut work).unwrap());
}

#[test]
fn mixed_transverse_bound_retains_a_visit_outside_its_rounded_nomination() {
    use super::super::super::{GridWork, edge_extent, projective_nomination};
    use crate::geographic::GeographicFrame;
    use crate::geometry::{CoordinateAxes, TopologyDomain};
    let frame = GeographicFrame::crs84();
    let step = 2_f64.powi(-45);
    let grid = Lattice::new((step, 1.), (0., 0.)).unwrap();
    let bow = crate::io::parse_wkt("LINESTRING(-89.5 0.0225,89.5 0.0225)").unwrap();
    let x = 4. * step;
    let meridian = crate::io::parse_wkt(&format!("LINESTRING({x} -3,{x} 6)")).unwrap();
    let sources = SourceCatalog::collect(
        TopologyDomain::Spherical(frame),
        [&bow, &meridian].into_iter(),
        CoordinateAxes::XY,
    )
    .unwrap();
    let mut work = GridWork::new("admitted crossing bounds", 1_000_000);
    let original = OriginalEvents::build_with_work(&sources, &mut work).unwrap();
    let &[start, mark, end] = original.words()[0].visits() else {
        panic!("expected one original crossing");
    };
    let edge = sources.edges().next().unwrap();
    let (mark_site, radial) = transverse_image(
        &grid,
        original.predicates(),
        original.direction(mark),
        180.,
        [edge, sources.edges().nth(1).unwrap()],
        &mut work,
    )
    .unwrap()
    .unwrap();
    assert_eq!(mark_site.x, x);
    let finish =
        projected_field_parameter_with_work(frame, edge, [0., 1.], || Ok(&radial), &mut work)
            .unwrap();
    let clock = projective_nomination(
        edge_extent(frame, edge, &mut work).unwrap(),
        &[ExactRational::zero(), finish],
        &mut work,
    )
    .unwrap();
    let p = original.predicates();
    let arc = [start, end].map(|id| original.direction(id));
    // Positive literal (2*step,3) owns its lower longitude midpoint.
    let wall = |lon, lat, work: &mut GridWork| {
        p.native_wall_direction_with_work(
            frame,
            [&ExactRational::from_f64(lon), &ExactRational::from_f64(lat)],
            work,
        )
    };
    let west = wall(1.5 * step, 0., &mut work).unwrap();
    let contacts = p
        .meridian_wall_contacts_with_work(arc, &west, &mut work)
        .unwrap()
        .unwrap();
    let [(visit, _)] = contacts.as_slice() else {
        panic!("expected one entry ray");
    };
    let south = wall(0., 2.5, &mut work).unwrap();
    let north = wall(0., 3.5, &mut work).unwrap();
    assert_eq!(
        p.wall_latitude_sign_with_work(visit, south.site().latitude(), &mut work)
            .unwrap(),
        ExactSign::Positive
    );
    assert_eq!(
        p.wall_latitude_sign_with_work(visit, north.site().latitude(), &mut work)
            .unwrap(),
        ExactSign::Negative
    );
    // The short lift has strictly increasing longitude. The carrier is
    // symmetric, so t=1/2 has longitude zero; the entry longitude is
    // strictly between zero and the crossing meridian's longitude.
    assert!(0. < 1.5 * step && 1.5 * step < x);
    assert!(clock[1] <= 0.5, "{clock:?}");
}

#[test]
fn mixed_native_repair_uses_exact_visits_between_transverse_marks() {
    use crate::geographic::GeographicFrame;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{CoordinateAxes, Polygon, Shape, TopologyDomain};
    let frame = GeographicFrame::crs84();
    let grid = Lattice::new((10., 1.), (0., 0.)).unwrap();
    let parse = |wkt| crate::io::parse_wkt(wkt).unwrap();
    let Shape::Polygon(p) = parse("POLYGON((0 -12,10 -12,10 -7,0 -12))") else {
        unreachable!()
    };
    let area = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(p.shell().unwrap().clone(), SurfaceSide::Left),
        vec![],
    ));
    let west = parse("LINESTRING(-84 -3,-84 3)");
    let east = parse("LINESTRING(84 -3,84 3)");
    let marks = parse("MULTIPOINT((70 0),(0 3))");
    let bow = parse("LINESTRING(-89.5 0.0225,89.5 0.0225)");
    let mut work = super::super::super::GridWork::new("exact mixed marked interval", 1_000_000);
    let mut sources = SourceCatalog::collect(
        TopologyDomain::Spherical(frame),
        [&bow, &west, &east, &marks, &area].into_iter(),
        CoordinateAxes::XY,
    )
    .unwrap();
    let latitudes = sources
        .grid_point_latitudes(frame, PlanarGrid::new((10., 1.), (0., 0.)), &mut work)
        .unwrap()
        .expect("both independent marks have legal snapped latitudes");
    let pins = super::super::super::line_pins(&mut sources, &grid, &mut work).unwrap();
    let Certification::Ready(atlas) = certify(
        &sources,
        &grid,
        Some(&pins),
        &latitudes,
        &BTreeSet::new(),
        &mut work,
    )
    .unwrap() else {
        panic!(
            "mixed native verifier did not accept a backed route; spent {}",
            work.spent()
        );
    };
    let events = atlas.events();
    let rejected = Point::new_raw_xy(70., 0.);
    let required = Point::new_raw_xy(0., 3.);
    let carrier = super::super::Carrier::in_frame(
        frame,
        [
            Point::new_raw_xy(-89.5, 0.0225),
            Point::new_raw_xy(89.5, 0.0225),
        ],
        &mut work,
    )
    .unwrap()
    .unwrap();
    assert!(matches!(
        carrier
            .exact_visit(&grid, rejected, [0., 1.], &mut work)
            .unwrap(),
        super::super::super::Visit::Excluded
    ));
    assert!(matches!(
        carrier
            .exact_visit(&grid, required, [0., 1.], &mut work)
            .unwrap(),
        super::super::super::Visit::Exact(_)
    ));
    let mut middle = Vec::new();
    for link in events
        .routed_view()
        .expect("routed drawing")
        .links()
        .iter()
        .filter(|link| link.source == 0)
    {
        assert!(link.points.iter().all(|p| !same_point(*p, rejected)));
        if link.points[0].x >= -80. && link.points[1].x <= 80. {
            middle.push(link.points);
        }
    }
    assert!(middle.len() > 1);
    assert!(middle.iter().flatten().any(|&p| same_point(p, required)));
    assert_eq!((middle[0][0].x, middle[0][0].y), (-80., 0.));
    assert_eq!(
        (middle.last().unwrap()[1].x, middle.last().unwrap()[1].y),
        (80., 0.)
    );
    let context = crate::geometry::SourceArcContext::<crate::crs::GeodesicMetric>::new(
        TopologyDomain::Spherical(frame),
        None,
    );
    let operands = Shape::geometry_collection(vec![bow, west, east, area]).unwrap();
    let run = |op| {
        let sources = SourceCatalog::collect(
            TopologyDomain::Spherical(frame),
            [&operands, &marks].into_iter(),
            CoordinateAxes::XY,
        )
        .unwrap();
        let mut work =
            super::super::super::GridWork::new("transverse marks public readback", 1_000_000);
        let result = super::super::super::select(
            sources,
            (10., 1.),
            (0., 0.),
            CoordinateAxes::XY,
            op,
            &context,
            &mut work,
        )
        .unwrap();
        let super::super::super::Reconstruction::Selected { shape, .. } = result else {
            panic!("{result:?}");
        };
        shape
    };
    let union = run(crate::geometry::OverlayOp::Union);
    let Shape::GeometryCollection(parts) = union else {
        panic!("{union:?}");
    };
    let ink = parts
        .iter()
        .filter(|s| matches!(s, Shape::LineString(_) | Shape::MultiLineString(_)))
        .cloned()
        .collect::<Vec<_>>();
    let ink = Shape::geometry_collection(ink).unwrap();
    let read = spherical_overlay(
        &[&ink, &marks],
        crate::geometry::OverlayOp::Intersection,
        false,
        &context,
    )
    .unwrap();
    for selected in [run(crate::geometry::OverlayOp::Intersection), read] {
        let Shape::Point(p) = selected else {
            panic!("{selected:?}");
        };
        assert!(same_point(p, required));
    }
}

#[test]
fn crossings_retain_each_directed_original_clock_before_and_after_movement() {
    use crate::geographic::GeographicFrame;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{CoordinateAxes, Polygon, Shape, TopologyDomain};
    for (wkt, side, site, clock, carrier) in [
        (
            "POLYGON((4 -3,8 -3,8 3,4 3,4 -3))",
            SurfaceSide::Left,
            4.,
            0.2,
            6,
        ),
        (
            "POLYGON((4.3 -3,8 -3,8 3,5.3 3,4.3 -3))",
            SurfaceSide::Left,
            5.,
            0.24,
            6,
        ),
        (
            "POLYGON((4.3 -3,5.3 3,8 3,8 -3,4.3 -3))",
            SurfaceSide::Right,
            5.,
            0.24,
            3,
        ),
    ] {
        let shapes = ["POLYGON((0 0,20 0,0 20.25,0 0))", wkt]
            .into_iter()
            .zip([SurfaceSide::Left, side])
            .map(|(wkt, side)| {
                let Shape::Polygon(p) = crate::io::parse_wkt(wkt).unwrap() else {
                    unreachable!()
                };
                Shape::Polygon(Polygon::surface(
                    SurfaceRing::new(p.shell().unwrap().clone(), side),
                    vec![],
                ))
            })
            .collect::<Vec<_>>();
        let sources = SourceCatalog::collect(
            TopologyDomain::Spherical(GeographicFrame::crs84()),
            shapes.iter(),
            CoordinateAxes::XY,
        )
        .unwrap();
        let mut work = super::super::super::GridWork::new("stationary crossing clocks", 500_000);
        let Certification::Ready(atlas) = certify(
            &sources,
            &Lattice::new((1., 1.), (0., 0.)).unwrap(),
            None,
            &[],
            &BTreeSet::new(),
            &mut work,
        )
        .unwrap() else {
            panic!("expected an original crossing certificate");
        };
        let events = atlas.events();
        for (site, outer_clock, inner_source) in [
            ([site, 0.], clock, carrier),
            ([8., 0.], 0.4, if side == SurfaceSide::Left { 4 } else { 5 }),
        ] {
            let mut clocks = Vec::new();
            for (fragment, word) in events.words().iter().enumerate() {
                let SourceFragment::Edge { source, .. } = word.source() else {
                    continue;
                };
                for node in word.ends() {
                    let [x, y] = events.routed_xy(node).unwrap().unwrap();
                    let [site_x, site_y] = site;
                    if crate::geometry::same_point(
                        crate::geometry::XY::new(x, y),
                        crate::geometry::XY::new(site_x, site_y),
                    ) {
                        clocks.push((
                            source,
                            events
                                .routed_field_parameter(node, fragment as u32)
                                .unwrap()
                                .round()
                                .unwrap(),
                        ));
                    }
                }
            }
            assert_eq!(clocks.len(), 4);
            for (source, clock) in clocks {
                let expected = if source == 0 {
                    outer_clock
                } else {
                    assert_eq!(source, inner_source);
                    0.5
                };
                assert!(
                    (clock - expected).abs() < 1e-12,
                    "{source}: {clock} != {expected}"
                );
            }
        }
    }
}

#[test]
fn transverse_apex_fringe_has_one_closed_grid_site() {
    use super::super::super::{VisitLimit, confined_original_interval};
    use crate::geometry::{CoordinateAxes, Point, TopologyDomain};
    let frame = crate::geographic::GeographicFrame::crs84();
    let domain = TopologyDomain::Spherical(frame);
    let arcs = [
        "LINESTRING(0 0,20 0)",
        "LINESTRING(4 -0.2,7 4)",
        "LINESTRING(4 -0.2,2 4)",
    ]
    .map(|wkt| crate::io::parse_wkt(wkt).unwrap());
    let sources = SourceCatalog::collect(domain, arcs.iter(), CoordinateAxes::XY).unwrap();
    let mut work = super::super::super::GridWork::new("apex fringe proof", 1_000_000);
    let grid = Lattice::new((1., 1.), (0., 0.)).unwrap();
    let original = OriginalEvents::build_with_work(&sources, &mut work).unwrap();
    let edges = sources.edges().collect::<Vec<_>>();
    let &[_, west, east, _] = original.words()[0].visits() else {
        panic!("expected both equatorial crossings");
    };
    let &[tip, east_contact, _] = original.words()[1].visits() else {
        panic!("expected east leg crossing");
    };
    let &[west_tip, west_contact, _] = original.words()[2].visits() else {
        panic!("expected west leg crossing");
    };
    assert_eq!((tip, west_contact, east_contact), (west_tip, west, east));
    let site = Point::new_raw_xy(4., 0.);
    // Both legs start at the same tip and end at latitude 4. Their longitude
    // offsets are 2 degrees west and 3 east, so the west crossing is nearer,
    // not a distance tie between two images of the same drawn site.
    let p = original.predicates();
    let literal = p.original_with_work(frame, site, &mut work).unwrap();
    assert_eq!(
        p.compare_central_angles_with_work(
            Direction::Original(&literal),
            original.direction(west),
            original.direction(east),
            &mut work
        )
        .unwrap(),
        std::cmp::Ordering::Less
    );
    assert_eq!(grid.snap(edges[1][0], &mut work).unwrap(), site);
    for (source, crossing) in [(1, east), (2, west)] {
        let image = transverse_image(
            &grid,
            original.predicates(),
            original.direction(crossing),
            180.,
            [edges[0], edges[source]],
            &mut work,
        )
        .unwrap()
        .unwrap();
        assert_eq!(image.0, site);
    }
    for (edge, bounds) in edges
        .into_iter()
        .zip([[west, east], [tip, east], [tip, west]])
    {
        let carrier = super::super::Carrier::in_frame(frame, edge, &mut work)
            .unwrap()
            .unwrap();
        let bounds = bounds.map(|id| VisitLimit::Direction(original.direction(id)));
        assert!(
            carrier
                .monotone_interval_owned(&grid, site, bounds, &mut work)
                .unwrap()
        );
        assert!(confined_original_interval(&grid, &carrier, site, bounds, &mut work).unwrap());
    }
}

#[test]
fn equatorial_confinement_respects_owned_walls_and_both_endpoints() {
    use super::super::super::VisitLimit;
    let frame = crate::geographic::GeographicFrame::crs84();
    let p = crate::geometry::Point::new_raw_xy;
    // At latitude zero the shifted grid gives only one of the two rows
    // the tie. A constant latitude alone is not proof of cell ownership.
    let grid = Lattice::new((1., 1.), (0., 0.5)).unwrap();
    let mut work = super::super::super::GridWork::new("equatorial confinement", 1_000_000);
    let site = grid.snap(p(4., 0.), &mut work).unwrap();
    for (end, cell, range, expected) in [
        (4.25, site, [0., 1.], true),
        (4.25, site, [1., 0.], false),
        (4.25, p(site.x, -site.y), [0., 1.], false),
        (4.75, site, [0., 1.], false),
    ] {
        let carrier = super::super::Carrier::in_frame(frame, [p(3.75, 0.), p(end, 0.)], &mut work)
            .unwrap()
            .unwrap();
        assert_eq!(
            carrier
                .monotone_interval_owned(&grid, cell, range.map(VisitLimit::Probe), &mut work)
                .unwrap(),
            expected
        );
    }
}

#[test]
fn owned_ends_of_a_bowed_arc_do_not_confine_its_middle() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let p = Point::new_raw_xy;
    let grid = Lattice::new((16., 0.0625), (0., 0.)).unwrap();
    let mut work = super::super::super::GridWork::new("turn outside owned row", 1_000_000);
    let ends = [p(-5., 10.), p(5., 10.)];
    let site = p(0., 10.);
    for end in ends {
        assert_eq!(grid.snap(end, &mut work).unwrap(), site);
    }
    let carrier = super::super::Carrier::in_frame(frame, ends, &mut work)
        .unwrap()
        .unwrap();
    assert!(
        carrier
            .monotone_cell_walls(&grid, site, &mut work)
            .unwrap()
            .is_none()
    );

    // Both ends are on the same row, but their great-circle midpoint is
    // north of the row's upper wall (10.03125 degrees).
    let predicates = Predicates::new().unwrap();
    let records = ends.map(|end| {
        predicates
            .original_with_work(frame, end, &mut work)
            .unwrap()
    });
    assert_eq!(
        grid.event_cell(
            &predicates,
            Direction::Half(records.each_ref()),
            [-5., 5.],
            p(0., 10.0625),
            &mut work
        )
        .unwrap(),
        EventCell::Certified
    );
}

#[test]
fn bounded_confinement_defers_a_latitude_turn_to_the_wall_sweep() {
    use super::super::super::{VisitLimit, confined_original_interval};
    let frame = crate::geographic::GeographicFrame::crs84();
    let p = Point::new_raw_xy;
    let grid = Lattice::new((1., 1.), (0., 0.)).unwrap();
    let mut work = super::super::super::GridWork::new("bounded interval with a turn", 1_000_000);
    let carrier = super::super::Carrier::in_frame(frame, [p(-0.25, 10.), p(0.25, 10.)], &mut work)
        .unwrap()
        .unwrap();
    let bounds = [VisitLimit::Probe(0.), VisitLimit::Probe(1.)];
    assert!(
        !carrier
            .monotone_interval_owned(&grid, p(0., 10.), bounds, &mut work)
            .unwrap()
    );
    assert!(confined_original_interval(&grid, &carrier, p(0., 10.), bounds, &mut work).unwrap());
}

#[test]
fn detached_equatorial_rims_force_one_proper_shared_child() {
    let frame = crate::geographic::GeographicFrame::crs84();
    let grid = Lattice::new((1., 1.), (0., 0.)).unwrap();
    let p = Point::new_raw_xy;
    let mut work = super::super::super::GridWork::new("proper equatorial child", 1_000_000);
    for (original, expected) in [
        ([p(0.25, 0.), p(6.25, 0.)], [p(0., 0.), p(6., 0.)]),
        ([p(4.25, -0.25), p(2.25, -0.25)], [p(4., 0.), p(2., 0.)]),
    ] {
        let carrier = super::super::Carrier::in_frame(frame, original, &mut work)
            .unwrap()
            .unwrap();
        let pins = original.map(|pt| grid.snap(pt, &mut work).unwrap());
        assert_eq!(pins, expected);
        let [west, east] = if pins[0].x < pins[1].x {
            pins
        } else {
            [pins[1], pins[0]]
        };
        assert!(
            carrier
                .forces_equatorial_span(&grid, [west, east], &mut work)
                .unwrap()
        );
    }
}
