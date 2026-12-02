//! Attribute a native face disagreement to its violated boundary occurrence.
//!
//! Only a rejected labelled embedding reaches this owner. Exact convex-facet
//! signs constrain which original boundary link needs editing; the native
//! atlas still decides whether a candidate preserves faces and hosts.

use super::super::{Carrier, Lattice, LinkConflict, RoutedLink, longitude_half_turn_order};
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geographic::spherical_angles::predicates::{Direction, OriginalDirection, Predicates};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::sources::{SourceCatalog, SourcePath, SourcePathKind};
use crate::geometry::topology::spherical::decomposition::original::{
    HostDisagreement, HostSide, OriginalAtlas,
};
use crate::geometry::topology::spherical::graph::SourceFragment;
use crate::geometry::topology::spherical::grid_cells::{native_window_axes, open_native_sites};
use crate::geometry::types::SurfaceSide;
use crate::geometry::{Point, same_topological_coordinate};
use crate::work::Work;

/// Directed facet signs of a convex ring in one open hemisphere. Reject
/// nonconvex, through-pole, or nonprincipal boundaries without nomination.
pub(super) fn convex_sign(
    frame: GeographicFrame,
    points: &[Point],
    rays: &[OriginalDirection],
    predicates: &Predicates,
    work: &mut impl Work,
) -> Result<Option<ExactSign>> {
    let mut longitude = [f64::INFINITY, f64::NEG_INFINITY];
    let held = !native_window_axes(frame);
    for p in points {
        work.charge_into_error(1)?;
        if p.x.abs() >= frame.longitude().half_period() || p.y.abs() >= frame.pole() {
            return Ok(None);
        }
        if held && !open_native_sites(frame, std::slice::from_ref(p), work)? {
            return Ok(None);
        }
        longitude = [longitude[0].min(p.x), longitude[1].max(p.x)];
    }
    if !longitude_half_turn_order(frame, longitude[0], longitude[1], work)?.is_lt() {
        return Ok(None);
    }
    let mut side = None;
    let indexed = rays.iter().enumerate();
    for ((first, a), (last, b)) in indexed.clone().zip(indexed.cycle().skip(1)) {
        let [a, b] = [a, b].map(Direction::Original);
        for (j, ray) in rays.iter().enumerate() {
            if j == first || j == last {
                continue;
            }
            work.charge_into_error(1)?;
            let sign = predicates.orientation_with_work(a, b, Direction::Original(ray), work)?;
            if sign == ExactSign::Zero {
                continue;
            }
            if side.is_some_and(|prior| prior != sign) {
                return Ok(None);
            }
            side = Some(sign);
        }
    }
    Ok(side)
}

/// The native disagreement names an exclusive original span from a shell
/// and one from a detached guest. The guest's mandatory pin beyond a drawn
/// facet requires an edit to that facet, irrespective of eventual selection.
/// Drawn facets are current routed links, including already refined ones.
pub(super) fn nominate<W: Work>(
    sources: &SourceCatalog,
    grid: &Lattice,
    before: &OriginalAtlas,
    drawn: &OriginalAtlas,
    disagreement: HostDisagreement,
    work: &mut W,
) -> Result<Vec<LinkConflict>> {
    let links = drawn
        .events()
        .routed_view()
        .expect("routed drawing")
        .links();
    let sides = match disagreement {
        HostDisagreement::Spans(sources) => sources,
        HostDisagreement::Point {
            node,
            links: implicated,
            ..
        } => {
            let Some(Ok([x, y])) = drawn.events().routed_xy(node) else {
                return Ok(Vec::new());
            };
            let site = Point::new_raw_xy(x, y);
            let frame = sources.spherical_frame();
            let mut conflicts = Vec::new();
            for (index, _) in implicated {
                work.charge_into_error(1)?;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "native host disagreement issues indices into this same routed drawing"
                )]
                let link = &links[index];
                let raw = sources
                    .admitted_edge_path(link.source)
                    .1
                    .edge_points(link.source);
                if let Some(carrier) = Carrier::in_frame(frame, raw, work)?
                    && carrier.refinement_stays_on_one_side_of_meridian(
                        grid,
                        link.points,
                        site,
                        work,
                    )?
                {
                    continue;
                }
                conflicts.push(LinkConflict {
                    link: index,
                    site: Some(site),
                });
            }
            return Ok(conflicts);
        },
    };
    let source_for = |side: HostSide, work: &mut W| -> Result<Option<usize>> {
        work.charge_into_error(1)?;
        let atom = before
            .semantic
            .span_atom(before.events().atoms(), side.original / 2);
        let &[id] = before.events().atoms().occurrences(atom) else {
            return Ok(None);
        };
        let (_, word) = before.events().occurrence_with_word(id);
        Ok(match word.source() {
            SourceFragment::Edge { source, .. } => Some(source),
            SourceFragment::Point { .. } => None,
        })
    };
    let [Some(a), Some(b)] = [source_for(sides[0], work)?, source_for(sides[1], work)?] else {
        return Ok(Vec::new());
    };
    let [a, b] = [a, b].map(|source| sources.admitted_edge_path(source).1);
    let shell = |kind| match kind {
        SourcePathKind::Ring {
            polygon,
            hole: false,
            ..
        } => Some(polygon),
        SourcePathKind::Line { .. } | SourcePathKind::Ring { .. } => None,
    };
    let frame = sources.spherical_frame();
    for (host, guest, guest_side) in [(a, b, sides[1]), (b, a, sides[0])] {
        let Some(owner) = shell(host.kind) else {
            continue;
        };
        match guest.kind {
            SourcePathKind::Line { .. } => {},
            SourcePathKind::Ring {
                polygon,
                hole: true,
                ..
            } if polygon == owner => {},
            SourcePathKind::Ring {
                polygon,
                hole: false,
                ..
            } if polygon != owner => {},
            SourcePathKind::Ring { .. } => continue,
        }
        let conflicts = nominate_containment(frame, host, guest, links, work)?;
        if !conflicts.is_empty() {
            return Ok(conflicts);
        }
        if matches!(guest.kind, SourcePathKind::Line { .. }) {
            let faults = nominate_detached_separator(before, drawn, host, guest_side, work)?;
            if !faults.is_empty() {
                return Ok(faults);
            }
        }
    }
    Ok(Vec::new())
}

/// Every eligible shell path can deform to its current pinned chord
/// without passing through the guest, except where it already touches it.
/// The caller owns the original and native face witnesses and must still
/// verify the proposed rim/guest incidence against the whole native atlas.
pub(super) fn shell_cannot_move_past_meridian_guest(
    grid: &Lattice,
    shell: &SourcePath,
    changing_edge: usize,
    guest: [Point; 2],
    work: &mut impl Work,
) -> Result<bool> {
    let frame = grid.frame();
    let [a, b] = guest;
    if !same_topological_coordinate(a.x, b.x)
        || same_topological_coordinate(a.y, b.y)
        || !open_native_sites(frame, &guest, work)?
    {
        return Ok(false);
    }
    let south = a.y.min(b.y);
    let north = a.y.max(b.y);
    let mut hull = [a, b];
    for edge in shell.edges.clone() {
        work.charge_into_error(1)?;
        let raw = shell.edge_points(edge);
        let pinned = [grid.snap(raw[0], work)?, grid.snap(raw[1], work)?];
        if !open_native_sites(frame, &raw, work)? || !open_native_sites(frame, &pinned, work)? {
            return Ok(false);
        }
        for pin in pinned {
            if pin.x < hull[0].x {
                hull[0] = pin;
            }
            if pin.x > hull[1].x {
                hull[1] = pin;
            }
        }
        let Some(carrier) = Carrier::in_frame(frame, raw, work)? else {
            return Ok(false);
        };
        if edge == changing_edge {
            if !pinned.iter().all(|p| p.x <= a.x)
                || !pinned.iter().any(|p| p.x < a.x)
                || !carrier.refinement_stays_on_one_side_of_meridian(grid, pinned, a, work)?
            {
                return Ok(false);
            }
        } else if pinned.iter().all(|p| p.x >= a.x)
            && carrier.refinement_stays_on_one_side_of_meridian(grid, pinned, a, work)?
        {
            if pinned.iter().any(|p| same_topological_coordinate(p.x, a.x))
                && !(carrier.column_visits_beyond_row(
                    grid,
                    a.with_xy_raw(a.x, north),
                    true,
                    work,
                )? || carrier.column_visits_beyond_row(
                    grid,
                    a.with_xy_raw(a.x, south),
                    false,
                    work,
                )?)
            {
                return Ok(false);
            }
        } else {
            // An entire negative-latitude cap is geodesically convex.
            // A bound on original latitude alone is insufficient unless
            // the bound itself rounds strictly below the guest.
            let upper = raw[0].y.max(raw[1].y).midpoint(south);
            let lower = -frame.pole().midpoint(raw[0].y.abs().max(raw[1].y.abs()));
            let snapped_upper = grid.snap(Point::new_raw_xy(a.x, upper), work)?.y;
            if snapped_upper >= south
                || snapped_upper > 0.
                || !carrier.inside_latitudes([lower, upper], work)?
            {
                return Ok(false);
            }
        }
    }
    open_native_sites(frame, &hull, work)
}

/// A complete longitude-envelope obstruction for a bounded open-sheet shell.
/// Positive combinations on every eligible original and drawn minor arc stay
/// in their short wedge. The original convex side fixes the unselected
/// background; the native atlas must still transport that side in the result.
pub(super) fn loses_strict_host(
    grid: &Lattice,
    shell: &SourcePath,
    site: Point,
    work: &mut impl Work,
) -> Result<bool> {
    let SourcePathKind::Ring {
        interior: Some(selected),
        hole: false,
        ..
    } = shell.kind
    else {
        return Ok(false);
    };
    let frame = grid.frame();
    let p = Predicates::new()?;
    let mut raw = Vec::new();
    let mut rays = Vec::new();
    let mut longitude = [f64::INFINITY, f64::NEG_INFINITY];
    let mut latitude = 0_f64;
    for id in shell.edges.clone() {
        work.charge_into_error(1)?;
        let point = shell.edge_endpoint(id, false);
        longitude = [longitude[0].min(point.x), longitude[1].max(point.x)];
        latitude = latitude.max(point.y.abs());
        raw.push(point);
        rays.push(p.original_with_work(frame, point, work)?);
    }
    let sign = if selected == SurfaceSide::Left {
        ExactSign::Positive
    } else {
        ExactSign::Negative
    };
    if convex_sign(frame, &raw, &rays, &p, work)? != Some(sign) {
        return Ok(false);
    }
    let band = latitude.midpoint(frame.pole());
    let bounds = [
        grid.snap(Point::new_raw_xy(longitude[0], -band), work)?,
        grid.snap(Point::new_raw_xy(longitude[1], band), work)?,
    ];
    // Pair admission checks the snapped hull's exact longitude span as
    // well as both endpoints. Singleton admission would not prove a wedge.
    if !open_native_sites(frame, &bounds, work)?
        || !bounds
            .iter()
            .any(|p| same_topological_coordinate(p.x, site.x))
    {
        return Ok(false);
    }
    for id in shell.edges.clone() {
        let Some(carrier) = Carrier::in_frame(frame, shell.edge_points(id), work)? else {
            return Ok(false);
        };
        if !carrier.inside_latitudes([-band, band], work)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Find a current shell separator that moved across a wire originally on
/// its selected face. Unlike convex nomination, this requires no global
/// collection of inward half-planes. The native atlas still decides whether
/// a proposal preserves the host bijection, fan and winding.
fn nominate_detached_separator<W: Work>(
    before: &OriginalAtlas,
    drawn: &OriginalAtlas,
    shell: &SourcePath,
    guest: HostSide,
    work: &mut W,
) -> Result<Vec<LinkConflict>> {
    use super::super::SourceStation;
    let SourcePathKind::Ring {
        interior: Some(selected),
        hole: false,
        ..
    } = shell.kind
    else {
        return Ok(Vec::new());
    };
    let a = &before.semantic;
    let b = &drawn.semantic;
    let [orig_host, orig_twin] = a.directed_faces(guest.original);
    let [live_host, live_twin] = b.directed_faces(guest.drawn);
    if orig_twin != orig_host || live_twin != live_host {
        return Ok(Vec::new());
    }
    let oriented = |mut nodes: [u32; 2], dart| {
        if dart % 2 != 0 {
            nodes.reverse();
        }
        nodes
    };
    let original_guest = oriented(
        a.span_nodes(before.events().atoms(), guest.original / 2),
        guest.original,
    );
    let drawn_guest = oriented(
        b.span_nodes(drawn.events().atoms(), guest.drawn / 2),
        guest.drawn,
    );
    let mut out = Vec::new();
    for (index, (word, link)) in drawn
        .events()
        .routed_view()
        .expect("routed drawing")
        .edge_words()
        .enumerate()
    {
        work.charge_into_error(1)?;
        if !shell.edges.contains(&link.source) {
            continue;
        }
        let [
            Some(SourceStation::Event(first)),
            Some(SourceStation::Event(last)),
        ] = &link.stations
        else {
            continue;
        };
        let &[df, dl] = word.visits() else {
            continue;
        };
        let (Some(mut src), Some(mut dst)) = (
            before.directed_span([*first, *last], work)?,
            drawn.directed_span([df, dl], work)?,
        ) else {
            continue;
        };
        // Event bounds follow the original link's traversal. Compare the
        // recorded selected side, not whichever side has the guest.
        if selected == SurfaceSide::Right {
            src ^= 1;
            dst ^= 1;
        }
        let [original_selected, original_other] = a.directed_faces(src);
        let [live_selected, live_other] = b.directed_faces(dst);
        if original_selected != orig_host
            || original_other == orig_host
            || live_selected == live_host
            || live_other != live_host
        {
            continue;
        }
        let original = oriented(a.span_nodes(before.events().atoms(), src / 2), src);
        let native = oriented(b.span_nodes(drawn.events().atoms(), dst / 2), dst);
        for (p, q) in original_guest.into_iter().zip(drawn_guest) {
            let sign = |atlas: &OriginalAtlas, ends: [u32; 2], root, work: &mut W| {
                let e = atlas.events();
                e.predicates().orientation_with_work(
                    e.direction(ends[0]),
                    e.direction(ends[1]),
                    e.direction(root),
                    work,
                )
            };
            if sign(before, original, p, work)? == ExactSign::Positive
                && sign(drawn, native, q, work)? == ExactSign::Negative
                && let Some(Ok([x, y])) = drawn.events().routed_xy(q)
            {
                out.push(LinkConflict {
                    link: index,
                    site: Some(Point::new_raw_xy(x, y)),
                });
                break;
            }
        }
    }
    Ok(out)
}

/// A disputed span identifies owners, not which one is geometrically outer.
/// Strict original facet signs establish that relation regardless of the
/// selected side. Drawn pins then name the facets that lost the host, while
/// the common native review still owns signed faces and all other relations.
fn nominate_containment<W: Work>(
    frame: GeographicFrame,
    shell: &SourcePath,
    guest: &SourcePath,
    links: &[RoutedLink],
    work: &mut W,
) -> Result<Vec<LinkConflict>> {
    use super::super::SourceStation;

    let predicates = Predicates::new()?;
    work.charge_product_into_error(shell.edges.len(), 2)?;
    let raw = shell
        .edges
        .clone()
        .map(|edge| shell.edge_endpoint(edge, false))
        .collect::<Vec<_>>();
    let mut drawn = Vec::new();
    let mut facets = Vec::new();
    for (index, link) in links.iter().enumerate() {
        work.charge_into_error(1)?;
        if shell.edges.contains(&link.source) {
            drawn.push(link.points[0]);
            facets.push((index, link));
        }
    }
    let make_directions = |points: &[Point], work: &mut W| -> Result<Vec<OriginalDirection>> {
        work.charge_product_into_error(points.len(), 1)?;
        let mut directions = Vec::new();
        for &point in points {
            directions.push(predicates.original_with_work(frame, point, work)?);
        }
        Ok(directions)
    };
    let raw_rays = make_directions(&raw, work)?;
    let drawn_rays = make_directions(&drawn, work)?;
    let Some(sign) = convex_sign(frame, &raw, &raw_rays, &predicates, work)? else {
        return Ok(Vec::new());
    };
    if convex_sign(frame, &drawn, &drawn_rays, &predicates, work)? != Some(sign) {
        return Ok(Vec::new());
    }
    let raw_facets = raw_rays.iter().zip(raw_rays.iter().cycle().skip(1));
    let drawn_facets = drawn_rays.iter().zip(drawn_rays.iter().cycle().skip(1));
    let facet_side = |(a, b): (&OriginalDirection, &OriginalDirection),
                      ray: &OriginalDirection,
                      work: &mut W| {
        predicates.orientation_with_work(
            Direction::Original(a),
            Direction::Original(b),
            Direction::Original(ray),
            work,
        )
    };
    for source in guest.edges.clone() {
        for point in guest.edge_points(source) {
            let ray = predicates.original_with_work(frame, point, work)?;
            for facet in raw_facets.clone() {
                work.charge_into_error(1)?;
                if facet_side(facet, &ray, work)? != sign {
                    return Ok(Vec::new());
                }
            }
        }
    }
    work.charge_product_into_error(facets.len(), 1)?;
    let mut disputed = vec![None::<Point>; facets.len()];
    for link in links {
        work.charge_into_error(1)?;
        if !guest.edges.contains(&link.source) {
            continue;
        }
        for (&point, station) in link.points.iter().zip(&link.stations) {
            if !matches!(station, Some(SourceStation::Event(_))) {
                continue;
            }
            let ray = predicates.original_with_work(frame, point, work)?;
            for (facet, disputed) in drawn_facets.clone().zip(&mut disputed) {
                work.charge_into_error(1)?;
                let side = facet_side(facet, &ray, work)?;
                if side == ExactSign::Zero {
                    return Ok(Vec::new());
                }
                // Retain the mandatory witness of the sign disagreement; it
                // focuses the common planner, not the proof of a proposed edit.
                if side != sign
                    && disputed.is_none_or(|old| {
                        point
                            .x
                            .total_cmp(&old.x)
                            .then(point.y.total_cmp(&old.y))
                            .is_lt()
                    })
                {
                    *disputed = Some(point);
                }
            }
        }
    }
    let mut conflicts = Vec::new();
    for ((link, candidate), disputed) in facets.into_iter().zip(disputed) {
        work.charge_into_error(1)?;
        let Some(site) = disputed else { continue };
        if shell
            .edge_points(candidate.source)
            .iter()
            .chain(&candidate.points)
            .all(|p| p.y == 0.)
        {
            continue;
        }
        conflicts.push(LinkConflict {
            link,
            site: Some(site),
        });
    }
    Ok(conflicts)
}

#[test]
fn strict_host_envelope_declines_a_wide_snapped_hull() {
    use super::super::GridWork;
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{CoordinateAxes, Polygon, Shape, TopologyDomain};
    let frame = GeographicFrame::crs84();
    let Shape::Polygon(raw) =
        crate::io::parse_wkt("POLYGON((-89 -1,89 -1,89 1,-89 1,-89 -1))").unwrap()
    else {
        unreachable!()
    };
    let shape = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(raw.shell().unwrap().clone(), SurfaceSide::Left),
        vec![],
    ));
    let catalog = SourceCatalog::collect(
        TopologyDomain::Spherical(frame),
        [&shape].into_iter(),
        CoordinateAxes::XY,
    )
    .unwrap();
    let grid = Lattice::in_frame(frame, (181., 1.), (-91., 0.)).unwrap();
    let mut work = GridWork::new("wide snapped host envelope", 1_000_000);
    let bounds = [Point::new_raw_xy(-89., 0.), Point::new_raw_xy(89., 0.)];
    let hull = [
        grid.snap(bounds[0], &mut work).unwrap(),
        grid.snap(bounds[1], &mut work).unwrap(),
    ];
    assert_eq!(hull.map(|p| p.x), [-91., 90.]);
    assert!(
        longitude_half_turn_order(frame, bounds[0].x, bounds[1].x, &mut work)
            .unwrap()
            .is_lt()
    );
    for p in &hull {
        assert!(open_native_sites(frame, std::slice::from_ref(p), &mut work).unwrap());
    }
    assert!(!open_native_sites(frame, &hull, &mut work).unwrap());
    assert!(!loses_strict_host(&grid, &catalog.paths[0], hull[0], &mut work).unwrap());
}
