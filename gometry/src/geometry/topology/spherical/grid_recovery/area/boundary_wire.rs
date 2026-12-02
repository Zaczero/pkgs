//! Propose a common rim child for an originally detached wire.
//!
//! This owns the proof that strict exterior cannot survive and the
//! source-backed route that follows. The caller still audits the full drawing.

use super::{Carrier, Lattice, OriginalAtlas, OriginalEvents, RoutedLink};
use crate::error::Result;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::sources::{SourceCatalog, SourcePathKind};
use crate::geometry::{ExactRational, PointKey};
use crate::work::Work;

/// Routed trial and the original span identities sharing its literal child.
pub(super) struct BoundaryWireCandidate {
    /// Joint drawing with both source-backed bends installed.
    pub(super) trial: OriginalEvents,
    /// Literal undirected child shared by the rim and wire.
    pub(super) key: [PointKey; 2],
    /// Original rim span, in canonical event order.
    pub(super) rim: [u32; 2],
    /// Original wire span, in canonical event order.
    pub(super) wire: [u32; 2],
}

/// Nominate a boundary route for a detached, single-span wire when the
/// entire pinned shell cannot preserve strict exterior. Native review
/// still validates the proposed common child and every remaining face.
pub(super) fn boundary_wire_candidate<W: Work>(
    sources: &SourceCatalog,
    grid: &Lattice,
    before: &OriginalAtlas,
    drawn: &OriginalAtlas,
    work: &mut W,
) -> Result<Option<BoundaryWireCandidate>> {
    use super::super::SourceStation::Event;
    let [first, second] = sources.paths.as_slice() else {
        return Ok(None);
    };
    let (shell, wire) = if matches!(first.kind, SourcePathKind::Ring { hole: false, .. }) {
        (first, second)
    } else {
        (second, first)
    };
    if !matches!(shell.kind, SourcePathKind::Ring { hole: false, .. })
        || !matches!(wire.kind, SourcePathKind::Line { .. })
        || wire.edges.len() != 1
        || !sources.points.is_empty()
    {
        return Ok(None);
    }
    let drawing = drawn
        .events()
        .routed_view()
        .expect("atlas retained its routed candidate");
    let links = drawing.links();
    if links.len() != sources.edge_count() {
        return Ok(None);
    }
    let wire_source = wire.edges.start;
    let (wire_word, wire_link) = drawing
        .edge_words()
        .nth(wire_source)
        .expect("a whole-edge routed drawing includes the wire source");
    let [Some(Event(wa)), Some(Event(wb))] = &wire_link.stations else {
        return Ok(None);
    };
    let Some(wire_dart) = before.directed_span([*wa, *wb], work)? else {
        return Ok(None);
    };
    let [guest_face, guest_twin] = before.semantic.directed_faces(wire_dart);
    if guest_face != guest_twin {
        return Ok(None);
    }
    let Some(native_wire) = drawn.directed_span(wire_word.ends(), work)? else {
        return Ok(None);
    };
    let [native_face, native_twin] = drawn.semantic.directed_faces(native_wire);
    if native_face != native_twin {
        return Ok(None);
    }
    let frame = grid.frame();
    let predicates = before.events().predicates();
    let mut raw = Vec::new();
    let mut rays = Vec::new();
    for edge in shell.edges.clone() {
        work.charge_into_error(1)?;
        let point = shell.edge_endpoint(edge, false);
        raw.push(point);
        rays.push(predicates.original_with_work(frame, point, work)?);
    }
    let Some(sign) = super::host::convex_sign(frame, &raw, &rays, predicates, work)? else {
        return Ok(None);
    };
    let orient = |mut faces: [u32; 2]| {
        if sign == ExactSign::Negative {
            faces.reverse();
        }
        faces
    };
    let Some(wire_carrier) = Carrier::in_frame(frame, wire.edge_points(wire_source), work)? else {
        return Ok(None);
    };
    for (index, (word, rim)) in drawing
        .edge_words()
        .enumerate()
        .skip(shell.edges.start)
        .take(shell.edges.len())
    {
        work.charge_into_error(1)?;
        let [Some(Event(a)), Some(Event(b))] = &rim.stations else {
            continue;
        };
        let Some(original_dart) = before.directed_span([*a, *b], work)? else {
            continue;
        };
        let Some(native_dart) = drawn.directed_span(word.ends(), work)? else {
            continue;
        };
        let [original_inner, original_outer] =
            orient(before.semantic.directed_faces(original_dart));
        let [native_inner, native_outer] = orient(drawn.semantic.directed_faces(native_dart));
        if original_outer != guest_face
            || original_inner == guest_face
            || native_inner != native_face
            || native_outer == native_face
            || !super::host::shell_cannot_move_past_meridian_guest(
                grid,
                shell,
                index,
                wire_link.points,
                work,
            )?
        {
            continue;
        }
        let Some(carrier) = Carrier::in_frame(frame, shell.edge_points(index), work)? else {
            continue;
        };
        let Some(children) = boundary_wire_rim_children(
            grid,
            before.events(),
            &carrier,
            rim,
            wire_link,
            &wire_carrier,
            work,
        )?
        else {
            continue;
        };
        let [wire_start, wire_end] = wire_link.points;
        let key = super::super::span_key(wire_start, wire_end);
        let mut proposed = super::super::clone_links(links, work)?;
        work.charge_product_into_error(proposed.len(), 1)?;
        proposed.splice(index..=index, children);
        let candidate = OriginalEvents::build_routed(frame, proposed, &[], work)?;
        return Ok(Some(BoundaryWireCandidate {
            trial: candidate,
            key,
            rim: [(*a).min(*b), (*a).max(*b)],
            wire: [(*wa).min(*wb), (*wa).max(*wb)],
        }));
    }
    Ok(None)
}

/// Prepare the two source-backed bends of a proposed wire/rim contact.
/// This certifies the original samples, not the host change. The caller
/// must independently rule out strict separation and audit the whole drawing.
fn boundary_wire_rim_children(
    grid: &Lattice,
    original: &OriginalEvents,
    carrier: &super::Carrier,
    rim: &RoutedLink,
    wire: &RoutedLink,
    wire_carrier: &super::Carrier,
    work: &mut impl Work,
) -> Result<Option<[RoutedLink; 3]>> {
    use super::super::{JointEdit, SourceStation, Visit, split_replacements};
    if !wire_carrier.fixed_meridian_support(grid, wire.points, work)? {
        return Ok(None);
    }
    let [Some(lo), Some(hi)] = rim.stations.each_ref().map(Option::as_ref) else {
        return Ok(None);
    };
    let mut sample = |site| {
        work.charge_into_error(1)?;
        Ok::<_, crate::error::Error>(
            match carrier.exact_interior_visit(
                grid,
                site,
                [lo.limit(original), hi.limit(original)],
                work,
            )? {
                Visit::Exact(sample) => Some(sample),
                Visit::Witness(_) | Visit::Excluded | Visit::Unresolved => None,
            },
        )
    };
    let [a, b] = wire.points;
    let Some(first) = sample(a)? else {
        return Ok(None);
    };
    let Some(last) = sample(b)? else {
        return Ok(None);
    };
    let [(first_site, first), (last_site, last)] =
        match carrier.wall_to_wall(&first, &last, work)? {
            std::cmp::Ordering::Equal => return Ok(None),
            std::cmp::Ordering::Greater => [(b, last), (a, first)],
            std::cmp::Ordering::Less => [(a, first), (b, last)],
        };
    let first_clock = ExactRational::from_f64(first.fraction);
    let last_clock = ExactRational::from_f64(last.fraction);
    let [lower, upper] = &rim.parameters;
    if !lower.try_cmp_with_work(&first_clock, work)?.is_lt()
        || !first_clock.try_cmp_with_work(&last_clock, work)?.is_lt()
        || !last_clock.try_cmp_with_work(upper, work)?.is_lt()
    {
        return Ok(None);
    }
    let [first_knot, last_knot] =
        [(first_site, first), (last_site, last)].map(|(site, sample)| JointEdit {
            index: 0,
            site,
            clock: sample.fraction,
            station: SourceStation::Wall(sample),
        });
    let [first, rest] = split_replacements(rim, &first_knot, work)?;
    let [shared, last] = split_replacements(&rest, &last_knot, work)?;
    Ok(Some([first, shared, last]))
}
