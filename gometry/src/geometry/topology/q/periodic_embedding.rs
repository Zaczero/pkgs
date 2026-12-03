//! Certify periodic grid routes on the same native quotient used for selection.

use std::cell::OnceCell;

use super::super::exact::{
    ContractedIntervals, DeferredPeriodicHosts, DetachedPeriodicEdge, ForcedWireInterval,
    IndependentPeriodicStation, MandatoryPointStation, PeriodicGroups, PeriodicHostReview,
    PeriodicMovedSource, PeriodicRetryStart, PeriodicRouteProof, QuotientNodeId, SharedWord,
};
use super::{
    ChartSpan, ExactGeographicChartInventory, GlobalFaceId, GlobalFaceTopology, NodedExactChart,
    QNodeId, QNodeKey, QSpanOwner, QuotientFaces, ResourceError, Result,
};
use crate::geometry::constructive::PlanarGrid;
use crate::geometry::segments::ordering;
use crate::geometry::{Point, same_topological_coordinate};
use crate::work::Work;

mod face_correspondence;
mod station_embedding;

use station_embedding::{StationEvidence, certify_station_embedding};

/// One periodic drawing's quotient, with the cut's source keys and sewn faces.
/// Ordinals in these three products belong to the same native drawing.
pub(super) struct NativePeriodic {
    /// The native spans and directed rotation for this cut.
    pub(super) quotient: QuotientFaces,
    /// Original source or cut identity of each quotient node.
    pub(super) keys: Vec<QNodeKey>,
    /// Open global faces and hosts, sewn in this quotient's span domain.
    pub(super) faces: GlobalFaceTopology,
}

impl NativePeriodic {
    /// Original identity of an admitted physical node in this drawing.
    #[expect(
        clippy::indexing_slicing,
        reason = "cut admission emits a source key for each physical node"
    )]
    fn node_key(&self, node: QNodeId) -> &QNodeKey {
        &self.keys[node.0 as usize]
    }
}

/// Original row support shared by candidate reviews in one route search.
/// A completed but unavailable answer is cached; errors are never cached.
fn original_area_rows<'a>(
    cache: &'a OnceCell<Option<super::AreaState>>,
    sources: &ExactGeographicChartInventory,
    original: &NativePeriodic,
    work: &mut impl Work,
) -> Result<Option<&'a super::GlobalFaceRowProducts>> {
    let area = cache.get_or_try_init(|| {
        super::GlobalFaceRowOccupancy::grid_member_area_support(
            sources,
            &original.quotient,
            &original.faces,
            work,
        )
    })?;
    Ok(match area {
        Some(super::AreaState::Admitted { support, .. }) => Some(support),
        Some(super::AreaState::Rejected { .. }) | None => None,
    })
}

type CertifiedPeriodic = (
    NodedExactChart,
    Vec<bool>,
    NativePeriodic,
    Option<PeriodicGroups>,
);

/// Build each candidate once and transfer only a certified native drawing.
/// The original quotient and station ledger are shared across retries.
pub(super) fn certify_route<W: Work>(
    sources: &ExactGeographicChartInventory,
    route: super::super::exact::PeriodicGridRoute,
    grid: PlanarGrid,
    work: &mut W,
) -> Result<Option<CertifiedPeriodic>> {
    use super::super::exact::PeriodicGridRoute;
    let frame = sources.frame;
    let ring_only = sources.lines.is_empty();
    let ordinary_cut_count = ring_only.then_some(sources.rings.len());
    let build_native = |chart: &NodedExactChart,
                        cut_count: Option<usize>,
                        detached: &[DetachedPeriodicEdge],
                        work: &mut W|
     -> Result<Option<NativePeriodic>> {
        let cut = super::cut_selection::select_cut_from_ports_with_work(frame, chart, work)?;
        let (cut_chart, keys) =
            super::cut_chart::make_cut_chart_with_work(frame, sources, chart, &cut, work)?;
        let native = QuotientFaces::build_with_work(frame, cut_chart, work)?;
        let Some(faces) =
            super::global_faces::periodic_grid_faces(&native, cut_count, detached, work)?
        else {
            return Ok(None);
        };
        Ok(Some(NativePeriodic {
            quotient: native,
            keys,
            faces,
        }))
    };
    let (prepared, initial, targets) = match route {
        PeriodicGridRoute::Ready {
            chart,
            synthetic,
            proof,
        } => {
            #[expect(
                clippy::ref_patterns,
                reason = "grouped routes transfer owned evidence; continuing routes borrow from the same proof"
            )]
            let (forced_bands, cut_count, detached): (_, _, &[DetachedPeriodicEdge]) = match proof {
                PeriodicRouteProof::Grouped(groups) => {
                    return Ok(build_native(&chart, None, &[], work)?
                        .map(|native| (chart, synthetic, native, Some(groups))));
                },
                PeriodicRouteProof::PairedMeridians(pair) => {
                    let original = signed_grid_faces(sources, &pair.original, work)?;
                    let candidate = signed_grid_faces(sources, &chart, work)?;
                    return Ok(certify_paired_meridians(
                        sources, &pair, &original, &candidate, work,
                    )?
                    .then_some((chart, synthetic, candidate, None)));
                },
                PeriodicRouteProof::ForcedParallel { surviving_bands }
                | PeriodicRouteProof::PairedPartition { surviving_bands } => (
                    Some(surviving_bands),
                    (surviving_bands == 0).then_some(1),
                    &[],
                ),
                PeriodicRouteProof::StrictOrder {
                    connected_ordinary,
                    ref detached,
                    ..
                } => (
                    None,
                    (!connected_ordinary).then_some(sources.rings.len()),
                    detached,
                ),
                PeriodicRouteProof::Unchanged { ref detached } => {
                    (None, ordinary_cut_count, detached)
                },
                PeriodicRouteProof::Moved { ref prepared, .. } => {
                    (None, ordinary_cut_count, &prepared.detached)
                },
            };
            let Some(native) = build_native(&chart, cut_count, detached, work)? else {
                return Ok(None);
            };
            if forced_bands.is_some_and(|bands| Some(native.faces.count) != bands.checked_add(2)) {
                return Ok(None);
            }
            if ring_only
                && !matches!(
                    proof,
                    PeriodicRouteProof::StrictOrder { .. }
                        | PeriodicRouteProof::PairedPartition { .. }
                        | PeriodicRouteProof::ForcedParallel { .. }
                )
                && !transverse_periodic_fans(&native.quotient, work)?
            {
                return Ok(None);
            }
            let PeriodicRouteProof::Moved {
                prepared, stations, ..
            } = proof
            else {
                return Ok(Some((chart, synthetic, native, None)));
            };
            (
                prepared,
                Some((chart, synthetic, native, stations)),
                Vec::new(),
            )
        },
        PeriodicGridRoute::JointWords(prepared) => {
            return Ok(certify_joint_words(sources, &prepared, grid, work)?
                .map(|(chart, synthetic, native)| (chart, synthetic, native, None)));
        },
        PeriodicGridRoute::Shared { prepared, targets } => (prepared, None, targets),
        PeriodicGridRoute::ForcedShared | PeriodicGridRoute::CompoundShared { .. } => {
            return Ok(None);
        },
    };
    let Some(original) = build_native(
        &prepared.original,
        ordinary_cut_count,
        &prepared.detached,
        work,
    )?
    else {
        return Ok(None);
    };
    if let Some(owner) = prepared.fixed_parallel_owner {
        let Some((chart, synthetic, native, stations)) = initial else {
            return Ok(None);
        };
        let contacts = &prepared.mandatory_point_stations;
        if !matches!(
            review_station_hosts(
                &original,
                &native,
                &StationEvidence {
                    check_bundles: true,
                    mandatory: contacts,
                    ..StationEvidence::new(&stations, &prepared.contracted)
                },
                work
            )?,
            PeriodicHostReview::Accepted(())
        ) || certify_backed_station_memberships(
            sources,
            &prepared,
            &original,
            &native,
            contacts,
            &[],
            &stations,
            &OnceCell::new(),
            Some(owner),
            work,
        )? != Some(1)
        {
            return Ok(None);
        }
        return Ok(Some((chart, synthetic, native, None)));
    }
    let (ordinal, targets) = if let Some((chart, synthetic, native, stations)) = initial {
        match review_periodic_candidate(ring_only, &original, &native, &stations, work)? {
            PeriodicHostReview::Accepted(()) => return Ok(Some((chart, synthetic, native, None))),
            PeriodicHostReview::Changed { ordinal, targets } => (Some(ordinal), targets),
            PeriodicHostReview::Declined => return Ok(None),
        }
    } else {
        (None, targets)
    };
    Ok(sources
        .retry_signed_grid_route(
            &prepared,
            ordinal,
            &targets,
            grid,
            false,
            |drawing, mapping, work| {
                let Some(native) =
                    build_native(drawing, ordinary_cut_count, &prepared.detached, work)?
                else {
                    return Ok(PeriodicHostReview::Declined);
                };
                if ring_only && !transverse_periodic_fans(&native.quotient, work)? {
                    return Ok(PeriodicHostReview::Declined);
                }
                Ok(
                    match review_periodic_candidate(ring_only, &original, &native, mapping, work)? {
                        PeriodicHostReview::Accepted(()) => PeriodicHostReview::Accepted(native),
                        PeriodicHostReview::Changed { ordinal, targets } => {
                            PeriodicHostReview::Changed { ordinal, targets }
                        },
                        PeriodicHostReview::Declined => PeriodicHostReview::Declined,
                    },
                )
            },
            work,
        )?
        .map(|(chart, synthetic, native)| (chart, synthetic, native, None)))
}

/// Match each sewn gap in both directions, using directed signed source
/// occurrences rather than native face ordinals or just occupancy masks.
pub(super) fn certify_grouped_faces(
    groups: PeriodicGroups,
    NativePeriodic {
        quotient: native,
        faces,
        ..
    }: &NativePeriodic,
    support: &super::AreaState,
    work: &mut impl Work,
) -> Result<bool> {
    let super::AreaState::Admitted { support, .. } = support else {
        return Ok(false);
    };
    if faces.count != groups.rows.len() {
        return Ok(false);
    }
    work.charge_product_into_error(faces.count, 2)?;
    let mut by_gap = vec![None; faces.count];
    let mut by_native = vec![None; faces.count];
    let mut owners = std::collections::BTreeMap::<_, Vec<_>>::new();
    for span in &native.spans {
        work.charge_into_error(1)?;
        for owner in &span.owners {
            work.charge_product_into_error(owners.len().max(1).ilog2() as usize + 1, 2)?;
            owners
                .entry((owner.source_edge, owner.lift))
                .or_default()
                .push(SourceUse { span, owner });
        }
    }
    for sample in groups.samples {
        work.charge_product_into_error(owners.len().max(1).ilog2() as usize + 1, 1)?;
        let shift = i64::from(
            sample
                .longitude
                .try_cmp_with_work(&native.cut, work)?
                .is_lt(),
        );
        let lift = sample
            .lift
            .checked_sub(shift)
            .ok_or(crate::error::ResourceError::SizeOverflow)?;
        let Some(spans) = owners.get(&(sample.source, lift)) else {
            return Ok(false);
        };
        let mut side = None;
        for &SourceUse { span, owner } in spans {
            work.charge_into_error(1)?;
            if sample
                .clock
                .try_cmp_with_work(&owner.source_range.start, work)?
                .is_lt()
                || sample
                    .clock
                    .try_cmp_with_work(&owner.source_range.end, work)?
                    .is_gt()
            {
                continue;
            }
            let Some([left, right]) = faces.span_sides(span.id) else {
                return Ok(false);
            };
            let [a, b] = span.ports.map(|id| &native.port(id).point.x);
            let order = a.try_cmp_with_work(b, work)?;
            if order.is_eq() {
                return Ok(false);
            }
            let pair = if order.is_lt() {
                [right, left]
            } else {
                [left, right]
            };
            if side.replace(pair).is_some_and(|prior| prior != pair) {
                return Ok(false);
            }
        }
        let Some(side) = side else { return Ok(false) };
        for (id, face) in sample.gaps.into_iter().zip(side) {
            work.charge_into_error(1)?;
            #[expect(
                clippy::indexing_slicing,
                reason = "each gap sample certifies correspondence between two issuing face censuses"
            )]
            let (gap, native) = (&mut by_gap[id], &mut by_native[face.0 as usize]);
            if gap.replace(face).is_some_and(|prior| prior != face)
                || native.replace(id).is_some_and(|prior| prior != id)
            {
                return Ok(false);
            }
        }
    }
    for (face, rows) in by_gap.into_iter().zip(groups.rows) {
        work.charge_into_error(1)?;
        let Some(face) = face else { return Ok(false) };
        if support.face_rows.count(face) != rows.len() {
            return Ok(false);
        }
        for row in rows {
            work.charge_into_error(1)?;
            if !support.face_rows.contains(face, row) {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

/// Use general cut and host sewing for signed cells with mixed winding.
/// Unlike the ordered full-turn sweep, cut events need not be ring transitions.
pub(super) fn signed_grid_faces(
    sources: &ExactGeographicChartInventory,
    chart: &NodedExactChart,
    work: &mut impl Work,
) -> Result<NativePeriodic> {
    let frame = sources.frame;
    let cut = super::cut_selection::select_cut_from_ports_with_work(frame, chart, work)?;
    let (ports, keys) =
        super::cut_chart::make_cut_chart_with_work(frame, sources, chart, &cut, work)?;
    let native = QuotientFaces::build_with_work(frame, ports, work)?;
    let faces = super::global_faces::signed_grid_faces(frame, &native, work)?;
    Ok(NativePeriodic {
        quotient: native,
        keys,
        faces,
    })
}

/// Both original wire paths must independently retain their open hosts and
/// their directed partition, while the drawn fan has just one wire support.
fn certify_paired_meridians(
    sources: &ExactGeographicChartInventory,
    pair: &super::super::exact::PairedMeridians,
    original: &NativePeriodic,
    drawn: &NativePeriodic,
    work: &mut impl Work,
) -> Result<bool> {
    let Some(a) = paired_wire_hosts(sources, pair.wires, false, original, work)? else {
        return Ok(false);
    };
    let Some(b) = paired_wire_hosts(sources, pair.wires, true, drawn, work)? else {
        return Ok(false);
    };
    for (a, b) in a.iter().zip(&b) {
        for (
            PairedWireRange {
                range: ar,
                hosts: ah,
            },
            PairedWireRange {
                range: br,
                hosts: bh,
            },
        ) in a.iter().zip(b)
        {
            let comparisons = ah
                .len()
                .checked_add(bh.len())
                .and_then(|n| n.checked_add(1))
                .ok_or(ResourceError::SizeOverflow)?;
            work.charge_product_into_error(comparisons, 1)?;
            if ah != bh
                || !ar.start.try_eq_with_work(&br.start, work)?
                || !ar.end.try_eq_with_work(&br.end, work)?
            {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

/// One directed original clock bracket and its independently observed open hosts.
struct PairedWireRange<'a> {
    range: &'a super::super::exact::ExactSourceRange,
    hosts: Vec<super::super::exact::SourceRowId>,
}

/// Admit exactly three source-ordered ranges per wire in one native drawing.
fn paired_wire_hosts<'a>(
    sources: &ExactGeographicChartInventory,
    [first_wire, second_wire]: [super::super::exact::SourceEdgeId; 2],
    bundled: bool,
    NativePeriodic {
        quotient: native,
        faces,
        ..
    }: &'a NativePeriodic,
    work: &mut impl Work,
) -> Result<Option<[[PairedWireRange<'a>; 3]; 2]>> {
    use super::{AreaState, GlobalFaceRowOccupancy};
    let Some(AreaState::Admitted { support, .. }) =
        GlobalFaceRowOccupancy::grid_member_area_support(sources, native, faces, work)?
    else {
        return Ok(None);
    };
    let [mut first_ranges, mut second_ranges] = [Vec::new(), Vec::new()];
    let mut shared = 0_usize;
    for span in &native.spans {
        let charge = span
            .owners
            .len()
            .checked_add(1)
            .ok_or(ResourceError::SizeOverflow)?;
        work.charge_product_into_error(charge, 1)?;
        if span.owners.len() > 1 {
            if !bundled
                || span.owners.len() != 2
                || ![first_wire, second_wire]
                    .iter()
                    .all(|wire| span.owners.iter().any(|o| o.source_edge == *wire))
            {
                return Ok(None);
            }
            shared = shared.wrapping_add(1); // At most one shared occurrence per native span.
        }
        for owner in &span.owners {
            let ranges = if owner.source_edge == first_wire {
                &mut first_ranges
            } else if owner.source_edge == second_wire {
                &mut second_ranges
            } else {
                continue;
            };
            let ports = if owner.reversed {
                [span.ports[1], span.ports[0]]
            } else {
                span.ports
            };
            for (port, terminal) in ports.into_iter().zip([
                owner.source_range.start.is_zero(),
                owner.source_range.end.is_one(),
            ]) {
                work.charge_into_error(5)?;
                let node = native.port(port).node.0 as usize;
                let fan = native.node_fan(node);
                if terminal {
                    if fan.len() != 1 {
                        return Ok(None);
                    }
                } else {
                    let [a, b, c, d] = fan else {
                        return Ok(None);
                    };
                    let is_wire = |id: &super::QDartId| {
                        native
                            .span_departure(*id)
                            .span
                            .owners
                            .iter()
                            .any(|o| o.source_edge == owner.source_edge)
                    };
                    if is_wire(a) == is_wire(b)
                        || is_wire(a) != is_wire(c)
                        || is_wire(b) != is_wire(d)
                    {
                        return Ok(None);
                    }
                }
            }
            let Some([left, right]) = faces.span_sides(span.id) else {
                return Ok(None);
            };
            let mut occupied = Vec::new();
            for row in 0..support.face_rows.row_count() {
                work.charge_into_error(1)?;
                let row = super::super::exact::SourceRowId(row as u32);
                let occupied_left = support.face_rows.contains(left, row);
                if occupied_left != support.face_rows.contains(right, row) {
                    return Ok(None);
                }
                if occupied_left {
                    occupied.push(row);
                }
            }
            ranges.push(PairedWireRange {
                range: &owner.source_range,
                hosts: occupied,
            });
        }
    }
    if bundled && shared != 3 {
        return Ok(None);
    }
    let (Ok(mut first), Ok(mut second)) = (
        <[_; 3]>::try_from(first_ranges),
        <[_; 3]>::try_from(second_ranges),
    ) else {
        return Ok(None);
    };
    for ranges in [&mut first, &mut second] {
        ordering::try_sort_by_with_work(ranges, work, |a, b, work| {
            a.range.start.try_cmp_with_work(&b.range.start, work)
        })?;
    }
    Ok(Some([first, second]))
}

/// The source occurrences admitted at one pole after validating their original hosts.
#[derive(Clone, Copy)]
struct PolarTransfer<'a> {
    dart: Option<super::QDartId>,
    points: &'a [usize],
}

impl<'a> PolarTransfer<'a> {
    /// The already verified stored marks; no line incidence is skipped here.
    fn point_ordinals(transfer: Option<Self>) -> &'a [usize] {
        transfer.map_or(&[], |transfer| transfer.points)
    }
}

/// Consume exactly the named ordinals during a forward pass over source points.
const fn take_polar_point(points: &mut &[usize], ordinal: usize) -> bool {
    if let [first, remaining @ ..] = *points
        && *first == ordinal
    {
        *points = remaining;
        true
    } else {
        false
    }
}

/// The entire directed source interval has an unbundled, unchanged open
/// host. The embedding proof matches the intervals and the two face IDs.
fn polar_open_wire_host(
    native: &NativePeriodic,
    source: super::super::exact::SourceEdgeId,
    host: GlobalFaceId,
    work: &mut impl Work,
) -> Result<bool> {
    for (span, sides) in native
        .quotient
        .spans
        .iter()
        .zip(&native.faces.span_global_faces)
    {
        work.charge_into_error(1)?;
        work.charge_product_into_error(span.owners.len(), 1)?;
        if span.owners.iter().any(|owner| owner.source_edge == source)
            && (!matches!(span.owners.as_ref(), [owner] if owner.ring_transition.is_none())
                || *sides != Some([host, host]))
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Compare the anchored polar word on the existing native face and fan proof.
/// Only the receipted occurrences can change their original incidence.
pub(super) fn certify_grid_polar_station(
    sources: &ExactGeographicChartInventory,
    original: &NativePeriodic,
    candidate: &NativePeriodic,
    station: &super::super::exact::PolarGridStation,
    selected_area: &super::AreaState,
    forced_wires: &[ForcedWireInterval],
    work: &mut impl Work,
) -> Result<bool> {
    use super::super::exact::PolarLineStationKind;
    let old = &original.quotient;
    let new = &candidate.quotient;
    if old.source_edge_ports.len() != new.source_edge_ports.len()
        || old.source_point_ports.len() != new.source_point_ports.len()
    {
        return Ok(false);
    }
    let (old_port, new_port) = if let Some(line) = station.line.as_ref() {
        (
            old.source_edge_bank(line.source, line.end),
            new.source_edge_bank(line.source, line.end),
        )
    } else {
        let Some(&first) = station.points.first() else {
            return Ok(false);
        };
        (old.source_point_bank(first), new.source_point_bank(first))
    };
    let old_node = old_port.node.0 as usize;
    let new_node = new_port.node.0 as usize;
    let new_pole = new.physical_node(new_port.node).pole;
    if new_pole != Some(station.pole) {
        return Ok(false);
    }
    let (mut host, approach) = match station.line {
        Some(line) if matches!(line.kind, PolarLineStationKind::Authored) => {
            if old.physical_node(old_port.node).pole != new_pole {
                return Ok(false);
            }
            (None, None)
        },
        Some(line) => {
            let leaf = |q: &QuotientFaces, dart: super::QDartId, port| {
                let departure = q.span_departure(dart);
                let (dart, span) = (departure.dart, departure.span);
                dart.from_port == port
                    && matches!(&span.owners[..], [owner]
                    if owner.source_edge == line.source && owner.ring_transition.is_none()
                    && (if line.end { owner.source_range.end.is_one() } else { owner.source_range.start.is_zero() }))
            };
            let [old_dart] = old.node_fan(old_node) else {
                return Ok(false);
            };
            if !leaf(old, *old_dart, old_port.id) {
                return Ok(false);
            }
            let Some([host, other]) = original.faces.span_sides(old.dart(*old_dart).span) else {
                return Ok(false);
            };
            if host != other {
                return Ok(false);
            }
            let mut approached = None;
            for &dart in new.node_fan(new_node) {
                work.charge_into_error(1)?;
                let departure = new.span_departure(dart);
                let d = departure.dart;
                let span = departure.span;
                let private = leaf(new, dart, new_port.id);
                let bundled = if d.from_port == new_port.id && span.owners.len() == 2 {
                    work.charge_into_error(2)?;
                    if let Some(wire) = span
                        .owners
                        .iter()
                        .find(|o| o.source_edge == line.source && o.ring_transition.is_none())
                        && span.owners.iter().any(|o| o.ring_transition.is_some())
                        && (if line.end {
                            wire.source_range.end.is_one()
                        } else {
                            wire.source_range.start.is_zero()
                        })
                    {
                        ForcedWireInterval::covers(
                            forced_wires,
                            wire.source_edge,
                            &wire.source_range,
                            work,
                        )?
                    } else {
                        false
                    }
                } else {
                    false
                };
                if (private || bundled) && approached.replace((dart, bundled)).is_some() {
                    return Ok(false);
                }
            }
            let Some(approached) = approached else {
                return Ok(false);
            };
            (Some(host), Some(approached))
        },
        None => (None, None),
    };
    // Departure belongs to the old wire endpoint. In the private-wire
    // case its drawn dart is also projected out of the polar fan; a
    // bundled rim dart would instead keep its ring owner in that fan.
    let line_dart = approach.map(|(dart, _)| dart);
    let bundled_approach = approach.is_some_and(|(_, bundled)| bundled);
    let departed_endpoint = line_dart
        .and(station.line.as_ref())
        .map(|line| (line.source.0 as usize, usize::from(line.end)));
    let transferred = PolarTransfer {
        dart: if bundled_approach { None } else { line_dart },
        points: &station.points,
    };
    let mut departed_nodes = Vec::new();
    if departed_endpoint.is_some() {
        work.charge_into_error(1)?;
        departed_nodes.push(old_node);
    }
    let ordinals = &station.points;
    if !ordinals.is_empty() {
        work.charge_product_into_error(ordinals.len(), 2)?;
        departed_nodes.reserve(ordinals.len());
        for &ordinal in ordinals {
            let from = old.source_point_bank(ordinal).node;
            let to = new.source_point_bank(ordinal).node;
            if old.physical_node(from).pole.is_some() || !old.node_fan(from.0 as usize).is_empty() {
                return Ok(false);
            }
            let Some(point_host) = original.faces.source_point_host(ordinal) else {
                return Ok(false);
            };
            if to != new_port.node {
                return Ok(false);
            }
            host.get_or_insert(point_host);
            departed_nodes.push(from.0 as usize);
        }
    }
    ordering::try_sort_with_work(&mut departed_nodes, work)?;
    work.charge_product_into_error(departed_nodes.len(), 1)?;
    departed_nodes.dedup();
    if let Some(host) = host {
        if old.physical_node(old_port.node).pole.is_some() {
            return Ok(false);
        }
        let Some(super::AreaState::Admitted {
            support: old_area, ..
        }) = super::GlobalFaceRowOccupancy::grid_member_area_support(
            sources,
            old,
            &original.faces,
            work,
        )?
        else {
            return Ok(false);
        };
        let super::AreaState::Admitted {
            support: new_area, ..
        } = selected_area
        else {
            return Ok(false);
        };
        let old_rows = &old_area.face_rows;
        let new_rows = &new_area.face_rows;
        let points = transferred.points;
        // A grouped transfer is only covered for originally exterior marks.
        // All such hosts have the same empty row support, so compare the
        // target pole to that support once, not once per original ordinal.
        if points.len() > 1 || line_dart.is_some() && !points.is_empty() {
            if old_rows.count(host) != 0 {
                return Ok(false);
            }
            for &ordinal in points {
                work.charge_into_error(1)?;
                if original
                    .faces
                    .source_point_host(ordinal)
                    .is_none_or(|face| old_rows.count(face) != 0)
                {
                    return Ok(false);
                }
            }
        }
        let forced_rows = &station.forced_rows;
        let exterior = old_rows.count(host) == 0;
        if exterior && forced_rows.is_empty() {
            return Ok(false);
        }
        let forced_rows = if bundled_approach {
            forced_rows.as_slice()
        } else if let (Some(line), Some(dart)) = (station.line, line_dart) {
            if exterior {
                let Some([drawn_host, _]) = candidate.faces.span_sides(new.dart(dart).span) else {
                    return Ok(false);
                };
                if new_rows.count(drawn_host) != 0
                    || !polar_open_wire_host(original, line.source, host, work)?
                    || !polar_open_wire_host(candidate, line.source, drawn_host, work)?
                {
                    return Ok(false);
                }
                forced_rows.as_slice()
            } else {
                // The previously admitted interior path is equal-host only.
                &[]
            }
        } else {
            forced_rows.as_slice()
        };
        let mut closed = Vec::new();
        for &dart in new.node_fan(new_node) {
            work.charge_into_error(1)?;
            let Some(sides) = candidate.faces.span_sides(new.dart(dart).span) else {
                return Ok(false);
            };
            closed.extend(sides);
        }
        ordering::try_sort_with_work(&mut closed, work)?;
        work.charge_product_into_error(closed.len(), 1)?;
        closed.dedup();
        for (row, (old_count, new_count)) in old_rows
            .row_interval_counts()
            .zip(new_rows.row_interval_counts())
            .enumerate()
        {
            work.charge_into_error(u64::from(old_count.max(1).ilog2()) + 1)?;
            work.charge_product_into_error(closed.len(), new_count.max(1).ilog2() as usize + 1)?;
            let row = super::super::exact::SourceRowId(
                u32::try_from(row).map_err(|_| crate::error::ResourceError::SizeOverflow)?,
            );
            let old = old_rows.contains(host, row);
            let new = closed.iter().any(|&face| new_rows.contains(face, row));
            if old != new {
                work.charge_into_error(u64::from(forced_rows.len().max(1).ilog2()) + 1)?;
                if old || forced_rows.binary_search(&row).is_err() {
                    return Ok(false);
                }
            }
        }
    }
    work.charge_product_into_error(old.nodes.len().wrapping_add(new.nodes.len()), 1)?;
    let mut stations = vec![None; old.nodes.len()];
    let mut images = vec![None; new.nodes.len()];
    let mut map = |a: super::QPortId, b: super::QPortId| {
        let a = old.port(a).node;
        let b = new.port(b).node;
        let &QNodeKey::Source(key) = candidate.node_key(b) else {
            return false;
        };
        if old.physical_node(a).pole != new.physical_node(b).pole {
            return false;
        }
        let a = a.0 as usize;
        #[expect(
            clippy::indexing_slicing,
            reason = "old and new ports issue node IDs in the aligned correspondence columns"
        )]
        let (station, image) = (&mut stations[a], &mut images[b.0 as usize]);
        station.replace(key).is_none_or(|prior| prior == key)
            && image.replace(a).is_none_or(|prior| prior == a)
    };
    for (i, (a, b)) in old
        .source_edge_ports
        .iter()
        .zip(&new.source_edge_ports)
        .enumerate()
    {
        for (j, (&a, &b)) in a.iter().zip(b).enumerate() {
            work.charge_into_error(1)?;
            if departed_endpoint == Some((i, j)) {
                continue;
            }
            if !map(a, b) {
                return Ok(false);
            }
        }
    }
    let mut point_ordinals = transferred.points;
    for (i, (&a, &b)) in old
        .source_point_ports
        .iter()
        .zip(&new.source_point_ports)
        .enumerate()
    {
        work.charge_into_error(1)?;
        if take_polar_point(&mut point_ordinals, i) {
            continue;
        }
        if !map(a, b) {
            return Ok(false);
        }
    }
    work.charge_product_into_error(stations.len().wrapping_add(images.len()), 1)?;
    if !point_ordinals.is_empty() || !images.iter().all(Option::is_some) {
        return Ok(false);
    }
    let mut departed = departed_nodes.into_iter().peekable();
    for (node, image) in stations.iter().enumerate() {
        if departed.next_if_eq(&node).is_some() {
            // No unaffected source occurrence can be left at a departed node.
            if image.is_some() {
                return Ok(false);
            }
        } else if image.is_none() {
            return Ok(false);
        }
    }
    certify_station_embedding(
        original,
        candidate,
        &StationEvidence {
            forced_wires,
            check_bundles: true,
            polar_transfer: Some(transferred),
            ..StationEvidence::new(&stations, &ContractedIntervals::default())
        },
        &mut None,
        work,
    )
}

/// Review a joint word with the existing signed Q before Boolean selection.
/// A drained restricted roster does not decide other signed domains.
fn certify_joint_words<W: Work>(
    sources: &ExactGeographicChartInventory,
    prepared: &PeriodicMovedSource,
    grid: PlanarGrid,
    work: &mut W,
) -> Result<Option<(NodedExactChart, Vec<bool>, NativePeriodic)>> {
    let original = signed_grid_faces(sources, &prepared.original, work)?;
    let mandatory = &prepared.mandatory_point_stations;
    work.charge_product_into_error(mandatory.len(), 1)?;
    if !mandatory.is_empty()
        && (mandatory
            .iter()
            .flatten()
            .any(|station| !station.is_wire_terminal())
            || !certify_mandatory_point_stations(
                sources,
                &original,
                &prepared.contracted,
                mandatory,
                work,
            )?)
    {
        return Ok(None);
    }
    let original_support = OnceCell::new();
    let result = sources.search_finite_periodic_words(
        prepared,
        grid,
        true,
        None,
        |chart, synthetic, stations, visits, coincident, work| {
            // The finite producer excludes generated backed contacts and
            // the independent wire role when mandatory point receipts exist.
            // Do not let a future producer silently replace those receipts.
            if !mandatory.is_empty() && !coincident.is_empty() {
                return Ok(SharedWord::Unsupported);
            }
            let mut contacts = Vec::new();
            let mut wire_stations = Vec::new();
            for visit in visits {
                work.charge_into_error(1)?;
                let Some((contact, wire)) = visit.backed_station() else {
                    continue;
                };
                if !mandatory.is_empty() {
                    return Ok(SharedWord::Unsupported);
                }
                if wire {
                    wire_stations.push(contact);
                    continue;
                }
                if contacts.is_empty() {
                    work.charge_product_into_error(prepared.original.source_point_ports.len(), 1)?;
                    contacts.resize(prepared.original.source_point_ports.len(), None);
                }
                for (slot, &port) in contacts
                    .iter_mut()
                    .zip(&prepared.original.source_point_ports)
                {
                    work.charge_into_error(1)?;
                    if prepared.original.port(port).node == contact.anchor() {
                        *slot = Some(contact);
                    }
                }
            }
            let drawn = signed_grid_faces(sources, &chart, work)?;
            match review_station_hosts(
                &original,
                &drawn,
                &StationEvidence {
                    check_bundles: true,
                    mandatory: if contacts.is_empty() {
                        mandatory
                    } else {
                        &contacts
                    },
                    wire_stations: &wire_stations,
                    ..StationEvidence::new(&stations, &prepared.contracted)
                },
                work,
            )? {
                PeriodicHostReview::Accepted(()) => {
                    if !coincident.is_empty() {
                        if !contacts.is_empty() || !wire_stations.is_empty() {
                            return Ok(SharedWord::Unsupported);
                        }
                        if !certify_independent_periodic_stations(
                            sources,
                            prepared,
                            grid,
                            &original,
                            &drawn,
                            &chart,
                            coincident,
                            &original_support,
                            work,
                        )? {
                            return Ok(SharedWord::Unsupported);
                        }
                        return Ok(SharedWord::Accepted((chart, synthetic, drawn)));
                    }
                    if contacts.is_empty() && wire_stations.is_empty() {
                        Ok(SharedWord::Accepted((chart, synthetic, drawn)))
                    } else if let Some(gains_membership) = certify_backed_station_memberships(
                        sources,
                        prepared,
                        &original,
                        &drawn,
                        &contacts,
                        &wire_stations,
                        &stations,
                        &original_support,
                        None,
                        work,
                    )? {
                        Ok(SharedWord::Deferred {
                            value: (chart, synthetic, drawn),
                            gains_membership,
                        })
                    } else {
                        Ok(SharedWord::Rejected)
                    }
                },
                PeriodicHostReview::Changed { .. } => Ok(SharedWord::Rejected),
                PeriodicHostReview::Declined => Ok(SharedWord::Unsupported),
            }
        },
        work,
    )?;
    Ok(match result {
        SharedWord::Accepted(value) => Some(value),
        SharedWord::Rejected | SharedWord::Unsupported | SharedWord::Deferred { .. } => None,
    })
}

/// Review all independent native stations after one whole-diagram span,
/// fan and face comparison. Area row support is built once per drawing.
fn certify_independent_periodic_stations<W: Work>(
    sources: &ExactGeographicChartInventory,
    prepared: &PeriodicMovedSource,
    grid: PlanarGrid,
    original: &NativePeriodic,
    drawn: &NativePeriodic,
    chart: &NodedExactChart,
    stations: &[IndependentPeriodicStation<'_>],
    original_support: &OnceCell<Option<super::AreaState>>,
    work: &mut W,
) -> Result<bool> {
    let Some(prior) = original_area_rows(original_support, sources, original, work)? else {
        return Ok(false);
    };
    let Some(super::AreaState::Admitted {
        support: current, ..
    }) = super::GlobalFaceRowOccupancy::grid_member_area_support(
        sources,
        &drawn.quotient,
        &drawn.faces,
        work,
    )?
    else {
        return Ok(false);
    };
    for station in stations {
        work.charge_into_error(1)?;
        if !certify_independent_periodic_station(
            sources,
            prepared,
            grid,
            original,
            drawn,
            chart,
            station,
            &prior.face_rows,
            &current.face_rows,
            work,
        )? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Review one new four-germ event. Its original wire and both drawn wire
/// germs must lie in the same corresponding occupied pole-side face, while
/// the rim still separates that face from the strict exterior.
fn certify_independent_periodic_station<W: Work>(
    sources: &ExactGeographicChartInventory,
    prepared: &PeriodicMovedSource,
    grid: PlanarGrid,
    original: &NativePeriodic,
    drawn: &NativePeriodic,
    chart: &NodedExactChart,
    station: &IndependentPeriodicStation<'_>,
    old: &super::GlobalFaceRowOccupancy,
    new: &super::GlobalFaceRowOccupancy,
    work: &mut W,
) -> Result<bool> {
    let IndependentPeriodicStation { rim, wire } = station;
    if !prepared.separated_cap_words && (original.faces.count != 2 || drawn.faces.count != 2) {
        return Ok(false);
    }
    let host = |faces: &GlobalFaceTopology, north: bool| {
        if north {
            faces.cut_interval_faces.last()
        } else {
            faces.cut_interval_faces.first()
        }
        .copied()
    };
    let mut before = None;
    for span in &original.quotient.spans {
        work.charge_into_error(1)?;
        let [owner] = &span.owners[..] else {
            continue;
        };
        if owner.source_edge != wire.source_clock().0 {
            continue;
        }
        let Some([left, right]) = original.faces.span_sides(span.id) else {
            return Ok(false);
        };
        if left != right || before.replace(left).is_some_and(|p| p != left) {
            return Ok(false);
        }
    }
    let Some(before) = before else {
        return Ok(false);
    };
    let north = host(&original.faces, true) == Some(before);
    if !north && (!prepared.separated_cap_words || host(&original.faces, false) != Some(before)) {
        return Ok(false);
    }
    let Some(after) = host(&drawn.faces, north) else {
        return Ok(false);
    };
    let Some(site) = rim.realized_node(chart, work)? else {
        return Ok(false);
    };
    let mut fan_node = None;
    for (i, key) in drawn.keys.iter().enumerate() {
        work.charge_into_error(1)?;
        if matches!(key,QNodeKey::Source(id) if *id == site) {
            fan_node = Some(i);
            break;
        }
    }
    let Some(node) = fan_node else {
        return Ok(false);
    };
    let q = &drawn.quotient;
    let fan = q.node_fan(node);
    if fan.len() != 4 {
        return Ok(false);
    }
    let mut stations = [
        (true, rim.source_clock(), [false; 2]),
        (false, wire.source_clock(), [false; 2]),
    ];
    let mut rim_faces = None;
    for &id in fan {
        work.charge_into_error(1)?;
        let departure = q.span_departure(id);
        let span = departure.span;
        let [owner] = &span.owners[..] else {
            return Ok(false);
        };
        let Some((ring, (_, clock), directions)) = stations
            .iter_mut()
            .find(|(_, (source, _), _)| *source == owner.source_edge)
        else {
            return Ok(false);
        };
        if owner.ring_transition.is_some() != *ring {
            return Ok(false);
        }
        let forward = departure.follows_source(owner);
        let range = &owner.source_range;
        let [reverse_seen, forward_seen] = directions;
        let (parameter, seen) = if forward {
            (&range.start, forward_seen)
        } else {
            (&range.end, reverse_seen)
        };
        if !parameter.try_eq_with_work(clock, work)? || std::mem::replace(seen, true) {
            return Ok(false);
        }
        let Some([left, right]) = drawn.faces.span_sides(span.id) else {
            return Ok(false);
        };
        if *ring {
            if left == right || (left != after && right != after) {
                return Ok(false);
            }
            let outside = if left == after { right } else { left };
            if rim_faces
                .replace(outside)
                .is_some_and(|face| face != outside)
            {
                return Ok(false);
            }
        } else if left != after || right != after {
            return Ok(false);
        }
    }
    let Some(outside) = rim_faces else {
        return Ok(false);
    };
    if old.count(before) != 1 || new.count(after) != 1 || new.count(outside) != 0 {
        return Ok(false);
    }
    for (row, (old_count, new_count)) in old
        .row_interval_counts()
        .zip(new.row_interval_counts())
        .enumerate()
    {
        // Each log is bounded by the width of a usize.
        let comparisons = u64::from(old_count.max(1).ilog2())
            .wrapping_add(u64::from(new_count.max(1).ilog2()))
            .wrapping_add(2);
        work.charge_into_error(comparisons)?;
        let row = super::super::exact::SourceRowId(
            u32::try_from(row).map_err(|_| crate::error::ResourceError::SizeOverflow)?,
        );
        if old.contains(before, row) != new.contains(after, row) {
            return Ok(false);
        }
    }
    sources.independent_periodic_contact_is_needed(
        prepared,
        grid,
        station,
        north,
        |node, work| {
            for (ordinal, port) in prepared.original.source_point_ports.iter().enumerate() {
                work.charge_into_error(1)?;
                if prepared.original.port(*port).node == node {
                    return Ok(original
                        .faces
                        .source_point_host(ordinal)
                        .is_some_and(|face| old.count(face) == 0));
                }
            }
            Ok(false)
        },
        work,
    )
}

/// Compare closed membership after the native open host and fan proof.
/// Return whether the candidate adds a closed row. A shared complementary
/// rim can add the opposite side; a private rim can acquire only an exterior
/// terminal with all its open support still in the corresponding old host.
/// Neither gain is usable without the producer's matching obstruction.
fn certify_backed_station_memberships<W: Work>(
    sources: &ExactGeographicChartInventory,
    prepared: &PeriodicMovedSource,
    original: &NativePeriodic,
    drawn: &NativePeriodic,
    contacts: &[Option<MandatoryPointStation>],
    wire_stations: &[MandatoryPointStation],
    stations: &[Option<QuotientNodeId>],
    original_support: &OnceCell<Option<super::AreaState>>,
    fixed_parallel: Option<super::super::exact::SourceEdgeId>,
    work: &mut W,
) -> Result<Option<usize>> {
    use super::super::exact::SourceRowId;
    let Some(original_rows) = original_area_rows(original_support, sources, original, work)? else {
        return Ok(None);
    };
    let Some(super::AreaState::Admitted {
        support: drawn_rows,
        ..
    }) = super::GlobalFaceRowOccupancy::grid_member_area_support(
        sources,
        &drawn.quotient,
        &drawn.faces,
        work,
    )?
    else {
        return Ok(None);
    };
    let original_rows = &original_rows.face_rows;
    let drawn_rows = &drawn_rows.face_rows;
    let mut checks = Vec::new();
    let NativePeriodic {
        quotient: q,
        keys,
        faces,
    } = drawn;
    let NativePeriodic {
        quotient: old_q,
        keys: old_keys,
        faces: old_faces,
    } = original;
    let find = |keys: &[QNodeKey], id, work: &mut W| -> Result<Option<usize>> {
        for (i, key) in keys.iter().enumerate() {
            work.charge_into_error(1)?;
            if matches!(key, QNodeKey::Source(node) if *node == id) {
                return Ok(Some(i));
            }
        }
        Ok(None)
    };
    for (ordinal, receipt) in contacts.iter().enumerate() {
        work.charge_into_error(1)?;
        let Some(MandatoryPointStation::BackedVisit { owners, .. }) = receipt else {
            continue;
        };
        let Some(host) = old_faces.source_point_host(ordinal) else {
            return Ok(None);
        };
        let node = q.source_point_bank(ordinal).node.0 as usize;
        let [dart, _] = q.node_fan(node) else {
            return Ok(None);
        };
        let span = q.dart(*dart).span;
        if let Some(expected) = fixed_parallel
            && (*owners != [Some(expected), None]
                || !matches!(&q.span(span).owners[..], [owner] if owner.source_edge == expected && owner.ring_transition.is_some()))
        {
            return Ok(None);
        }
        let [_, other] = *owners;
        checks.push((host, span, other.is_some(), false));
    }
    for station in wire_stations {
        work.charge_into_error(1)?;
        let id = station.anchor();
        #[expect(
            clippy::indexing_slicing,
            reason = "a wire anchor is issued by the original station census"
        )]
        let station = stations[id.0 as usize];
        let Some(to) = station else {
            return Ok(None);
        };
        let (Some(old), Some(new)) = (find(old_keys, id, work)?, find(keys, to, work)?) else {
            return Ok(None);
        };
        let mut host = None;
        for &dart in old_q.node_fan(old) {
            work.charge_into_error(1)?;
            let Some([left, right]) = old_faces.span_sides(old_q.dart(dart).span) else {
                return Ok(None);
            };
            if left != right || host.replace(left).is_some_and(|prior| prior != left) {
                return Ok(None);
            }
        }
        let Some(host) = host else {
            return Ok(None);
        };
        let mut rim = None;
        for &dart in q.node_fan(new) {
            work.charge_into_error(1)?;
            let span = q.span_departure(dart).span;
            if let [owner] = &span.owners[..]
                && owner.ring_transition.is_some()
            {
                rim = Some(span.id);
                break;
            }
        }
        let Some(rim) = rim else {
            return Ok(None);
        };
        checks.push((host, rim, false, old_q.node_fan(old).len() == 1));
    }
    let mut gains_membership = 0_usize;
    for (host, span, shared, terminal) in checks {
        let Some([left, right]) = faces.span_sides(span) else {
            return Ok(None);
        };
        if shared
            && (original.faces.count != 2
                || faces.count != 2
                || left == right
                || original_rows.count(host) != 1
                || drawn_rows.count(left) != 1
                || drawn_rows.count(right) != 1)
        {
            return Ok(None);
        }
        let exterior_terminal = terminal
            && (prepared.separated_cap_words || (original.faces.count == 2 && faces.count == 2))
            && left != right
            && original_rows.count(host) == 0
            && matches!(
                [drawn_rows.count(left), drawn_rows.count(right)],
                [0, 1] | [1, 0]
            );
        for (r, (old_count, new_count)) in original_rows
            .row_interval_counts()
            .zip(drawn_rows.row_interval_counts())
            .enumerate()
        {
            work.charge_into_error(u64::from(old_count.max(1).ilog2()) + 1)?;
            work.charge_product_into_error(2, new_count.max(1).ilog2() as usize + 1)?;
            let row = SourceRowId(
                u32::try_from(r).map_err(|_| crate::error::ResourceError::SizeOverflow)?,
            );
            let old = original_rows.contains(host, row);
            let a = drawn_rows.contains(left, row);
            let b = drawn_rows.contains(right, row);
            let closed = a || b;
            if (old && !closed) || (shared && a && b) {
                return Ok(None);
            }
            if !old && closed {
                if let Some(owner) = fixed_parallel {
                    if gains_membership != 0 || row != sources.active_edge(owner).row || a == b {
                        return Ok(None);
                    }
                } else if !shared {
                    let [owner] = &q.span(span).owners[..] else {
                        return Ok(None);
                    };
                    if !exterior_terminal
                        || !sources.periodic_contact_rim_is_meridian_monotone(
                            prepared,
                            owner.source_edge.0 as usize,
                            work,
                        )?
                    {
                        return Ok(None);
                    }
                }
                gains_membership = gains_membership
                    .checked_add(1)
                    .ok_or(ResourceError::SizeOverflow)?;
            }
        }
    }
    Ok(Some(gains_membership))
}

/// Review the mixed route or resume its existing signed inverse-cell
/// frontier. Every repair must still preserve original rotations and hosts.
pub(super) fn certify_moved_signed_grid<W: Work>(
    sources: &ExactGeographicChartInventory,
    route: super::super::exact::PeriodicGridRoute,
    grid: PlanarGrid,
    work: &mut W,
) -> Result<Option<(NodedExactChart, Vec<bool>, NativePeriodic)>> {
    use super::super::exact::PeriodicGridRoute;
    let (prepared, initial, targets, shared) = match route {
        PeriodicGridRoute::Ready {
            chart,
            synthetic,
            proof:
                PeriodicRouteProof::Moved {
                    prepared,
                    stations,
                    forced,
                },
        } => (
            prepared,
            Some((chart, synthetic, stations, forced)),
            Vec::new(),
            None,
        ),
        PeriodicGridRoute::JointWords(prepared) => {
            return certify_joint_words(sources, &prepared, grid, work);
        },
        PeriodicGridRoute::CompoundShared { prepared, conflict } => {
            (prepared, None, Vec::new(), Some(conflict))
        },
        PeriodicGridRoute::Ready { .. }
        | PeriodicGridRoute::ForcedShared
        | PeriodicGridRoute::Shared { .. } => return Ok(None),
    };
    let original = signed_grid_faces(sources, &prepared.original, work)?;
    let mandatory = &prepared.mandatory_point_stations;
    if !mandatory.is_empty()
        && !certify_mandatory_point_stations(
            sources,
            &original,
            &prepared.contracted,
            mandatory,
            work,
        )?
    {
        return Ok(None);
    }
    let mut missed_hosts = None;
    let (ordinal, targets) = if let Some((chart, synthetic, stations, forced)) = initial {
        let drawn = signed_grid_faces(sources, &chart, work)?;
        match review_station_hosts(
            &original,
            &drawn,
            &StationEvidence {
                forced,
                forced_wires: &chart.grid_forced_wires,
                mandatory,
                ..StationEvidence::new(&stations, &prepared.contracted)
            },
            work,
        )? {
            PeriodicHostReview::Accepted(()) => return Ok(Some((chart, synthetic, drawn))),
            PeriodicHostReview::Changed { ordinal, targets } => {
                let south = |f: &GlobalFaceTopology| {
                    let &pole = f.cut_interval_faces.first()?;
                    (f.count == 2 && Some(&pole) != f.cut_interval_faces.last()).then_some(pole)
                };
                missed_hosts = if !forced
                    && chart.grid_forced_wires.is_empty()
                    && let (Some(a), Some(b)) = (south(&original.faces), south(&drawn.faces))
                {
                    // Each native cut pins the same two pole faces, not the same
                    // numeric IDs. Incidence or another face needs full review.
                    prepared.unrepairable_host_extremes(
                        sources,
                        |i| {
                            Some(
                                (original.faces.source_point_host(i)? == a)
                                    != (drawn.faces.source_point_host(i)? == b),
                            )
                        },
                        work,
                    )?
                } else {
                    None
                };
                (Some(ordinal), targets)
            },
            PeriodicHostReview::Declined => return Ok(None),
        }
    } else {
        (None, targets)
    };
    let review =
        |chart: &NodedExactChart, stations: &[Option<QuotientNodeId>], bundled, work: &mut W| {
            let drawn = signed_grid_faces(sources, chart, work)?;
            Ok(
                match review_station_hosts(
                    &original,
                    &drawn,
                    &StationEvidence {
                        check_bundles: bundled,
                        mandatory,
                        ..StationEvidence::new(stations, &prepared.contracted)
                    },
                    work,
                )? {
                    PeriodicHostReview::Accepted(()) => PeriodicHostReview::Accepted(drawn),
                    PeriodicHostReview::Changed { ordinal, targets } => {
                        PeriodicHostReview::Changed { ordinal, targets }
                    },
                    PeriodicHostReview::Declined => PeriodicHostReview::Declined,
                },
            )
        };
    let mut deferred = DeferredPeriodicHosts::default();
    // The mandatory word has already failed. Give each shared schedule its
    // strict continuation, but park non-progressing children at this owner.
    if ordinal.is_some() {
        match sources.search_finite_periodic_words(
            &prepared,
            grid,
            false,
            missed_hosts,
            |chart, synthetic, stations, seed, _, work| {
                match review(&chart, &stations, true, work)? {
                    PeriodicHostReview::Accepted(drawn) => {
                        Ok(SharedWord::Accepted((chart, synthetic, drawn)))
                    },
                    PeriodicHostReview::Changed { ordinal, targets } if !targets.is_empty() => {
                        let result = sources.retry_signed_grid_route_from(
                            &prepared,
                            seed,
                            PeriodicRetryStart::Carriers {
                                first_conflict: Some(ordinal),
                                targets: &targets,
                            },
                            grid,
                            true,
                            &mut deferred,
                            |chart, stations, work| review(chart, stations, true, work),
                            work,
                        )?;
                        // A drained strict continuation (possibly with
                        // parked work) does not discharge this shared leaf.
                        Ok(result.map_or(SharedWord::Unsupported, SharedWord::Accepted))
                    },
                    PeriodicHostReview::Changed { .. } | PeriodicHostReview::Declined => {
                        Ok(SharedWord::Unsupported)
                    },
                }
            },
            work,
        )? {
            SharedWord::Accepted(result) => return Ok(Some(result)),
            SharedWord::Rejected | SharedWord::Unsupported | SharedWord::Deferred { .. } => {},
        }
    }
    let result = sources.retry_signed_grid_route_from(
        &prepared,
        &[],
        shared.map_or_else(
            || PeriodicRetryStart::Carriers {
                first_conflict: ordinal,
                targets: &targets,
            },
            PeriodicRetryStart::Compound,
        ),
        grid,
        true,
        &mut deferred,
        |chart, stations, work| review(chart, stations, false, work),
        work,
    )?;
    if result.is_some() {
        return Ok(result);
    }
    sources.resume_signed_grid_hosts(&prepared, grid, true, deferred, review, work)
}

/// One original source occurrence and the two faces of its native departure.
struct CrossingDeparture<'a> {
    edge: super::super::exact::SourceEdgeId,
    forward: bool,
    clock: &'a crate::geometry::ExactRational,
    sides: [GlobalFaceId; 2],
}

/// Verify the original authority for an independent point at a mandatory
/// transverse pin. Closed membership may only grow by the pinned carriers
/// bounding its original open host. Native review still checks the fan and
/// all open faces of the drawing.
fn certify_mandatory_point_stations(
    sources: &ExactGeographicChartInventory,
    original: &NativePeriodic,
    contracted: &ContractedIntervals,
    mandatory: &[Option<MandatoryPointStation>],
    work: &mut impl Work,
) -> Result<bool> {
    use super::super::exact::SourceRowId;

    #[derive(Clone, Copy)]
    struct Germ {
        ring: super::super::exact::SourceRingId,
        row: SourceRowId,
        authored: bool,
    }
    let NativePeriodic {
        quotient: a,
        keys,
        faces,
    } = original;
    let Some(support) =
        super::GlobalFaceRowOccupancy::grid_member_area_support(sources, a, faces, work)?
    else {
        return Ok(false);
    };
    let super::AreaState::Admitted { support, .. } = support else {
        return Ok(false);
    };
    let area = &support.face_rows;
    work.charge_product_into_error(keys.len(), 2)?;
    let mut native = vec![None; keys.len()];
    for (i, key) in keys.iter().enumerate() {
        if let QNodeKey::Source(node) = key {
            #[expect(
                clippy::indexing_slicing,
                reason = "the noded source key addresses its aligned source-to-native census"
            )]
            let image = &mut native[node.0 as usize];
            *image = Some(i);
        }
    }
    for (ordinal, anchor) in mandatory.iter().enumerate() {
        work.charge_into_error(1)?;
        let Some(station) = anchor else {
            continue;
        };
        let Some(host) = faces.source_point_host(ordinal) else {
            return Ok(false);
        };
        #[expect(
            clippy::indexing_slicing,
            reason = "the mandatory anchor was issued by this same original source-node census"
        )]
        let node = native[station.anchor().0 as usize];
        let Some(node) = node else {
            return Ok(false);
        };
        if let MandatoryPointStation::WireTerminal {
            source,
            at_end,
            other,
            ..
        } = *station
        {
            let [start, end] = a.source_edge_endpoints(source);
            let [terminal, opposite] = if at_end { [end, start] } else { [start, end] };
            let opposite = a.port(opposite).node;
            if !matches!(original.node_key(opposite), QNodeKey::Source(id) if *id == other) {
                return Ok(false);
            }
            let &[id] = a.node_fan(node) else {
                return Ok(false);
            };
            let departure = a.span_departure(id);
            let span = departure.span;
            let dart = departure.dart;
            let [owner] = &span.owners[..] else {
                return Ok(false);
            };
            let forward = departure.follows_source(owner);
            if dart.from_port != terminal
                || owner.source_edge != source
                || owner.ring_transition.is_some()
                || forward == at_end
                || (if at_end {
                    !owner.source_range.end.is_one()
                } else {
                    !owner.source_range.start.is_zero()
                })
                || faces.span_sides(span.id) != Some([host, host])
            {
                return Ok(false);
            }
            continue;
        }
        let path = matches!(station, MandatoryPointStation::ConfinedPath(_));
        if path || matches!(station, MandatoryPointStation::ConfinedFace(_)) {
            // Read the original closed support of the contracted station
            // from the surviving sides around its connected removed links.
            // Native embedding independently identifies the vanished host.
            let mut frontier = vec![node];
            let mut visited = std::collections::BTreeSet::new();
            let mut incident = Vec::new();
            let mut surviving_rings = Vec::new();
            while let Some(node) = frontier.pop() {
                work.charge_product_into_error(visited.len().max(1).ilog2() as usize + 1, 1)?;
                if !visited.insert(node) {
                    continue;
                }
                for &id in a.node_fan(node) {
                    work.charge_into_error(1)?;
                    let departure = a.span_departure(id);
                    let (dart, span) = (departure.dart, departure.span);
                    if let [owner] = &span.owners[..]
                        && contracted.covers(owner.source_edge, &owner.source_range, work)?
                    {
                        frontier.push(dart.to_node.0 as usize);
                    } else {
                        let Some(sides) = faces.span_sides(span.id) else {
                            return Ok(false);
                        };
                        if path {
                            let [owner] = &span.owners[..] else {
                                return Ok(false);
                            };
                            let Some(transition) = owner.ring_transition else {
                                return Ok(false);
                            };
                            surviving_rings.push(transition.ring);
                            // Multiple rims may bound one surviving sector. The
                            // contracted fan and directed range audit below must
                            // carry the point's single original host to that sector.
                        }
                        incident.extend(sides);
                    }
                }
            }
            if incident.is_empty() || incident.contains(&host) != path {
                return Ok(false);
            }
            let mut occupied_boundary = false;
            let mut gains = [None; 2];
            for (r, count) in area.row_interval_counts().enumerate() {
                work.charge_product_into_error(
                    incident.len().wrapping_add(1),
                    count.bit_width().max(1) as usize,
                )?;
                let row = SourceRowId(
                    u32::try_from(r).map_err(|_| crate::error::ResourceError::SizeOverflow)?,
                );
                occupied_boundary |=
                    area.contains(host, row) && incident.iter().any(|&f| !area.contains(f, row));
                let old = area.contains(host, row);
                let closed = incident.iter().any(|&f| area.contains(f, row));
                if old != closed {
                    if !path || old {
                        return Ok(false);
                    }
                    let Some(slot) = gains.iter_mut().find(|slot| slot.is_none()) else {
                        return Ok(false);
                    };
                    *slot = Some(row);
                }
            }
            if let [Some(first), Some(second)] = gains {
                // Every node in this original contraction tree maps to the
                // scalar's mandatory nonpolar literal. Gain closed support
                // only at a true alternating crossing with an authored pin,
                // and only for its two retained rim rows. The downstream
                // directed fan/face audit still verifies this host survives.
                let mut pinned_crossing = false;
                for node in visited {
                    work.charge_into_error(5)?;
                    let &[u, v, w, z] = a.node_fan(node) else {
                        continue;
                    };
                    let mut germs = [None; 4];
                    for (germ, id) in germs.iter_mut().zip([u, v, w, z]) {
                        let departure = a.span_departure(id);
                        let span = departure.span;
                        let [owner] = &span.owners[..] else {
                            break;
                        };
                        let Some(transition) = owner.ring_transition else {
                            break;
                        };
                        let row = sources.active_edge(owner.source_edge).row;
                        let forward = departure.follows_source(owner);
                        let authored = if forward {
                            owner.source_range.start.is_zero()
                        } else {
                            owner.source_range.end.is_one()
                        };
                        *germ = Some(Germ {
                            ring: transition.ring,
                            row,
                            authored,
                        });
                    }
                    let [Some(u), Some(v), Some(w), Some(z)] = germs else {
                        continue;
                    };
                    if [u, v, w, z].iter().any(|germ| germ.authored)
                        && u.ring == w.ring
                        && v.ring == z.ring
                        && u.ring != v.ring
                        && u.row == w.row
                        && v.row == z.row
                        && ((u.row == first && v.row == second)
                            || (u.row == second && v.row == first))
                    {
                        work.charge_product_into_error(surviving_rings.len(), 2)?;
                        if surviving_rings.contains(&u.ring) && surviving_rings.contains(&v.ring) {
                            pinned_crossing = true;
                            break;
                        }
                    }
                }
                if !pinned_crossing {
                    return Ok(false);
                }
            } else if gains[0].is_some() || (path && !occupied_boundary) {
                return Ok(false);
            }
            continue;
        }
        let fan @ [_, _, _, _] = a.node_fan(node) else {
            return Ok(false);
        };
        let mut runs = [const { None }; 4];
        for (slot, id) in runs.iter_mut().zip(fan.iter().copied()) {
            work.charge_into_error(1)?;
            let departure = a.span_departure(id);
            let span = departure.span;
            let [owner] = &span.owners[..] else {
                return Ok(false);
            };
            if owner.ring_transition.is_none() {
                return Ok(false);
            }
            let forward = departure.follows_source(owner);
            let clock = if forward {
                &owner.source_range.start
            } else {
                &owner.source_range.end
            };
            if clock.is_zero() || clock.is_one() {
                return Ok(false);
            }
            let Some(sides) = faces.span_sides(span.id) else {
                return Ok(false);
            };
            *slot = Some(CrossingDeparture {
                edge: owner.source_edge,
                forward,
                clock,
                sides,
            });
        }
        let [
            Some(first),
            Some(second),
            Some(opposite_first),
            Some(opposite_second),
        ] = runs
        else {
            unreachable!("verified native fan supplies all four departures");
        };
        if first.edge != opposite_first.edge
            || second.edge != opposite_second.edge
            || first.forward == opposite_first.forward
            || second.forward == opposite_second.forward
            || !first.clock.try_eq_with_work(opposite_first.clock, work)?
            || !second.clock.try_eq_with_work(opposite_second.clock, work)?
        {
            return Ok(false);
        }
        let crossing_edges = [first.edge, second.edge];
        let crossing_rows @ [first_row, last_row] =
            crossing_edges.map(|edge| sources.active_edge(edge).row);
        if first_row == last_row {
            return Ok(false);
        }
        let pairs = [
            first.sides,
            second.sides,
            opposite_first.sides,
            opposite_second.sides,
        ];
        let incident = pairs.as_flattened();
        let adjacent_host = incident.contains(&host);
        // A seam crossing already owns a signed slot on both carriers.
        // For the interior-to-boundary transfer, require the original host
        // on the occupied side of both rings and a horizontal carrier whose
        // complete image is confined to the crossing's snapped ordinate.
        if matches!(station, MandatoryPointStation::Crossing { seam: true, .. }) {
            let [first, second] = crossing_edges.map(|edge| sources.source_edge_points(edge));
            let horizontal = |[a, b]: [Point; 2]| same_topological_coordinate(a.y, b.y);
            if !adjacent_host
                || !crossing_rows.iter().all(|&row| area.contains(host, row))
                || !(horizontal(first) || horizontal(second))
            {
                return Ok(false);
            }
        }
        for (r, count) in area.row_interval_counts().enumerate() {
            work.charge_product_into_error(
                incident.len().wrapping_add(1),
                count.bit_width().max(1) as usize,
            )?;
            let row = SourceRowId(
                u32::try_from(r).map_err(|_| crate::error::ResourceError::SizeOverflow)?,
            );
            let contained = area.contains(host, row);
            let at_station = incident.iter().any(|&f| area.contains(f, row));
            let forced_boundary_gain =
                !contained && at_station && adjacent_host && crossing_rows.contains(&row);
            if contained != at_station && !forced_boundary_gain {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

#[cfg(test)]
/// A host mismatch is a negative only after exact source bundle and
/// global face correspondence are established for this particular word.
fn review_shared_word_native(
    sources: &ExactGeographicChartInventory,
    original: &NativePeriodic,
    chart: NodedExactChart,
    synthetic: Vec<bool>,
    stations: &[Option<QuotientNodeId>],
    work: &mut impl Work,
) -> Result<SharedWord<(NodedExactChart, Vec<bool>, NativePeriodic)>> {
    let drawn = signed_grid_faces(sources, &chart, work)?;
    let mut changed = None;
    if certify_station_embedding(
        original,
        &drawn,
        &StationEvidence {
            check_bundles: true,
            ..StationEvidence::new(stations, &ContractedIntervals::default())
        },
        &mut changed,
        work,
    )? {
        Ok(SharedWord::Accepted((chart, synthetic, drawn)))
    } else if changed.is_some() {
        Ok(SharedWord::Rejected)
    } else {
        Ok(SharedWord::Unsupported)
    }
}

fn review_periodic_candidate(
    ring_only: bool,
    original: &NativePeriodic,
    native: &NativePeriodic,
    stations: &[Option<QuotientNodeId>],
    work: &mut impl Work,
) -> Result<PeriodicHostReview<()>> {
    if ring_only && !transverse_periodic_fans(&original.quotient, work)? {
        return Ok(PeriodicHostReview::Declined);
    }
    review_station_hosts(
        original,
        native,
        &StationEvidence::new(stations, &ContractedIntervals::default()),
        work,
    )
}

/// A paired host mismatch can nominate original owners; an unpaired face
/// loss has no such witness and is not a proof that routing is impossible.
fn review_station_hosts(
    original: &NativePeriodic,
    native: &NativePeriodic,
    evidence: &StationEvidence<'_>,
    work: &mut impl Work,
) -> Result<PeriodicHostReview<()>> {
    let mut changed = None;
    if certify_station_embedding(original, native, evidence, &mut changed, work)? {
        return Ok(PeriodicHostReview::Accepted(()));
    }
    let Some((ordinal, expected, actual)) = changed else {
        return Ok(PeriodicHostReview::Declined);
    };
    let point = &native.quotient.source_point_bank(ordinal).point;
    let mut targets = Vec::new();
    for (span, sides) in native
        .quotient
        .spans
        .iter()
        .zip(&native.faces.span_global_faces)
    {
        work.charge_into_error(1)?;
        if evidence.check_bundles && span.owners.len() != 1 {
            continue;
        }
        if *sides != Some([expected, actual]) && *sides != Some([actual, expected]) {
            continue;
        }
        // Only a boundary piece reaching this longitude can separate the
        // two hosts here. Exact comparisons apply within this native cut.
        let [a, b] = span.ports.map(|port| &native.quotient.port(port).point.x);
        let a = a.try_cmp_with_work(&point.x, work)?;
        let b = b.try_cmp_with_work(&point.x, work)?;
        if a.is_eq() || b.is_eq() || a != b {
            let owner = span
                .owners
                .first()
                .expect("a native source span has an owner");
            targets.push(owner.source_edge);
        }
    }
    ordering::try_sort_with_work(&mut targets, work)?;
    work.charge_product_into_error(targets.len(), 1)?;
    targets.dedup();
    Ok(PeriodicHostReview::Changed { ordinal, targets })
}

/// After exact equality and monotone-ring admission, the native fan decides
/// whether a multi-ring contact is a distinct transverse crossing. More than
/// two ring incidences, touches, and shared spans are not granted authority.
fn transverse_periodic_fans(native: &QuotientFaces, work: &mut impl Work) -> Result<bool> {
    for fan in native.node_fans().rows() {
        work.charge_into_error(1)?;
        match fan {
            [] | [_, _] => {},
            [a, b, c, d] => {
                let rings = [a, b, c, d].map(|&dart| {
                    native
                        .span_departure(dart)
                        .span
                        .owners
                        .first()
                        .and_then(|owner| owner.ring_transition)
                        .map(|transition| transition.ring)
                });
                let [Some(a), Some(b), Some(c), Some(d)] = rings else {
                    return Ok(false);
                };
                if a != c || b != d || a == b {
                    return Ok(false);
                }
            },
            _ => return Ok(false),
        }
    }
    Ok(true)
}

/// One source occurrence and the native span whose bundle contains it.
#[derive(Clone, Copy)]
struct SourceUse<'a> {
    /// Native support and its complete coincident bundle.
    span: &'a ChartSpan,
    /// One directed occurrence of this span in the original source.
    owner: &'a QSpanOwner,
}

impl SourceUse<'_> {
    /// Incident faces in original source direction, not span order. The
    /// reviewer calls this only for intervals with two native face sides.
    fn directed_faces(self, faces: &GlobalFaceTopology) -> [GlobalFaceId; 2] {
        let [left, right] = faces
            .span_sides(self.span.id)
            .expect("a proper signed span has two global face sides");
        if self.owner.reversed {
            [right, left]
        } else {
            [left, right]
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::{GeographicFrame, GeographicInputs};
    use crate::geometry::ExactRational;
    use crate::geometry::topology::grid_recovery::GridWork;
    use crate::io::parse_wkt;

    #[test]
    fn chart_grid_shared_word_exhaustion_distinguishes_missing_proof_and_work() {
        let frame = GeographicFrame::crs84();
        let grid = PlanarGrid::new((1., 1.), (0., 0.));
        for occupied in [false, true] {
            let mut shapes = vec![
                "POLYGON((0 70.25,2 71.25,90 78,180 78,-90 70.25,0 70.25))",
                "LINESTRING(0 70.25,2 71.25)",
                "POINT(14.4 72.125)",
            ];
            if occupied {
                shapes.push("POINT(1.25 71.125)");
            }
            let shapes = shapes
                .into_iter()
                .map(|wkt| parse_wkt(wkt).unwrap())
                .collect::<Vec<_>>();
            let inputs = GeographicInputs::try_from_shapes(frame, shapes.iter()).unwrap();
            let work = &mut GridWork::new("Chart bounded schedule class", 500_000);
            let sources = ExactGeographicChartInventory::collect_grid_nonareal_views(
                frame,
                inputs.views().iter().copied(),
                grid,
                work,
            )
            .unwrap();
            let Some(super::super::super::exact::PeriodicGridRoute::Ready {
                proof: PeriodicRouteProof::Moved { prepared, .. },
                ..
            }) = sources
                .moved_signed_grid_chart(grid, true, &[], work)
                .unwrap()
            else {
                panic!("a signed source word");
            };
            // The singleton rim carrier 2..90 reaches the failed point's
            // meridian. Even a known wrong host cannot rule out a continuation.
            assert!(
                prepared
                    .unrepairable_host_extremes(&sources, |_| Some(true), work)
                    .unwrap()
                    .is_none()
            );
            let original = signed_grid_faces(&sources, &prepared.original, work).unwrap();
            let mut visited = 0;
            let outcome = sources
                .search_finite_periodic_words(
                    &prepared,
                    grid,
                    false,
                    None,
                    |chart, synthetic, stations, _, _, work| {
                        visited += 1;
                        review_shared_word_native(
                            &sources, &original, chart, synthetic, &stations, work,
                        )
                    },
                    work,
                )
                .unwrap();
            if occupied {
                // An independently occupied optional literal still needs
                // its own native incidence proof in this word class.
                assert!(matches!(outcome, SharedWord::Unsupported));
                assert_eq!(visited, 0);
            } else {
                // The sole optional visit at (1,71) cannot repair a host
                // between x2 and x90, where this bounded class never edits.
                assert!(matches!(outcome, SharedWord::Rejected));
                assert_eq!(visited, 1);
                let error = sources
                    .search_finite_periodic_words(
                        &prepared,
                        grid,
                        false,
                        None,
                        |_, _, _, _, _, _| Ok(SharedWord::<()>::Rejected),
                        &mut GridWork::new("Chart bounded schedule refused debit", 0),
                    )
                    .err()
                    .expect("a real unpaid debit");
                assert!(matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(
                        crate::geometry::GeometryErrorKind::GeographicGridWorkLimit { .. }
                    )
                ));
            }
        }
    }

    #[test]
    fn chart_grid_contracted_fan_sews_a_cut_and_rejects_a_wrong_rotation() {
        let frame = GeographicFrame::crs84();
        let shapes = [
            "POLYGON((31 72,37 72,37 76,32 76,31.96875 75.875,31.9375 75.75,31 72))",
            "POLYGON((30 77.765625,33 74.765625,35 78,30 77.765625))",
        ]
        .map(|wkt| parse_wkt(wkt).unwrap());
        let inputs = GeographicInputs::try_from_shapes(frame, shapes.iter()).unwrap();
        let grid = PlanarGrid::new((1., 1.), (0., 0.));
        let work = &mut GridWork::new("Chart contracted fan across a native cut", 500_000);
        let sources = ExactGeographicChartInventory::collect_grid_nonareal_views(
            frame,
            inputs.views().iter().copied(),
            grid,
            work,
        )
        .unwrap();
        let Some(super::super::super::exact::PeriodicGridRoute::Ready {
            chart,
            proof:
                PeriodicRouteProof::Moved {
                    prepared,
                    stations,
                    forced: false,
                },
            ..
        }) = sources
            .moved_signed_grid_chart(grid, true, &[], work)
            .unwrap()
        else {
            panic!("a source-qualified tree and literal word");
        };
        let site = crate::geometry::PointKey::new(crate::geometry::Point::new_raw_xy(32., 76.));
        let choices = chart.grid_field_choices.at(site, work).unwrap();
        assert!(!choices.is_empty());
        assert!(
            choices
                .iter()
                .all(|entry| entry.2 == ExactRational::from_f64(0.5))
        );
        assert!(choices.iter().all(|entry| entry.1 == choices[0].1));
        // This cut intersects a removed link at y=75.84375, not at an
        // authored vertex. The two signed ports are one native Q node.
        let cut = ExactRational::from_f64(31.960_937_5);
        let (ports, keys) = super::super::cut_chart::make_cut_chart_with_work(
            frame,
            &sources,
            &prepared.original,
            &cut,
            work,
        )
        .unwrap();
        let native = QuotientFaces::build_with_work(frame, ports, work).unwrap();
        let id = keys
            .iter()
            .position(|key| *key == QNodeKey::Cut(ExactRational::from_f64(75.84375)))
            .unwrap();
        assert_eq!(
            (
                native.node_port_ids(QNodeId(id as u32)).unwrap().len(),
                native.node_fan(id).len()
            ),
            (2, 2)
        );
        let faces = super::super::global_faces::signed_grid_faces(frame, &native, work).unwrap();
        let original = NativePeriodic {
            quotient: native,
            keys,
            faces,
        };
        let mut drawn = signed_grid_faces(&sources, &chart, work).unwrap();
        let check = |drawn: &NativePeriodic, work: &mut GridWork| {
            certify_station_embedding(
                &original,
                drawn,
                &StationEvidence::new(&stations, &prepared.contracted),
                &mut None,
                work,
            )
            .unwrap()
        };
        assert!(check(&drawn, work));

        let fused = prepared
            .original
            .nodes
            .iter()
            .find(|n| {
                let key = super::super::super::exact::ExactQuotientKey::Coordinate(
                    super::super::ExactChartPoint::from_rationals(
                        ExactRational::from_f64(32.),
                        ExactRational::from_f64(76.),
                    ),
                );
                super::super::super::exact::compare_quotient_keys_with_work(&n.key, &key, work)
                    .unwrap()
                    .is_eq()
            })
            .unwrap()
            .id;
        let image = stations[fused.0 as usize].unwrap();
        let node = drawn
            .keys
            .iter()
            .position(|key| *key == QNodeKey::Source(image))
            .unwrap();
        assert_eq!(drawn.quotient.node_fan(node).len(), 4);
        // Keep the identical darts, intervals and faces, but give the two
        // owners the wrong sector order at the candidate's fused node.
        drawn
            .quotient
            .fans
            .row_mut(node)
            .first_chunk_mut::<2>()
            .unwrap()
            .swap(0, 1);
        assert!(!check(&drawn, work));
    }
}
