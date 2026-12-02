//! Certify the original station fans and open-face correspondence of a drawn route.
//!
//! Common source intervals bind original and drawn spans without assuming equal
//! native component or face IDs. Only a proved contraction may omit an interval.

use super::super::super::exact::SourceEdgeId;
use super::super::{ChartSpanId, QDartId, QSpanOwner};
use super::face_correspondence::{FaceCorrespondence, StationFaceClasses, confined_sewn_face};
use super::{
    ContractedIntervals, ForcedWireInterval, GlobalFaceId, MandatoryPointStation, NativePeriodic,
    PolarTransfer, QNodeKey, QuotientFaces, QuotientNodeId, Result, SourceUse, Work, ordering,
    take_polar_point,
};

/// Membership in the contraction selected for the original rotation.
#[derive(Default)]
struct ContractedSpans {
    /// Empty when there is no contraction; otherwise one entry per native span.
    mask: Vec<bool>,
}

impl ContractedSpans {
    /// Decline a partial bundle removal; all coincident occurrences must agree.
    fn build(
        native: &QuotientFaces,
        contracted: &ContractedIntervals,
        work: &mut impl Work,
    ) -> Result<Option<Self>> {
        let mut mask = Vec::new();
        if !contracted.is_empty() {
            for span in &native.spans {
                work.charge_into_error(1)?;
                let (mut remove, mut keep) = (false, false);
                for owner in &span.owners {
                    work.charge_into_error(1)?;
                    if contracted.covers(owner.source_edge, &owner.source_range, work)? {
                        remove = true;
                    } else {
                        keep = true;
                    }
                }
                if remove && keep {
                    return Ok(None);
                }
                mask.push(remove);
            }
        }
        Ok(Some(Self { mask }))
    }

    /// The span ID must come from the same original rotation as the mask.
    #[expect(
        clippy::indexing_slicing,
        reason = "a nonempty mask contains one entry per original span"
    )]
    fn contains(&self, span: ChartSpanId) -> bool {
        !self.mask.is_empty() && self.mask[span.0 as usize]
    }
}

/// Require the same source bundle and directed clock correspondence on
/// one positive interval of the native common refinement. The spans may
/// have distinct cut clocks; compare the maps, not their full ranges.
fn same_original_bundle(
    left: &[QSpanOwner],
    right: &[QSpanOwner],
    [a, b]: [&QSpanOwner; 2],
    forced_wires: &[ForcedWireInterval],
    work: &mut impl Work,
) -> Result<bool> {
    let mut retained = Vec::new();
    if !forced_wires.is_empty() {
        for owner in right {
            work.charge_into_error(1)?;
            if !ForcedWireInterval::covers(
                forced_wires,
                owner.source_edge,
                &owner.source_range,
                work,
            )? {
                retained.push(owner);
            }
        }
    }
    let kept = if forced_wires.is_empty() {
        right.len()
    } else {
        retained.len()
    };
    if left.len() != kept {
        return Ok(false);
    }
    if left.len() == 1 {
        return Ok(true);
    }
    let lo = if a
        .source_range
        .start
        .try_cmp_with_work(&b.source_range.start, work)?
        .is_lt()
    {
        &b.source_range.start
    } else {
        &a.source_range.start
    };
    let hi = if a
        .source_range
        .end
        .try_cmp_with_work(&b.source_range.end, work)?
        .is_lt()
    {
        &a.source_range.end
    } else {
        &b.source_range.end
    };
    let relative = |base: &QSpanOwner, work: &mut _| -> Result<[_; 2]> {
        let range = &base.source_range;
        let (from, to) = if base.reversed {
            (&range.end, &range.start)
        } else {
            (&range.start, &range.end)
        };
        let width = to.try_subtract_with_work(from, work)?;
        Ok([
            lo.try_subtract_with_work(from, work)?
                .try_quotient_with_work(&width, work)?,
            hi.try_subtract_with_work(from, work)?
                .try_quotient_with_work(&width, work)?,
        ])
    };
    let al = relative(a, work)?;
    let bl = relative(b, work)?;
    let one = crate::geometry::ExactRational::one();
    let on_owner =
        |owner: &QSpanOwner, local: &[crate::geometry::ExactRational; 2], work: &mut _| {
            if owner.reversed {
                owner.source_range.compose_with_work(
                    &one.try_subtract_with_work(&local[0], work)?,
                    &one.try_subtract_with_work(&local[1], work)?,
                    work,
                )
            } else {
                owner
                    .source_range
                    .compose_with_work(&local[0], &local[1], work)
            }
        };
    // Native span construction orders the participating occurrences by
    // original source ID and range, independent of the span spelling.
    for (left, right) in left.iter().zip(
        right
            .iter()
            .filter(|_| forced_wires.is_empty())
            .chain(retained),
    ) {
        work.charge_into_error(1)?;
        if left.source_edge != right.source_edge
            || (left.reversed != a.reversed) != (right.reversed != b.reversed)
        {
            return Ok(false);
        }
        let x = on_owner(left, &al, work)?;
        let y = on_owner(right, &bl, work)?;
        if !x.start.try_eq_with_work(&y.start, work)? || !x.end.try_eq_with_work(&y.end, work)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn same_cyclic_rotation<T: PartialEq>(original: &[T], drawn: &[T]) -> bool {
    original.len() == drawn.len()
        && (original.is_empty()
            || drawn
                .iter()
                .position(|dart| Some(dart) == original.first())
                .is_some_and(|shift| {
                    original
                        .iter()
                        .zip(drawn.iter().cycle().skip(shift))
                        .all(|(a, b)| a == b)
                }))
}

/// Walk the boundary of an original source tree in native rotation order.
/// At an internal dart continue after its twin: both signed spellings of a
/// computational split already meet at their shared Q node.
fn contracted_exterior(
    original: &QuotientFaces,
    removed: &ContractedSpans,
    seed: QDartId,
    expected: usize,
    work: &mut impl Work,
) -> Result<Option<Vec<QDartId>>> {
    let rotation = original.rotation();
    let mut exterior = vec![seed];
    let mut dart = seed;
    loop {
        work.charge_into_error(1)?;
        let next = rotation.next_departure(dart);
        if next == seed {
            break;
        }
        if removed.contains(original.dart(next).span) {
            dart = QDartId(next.0 ^ 1);
        } else {
            if exterior.len() == expected {
                return Ok(None);
            }
            exterior.push(next);
            dart = next;
        }
    }
    Ok((exterior.len() == expected).then_some(exterior))
}

/// Image of an admitted original station in the candidate source chart.
#[expect(
    clippy::indexing_slicing,
    reason = "the station ledger has one entry per original source node"
)]
const fn station_image(
    stations: &[Option<QuotientNodeId>],
    original: QuotientNodeId,
) -> Option<QuotientNodeId> {
    stations[original.0 as usize]
}

/// Original-to-drawn station images and the source receipts this review may use.
pub(super) struct StationEvidence<'a> {
    /// Drawn source node for each admitted original node.
    pub(super) stations: &'a [Option<QuotientNodeId>],
    /// Source intervals proved to collapse as a whole.
    pub(super) contracted: &'a ContractedIntervals,
    /// Admit the proved forced-area class unions instead of requiring distinct faces.
    pub(super) forced: bool,
    /// Wire intervals with an independently proved host transfer.
    pub(super) forced_wires: &'a [ForcedWireInterval],
    /// Require that matched common intervals also preserve their full owner bundle.
    pub(super) check_bundles: bool,
    /// Original point sources with a covered station receipt, in source-point order.
    pub(super) mandatory: &'a [Option<MandatoryPointStation>],
    /// Receipted endpoints of original wires, outside the point inventory.
    pub(super) wire_stations: &'a [MandatoryPointStation],
    /// Point or dart occurrences already qualified by the polar proof.
    pub(super) polar_transfer: Option<PolarTransfer<'a>>,
}

impl<'a> StationEvidence<'a> {
    /// Compare station fans and faces with only the named original contractions.
    pub(super) const fn new(
        stations: &'a [Option<QuotientNodeId>],
        contracted: &'a ContractedIntervals,
    ) -> Self {
        Self {
            stations,
            contracted,
            forced: false,
            forced_wires: &[],
            check_bundles: false,
            mandatory: &[],
            wire_stations: &[],
            polar_transfer: None,
        }
    }
}

/// Compare physical vertex rotation and sewn faces on the common refinement
/// of directed source intervals. Different representation cuts are allowed;
/// neither local nor global numeric face IDs carry correspondence.
pub(super) fn certify_station_embedding<W: Work>(
    original: &NativePeriodic,
    drawn: &NativePeriodic,
    evidence: &StationEvidence<'_>,
    changed_host: &mut Option<(usize, GlobalFaceId, GlobalFaceId)>,
    work: &mut W,
) -> Result<bool> {
    let StationEvidence {
        stations,
        contracted,
        forced,
        forced_wires,
        check_bundles,
        mandatory,
        wire_stations,
        polar_transfer,
    } = *evidence;
    let NativePeriodic {
        quotient: a,
        keys: a_keys,
        faces: a_faces,
    } = original;
    let NativePeriodic {
        quotient: b,
        keys: b_keys,
        faces: b_faces,
    } = drawn;
    let a_classes = StationFaceClasses::build(a, a_faces, forced, work)?;
    let b_classes = StationFaceClasses::build(b, b_faces, forced, work)?;
    let count = a_classes.count();
    let drawn_count = b_classes.count();
    let labels = |native: &QuotientFaces,
                  darts: &[QDartId],
                  ring_only: bool,
                  candidate: bool,
                  work: &mut W|
     -> Result<Vec<Vec<(SourceEdgeId, bool)>>> {
        let mut labels = Vec::new();
        for &id in darts {
            if candidate && polar_transfer.and_then(|transfer| transfer.dart) == Some(id) {
                continue;
            }
            let departure = native.span_departure(id);
            let span = departure.span;
            let mut owners = Vec::new();
            for owner in &span.owners {
                let forward = departure.follows_source(owner);
                if ring_only && owner.ring_transition.is_none() {
                    continue;
                }
                if candidate && owner.ring_transition.is_none() && !forced_wires.is_empty() {
                    work.charge_into_error(1)?;
                    if ForcedWireInterval::covers(
                        forced_wires,
                        owner.source_edge,
                        &owner.source_range,
                        work,
                    )? {
                        continue;
                    }
                    // The other germ of a receipted endpoint is only
                    // projected out of this fan, not its open host. A new
                    // shared branch cannot borrow the private exit rule.
                    if span.owners.len() == 1
                        && ForcedWireInterval::starts_at(
                            forced_wires,
                            owner.source_edge,
                            if forward {
                                &owner.source_range.start
                            } else {
                                &owner.source_range.end
                            },
                            !forward,
                            work,
                        )?
                    {
                        continue;
                    }
                }
                owners.push((owner.source_edge, forward));
            }
            if !owners.is_empty() {
                labels.push(owners);
            }
        }
        Ok(labels)
    };
    let Some(removed) = ContractedSpans::build(a, contracted, work)? else {
        return Ok(false);
    };
    let lost = if contracted.needs_lost_face() {
        if forced {
            return Ok(false);
        }
        let Some(face) = confined_sewn_face(a, mandatory, a_faces, &removed.mask, work)? else {
            return Ok(false);
        };
        Some(face)
    } else {
        None
    };
    if drawn_count.checked_add(usize::from(lost.is_some())) != Some(count) {
        return Ok(false);
    }
    work.charge_product_into_error(b_keys.len(), 2)?;
    let mut target = vec![None; b_keys.len()];
    for (i, key) in b_keys.iter().enumerate() {
        if let QNodeKey::Source(id) = key {
            let Some(slot) = target.get_mut(id.0 as usize) else {
                return Ok(false);
            };
            *slot = Some(i);
        }
    }
    let mut backed = Vec::new();
    for (receipt, endpoint) in mandatory
        .iter()
        .flatten()
        .map(|r| (r, false))
        .chain(wire_stations.iter().map(|r| (r, true)))
    {
        work.charge_into_error(1)?;
        if let MandatoryPointStation::BackedVisit { point, owners } = *receipt {
            if backed.is_empty() {
                work.charge_product_into_error(stations.len(), 1)?;
                backed.resize(stations.len(), None);
            }
            let Some(slot) = backed.get_mut(point.0 as usize) else {
                return Ok(false);
            };
            if slot
                .replace((owners, endpoint))
                .is_some_and(|p| p != (owners, endpoint))
            {
                return Ok(false);
            }
        }
    }
    let mut terminal_germs = std::collections::BTreeSet::new();
    let mut fused = std::collections::BTreeMap::<_, (Option<QDartId>, usize)>::new();
    for (i, key) in a_keys.iter().enumerate() {
        work.charge_into_error(1)?;
        let afan = a.node_fan(i);
        let internal = |d: &QDartId| removed.contains(a.dart(*d).span);
        let in_cluster = if removed.mask.is_empty() {
            false
        } else {
            work.charge_product_into_error(afan.len(), 1)?;
            afan.iter().any(&internal)
        };
        let QNodeKey::Source(id) = key else {
            // The cut builder has already sewn both spellings. A split on
            // a removed span only subdivides the cluster, never adds a sector.
            if in_cluster && (afan.len() != 2 || !afan.iter().all(&internal)) {
                return Ok(false);
            }
            continue;
        };
        let Some(dst) = station_image(stations, *id) else {
            if in_cluster {
                return Ok(false);
            }
            continue;
        };
        let Some(dst) = target.get(dst.0 as usize).copied().flatten() else {
            return Ok(false);
        };
        if let Some(source) = contracted.wire_at(*id, work)? {
            let [old] = afan else {
                return Ok(false);
            };
            let germ = |q: &QuotientFaces, id: QDartId| {
                let departure = q.span_departure(id);
                let span = departure.span;
                let [owner] = &span.owners[..] else {
                    return None;
                };
                (owner.source_edge == source && owner.ring_transition.is_none())
                    .then_some(departure.follows_source(owner))
            };
            let Some(direction) = germ(a, *old) else {
                return Ok(false);
            };
            let mut match_id = None;
            for &dart in b.node_fan(dst) {
                work.charge_into_error(1)?;
                if germ(b, dart) == Some(direction) && match_id.replace(dart).is_some() {
                    return Ok(false);
                }
            }
            let Some(dart) = match_id else {
                return Ok(false);
            };
            work.charge_into_error(u64::from(terminal_germs.len().max(1).ilog2()) + 1)?;
            if !terminal_germs.insert((dst, dart.0)) {
                return Ok(false);
            }
            continue;
        }
        if in_cluster {
            work.charge_product_into_error(fused.len().max(1).ilog2() as usize + 1, 1)?;
            let (seed, count) = fused.entry(dst).or_default();
            work.charge_product_into_error(afan.len(), 1)?;
            for &dart in afan.iter().filter(|d| !internal(d)) {
                *seed = Some(dart);
                // Every directed original dart belongs to one fan.
                *count = count.wrapping_add(1);
            }
            continue;
        }
        let bfan = b.node_fan(dst);
        work.charge_product_into_error(bfan.len(), 1)?;
        if let Some((owners, endpoint)) = backed.get(id.0 as usize).copied().flatten() {
            if forced {
                return Ok(false);
            }
            let label = |q: &QuotientFaces, id: QDartId| {
                let departure = q.span_departure(id);
                let span = departure.span;
                let [owner] = &span.owners[..] else {
                    return None;
                };
                owner
                    .ring_transition
                    .is_none()
                    .then_some((owner.source_edge, departure.follows_source(owner)))
            };
            let (u, v) = if endpoint {
                // The whole directed wire rotation survives in one open
                // sector, established below by the span correspondence.
                if afan.is_empty() || afan.len().checked_add(2) != Some(bfan.len()) {
                    return Ok(false);
                }
                work.charge_product_into_error(afan.len(), 4)?;
                let originals = afan
                    .iter()
                    .map(|&id| label(a, id))
                    .collect::<Option<Vec<_>>>();
                let Some(originals) = originals else {
                    return Ok(false);
                };
                let mut drawn = Vec::new();
                let mut rim = [None; 2];
                let mut vacant = rim.as_mut_slice();
                for &id in bfan {
                    if let Some(germ) = label(b, id) {
                        drawn.push(germ);
                    } else if let Some((slot, rest)) = vacant.split_first_mut() {
                        *slot = Some(id);
                        vacant = rest;
                    } else {
                        return Ok(false);
                    }
                }
                let [Some(u), Some(v)] = rim else {
                    return Ok(false);
                };
                work.charge_product_into_error(originals.len(), drawn.len())?;
                if !same_cyclic_rotation(&originals, &drawn) {
                    return Ok(false);
                }
                (u, v)
            } else {
                let ([], [u, v]) = (afan, bfan) else {
                    return Ok(false);
                };
                (*u, *v)
            };
            let directions = |id: QDartId, work: &mut W| -> Result<Option<[Option<bool>; 2]>> {
                let departure = b.span_departure(id);
                let span = departure.span;
                work.charge_product_into_error(span.owners.len(), 1)?;
                if span.owners.len() != owners.into_iter().flatten().count() {
                    return Ok(None);
                }
                let mut directions = [None; 2];
                for owner in &span.owners {
                    let Some((_, direction)) = owners
                        .iter()
                        .zip(&mut directions)
                        .find(|(id, _)| **id == Some(owner.source_edge))
                    else {
                        return Ok(None);
                    };
                    if owner.ring_transition.is_none()
                        || direction.replace(departure.follows_source(owner)).is_some()
                    {
                        return Ok(None);
                    }
                }
                Ok(Some(directions))
            };
            let (Some(from), Some(to)) = (directions(u, work)?, directions(v, work)?) else {
                return Ok(false);
            };
            if from.map(|d| d.map(|d| !d)) != to {
                return Ok(false);
            }
            continue;
        }
        let contracted_line = forced
            && bfan
                .iter()
                .any(|&d| b.span_departure(d).span.owners.len() > 1);
        let from = labels(a, afan, contracted_line, false, work)?;
        let to = labels(b, bfan, contracted_line, true, work)?;
        // Only a real original leaf whose outgoing interval starts at this
        // attachment can transfer its endpoint to an existing rim fan.
        if !forced_wires.is_empty()
            && let &[id] = afan
        {
            let departure = a.span_departure(id);
            let span = departure.span;
            if let [owner] = &span.owners[..] {
                let forward = departure.follows_source(owner);
                let clock = if forward {
                    &owner.source_range.start
                } else {
                    &owner.source_range.end
                };
                if ForcedWireInterval::starts_at(
                    forced_wires,
                    owner.source_edge,
                    clock,
                    forward,
                    work,
                )? {
                    continue;
                }
            }
        }
        // Compare bundled labels rather than a flattened list of owners.
        for owners in from.iter().chain(&to) {
            work.charge_product_into_error(owners.len(), 2)?;
        }
        if !same_cyclic_rotation(&from, &to) {
            return Ok(false);
        }
    }
    for (dst, (seed, count)) in fused {
        work.charge_into_error(1)?;
        let Some(seed) = seed else {
            return Ok(false);
        };
        let mut filtered = Vec::new();
        let mut bfan = b.node_fan(dst);
        if !terminal_germs.is_empty() {
            for &dart in bfan {
                work.charge_into_error(u64::from(terminal_germs.len().max(1).ilog2()) + 1)?;
                if !terminal_germs.remove(&(dst, dart.0)) {
                    filtered.push(dart);
                }
            }
            bfan = &filtered;
        }
        if bfan.len() != count {
            return Ok(false);
        }
        let Some(exterior) = contracted_exterior(a, &removed, seed, count, work)? else {
            return Ok(false);
        };
        let from = labels(a, &exterior, false, false, work)?;
        let to = labels(b, bfan, false, true, work)?;
        for owners in from.iter().chain(&to) {
            work.charge_product_into_error(owners.len(), 2)?;
        }
        if !same_cyclic_rotation(&from, &to) {
            return Ok(false);
        }
    }
    if !terminal_germs.is_empty() {
        return Ok(false);
    }
    let left_order = ordered_source_uses(a, &removed, work)?;
    let right_order = ordered_source_uses(b, &ContractedSpans::default(), work)?;
    work.charge_product_into_error(count, 2)?;
    let mut face_map = FaceCorrespondence::new(a_classes, b_classes, lost);
    let mut attached_hosts = Vec::new();
    let (mut left, mut right) = (left_order.as_slice(), right_order.as_slice());
    while let ([x, left_tail @ ..], [y, right_tail @ ..]) = (left, right) {
        work.charge_into_error(1)?;
        let [sx, sy] = [x.owner, y.owner];
        if sx.source_edge != sy.source_edge
            || !sx
                .source_range
                .start
                .try_cmp_with_work(&sy.source_range.end, work)?
                .is_lt()
            || !sy
                .source_range
                .start
                .try_cmp_with_work(&sx.source_range.end, work)?
                .is_lt()
        {
            return Ok(false);
        }
        // A private contraction has no authority to change even part of
        // another source's bundle. Compare every matched open interval;
        // fan equality by itself only checks at retained stations.
        if ForcedWireInterval::covers(forced_wires, sy.source_edge, &sy.source_range, work)? {
            if x.span.owners.len() != 1
                || sx.ring_transition.is_some()
                || sy.ring_transition.is_some()
                || y.span.owners.len() < 2
            {
                return Ok(false);
            }
            let [old, same] = x.directed_faces(a_faces);
            let sides @ [start, end] = y.directed_faces(b_faces);
            if old != same || start == end {
                return Ok(false);
            }
            attached_hosts.push((old, sides));
        } else {
            if (check_bundles || !contracted.is_empty() || !forced_wires.is_empty())
                && !same_original_bundle(
                    &x.span.owners,
                    &y.span.owners,
                    [sx, sy],
                    forced_wires,
                    work,
                )?
            {
                return Ok(false);
            }
            // The legacy all-private forced class retains its original
            // rule. In the mixed class all other open spans are unchanged.
            if !(forced && sy.ring_transition.is_none() && y.span.owners.len() > 1) {
                for (x, y) in x
                    .directed_faces(a_faces)
                    .into_iter()
                    .zip(y.directed_faces(b_faces))
                {
                    if !face_map.observe(x, y) {
                        return Ok(false);
                    }
                }
            }
        }
        let end = sx
            .source_range
            .end
            .try_cmp_with_work(&sy.source_range.end, work)?;
        if !end.is_gt() {
            left = left_tail;
        }
        if !end.is_lt() {
            right = right_tail;
        }
    }
    if !left.is_empty() || !right.is_empty() {
        return Ok(false);
    }
    drop((left_order, right_order));
    for (x, y) in [
        (
            a_faces.cut_interval_faces.first(),
            b_faces.cut_interval_faces.first(),
        ),
        (
            a_faces.cut_interval_faces.last(),
            b_faces.cut_interval_faces.last(),
        ),
    ] {
        let (Some(&x), Some(&y)) = (x, y) else {
            return Ok(false);
        };
        if !face_map.observe(x, y) {
            return Ok(false);
        }
    }
    work.charge_product_into_error(count, 2)?;
    if !face_map.is_complete() {
        return Ok(false);
    }
    for (host, sides) in attached_hosts {
        work.charge_into_error(1)?;
        if !face_map.expects_any(host, sides) {
            return Ok(false);
        }
    }
    // The shared native host sweep already located every isolated root.
    // Those hosts must agree under the independently established face map;
    // None means incident and was verified by the directed station/fan proof.
    let mut point_ordinals = PolarTransfer::point_ordinals(polar_transfer);
    for (ordinal, (&from, &to)) in a_faces
        .source_point_faces
        .iter()
        .zip(&b_faces.source_point_faces)
        .enumerate()
    {
        work.charge_into_error(1)?;
        if take_polar_point(&mut point_ordinals, ordinal) {
            continue;
        }
        if let Some(station) = mandatory.get(ordinal).copied().flatten() {
            let pin = station_image(stations, station.anchor());
            let node = b.source_point_bank(ordinal).node;
            if forced
                || from.is_none()
                || (matches!(station, MandatoryPointStation::ConfinedFace(_)) && from != lost)
                || to.is_some()
                || !matches!(drawn.node_key(node), QNodeKey::Source(id) if Some(*id)==pin)
            {
                return Ok(false);
            }
            if matches!(station, MandatoryPointStation::ConfinedPath(_)) {
                let Some(host) = from.and_then(|face| face_map.image(face)) else {
                    return Ok(false);
                };
                let mut adjacent = false;
                for &dart in b.node_fan(node.0 as usize) {
                    work.charge_into_error(1)?;
                    let Some(sides) = b_faces.span_sides(b.dart(dart).span) else {
                        return Ok(false);
                    };
                    adjacent |= face_map.touches_drawn_class(host, sides);
                }
                if !adjacent {
                    return Ok(false);
                }
            }
            continue;
        }
        if !face_map.agrees(from, to) {
            if !forced {
                *changed_host = from
                    .and_then(|host| face_map.native_image(host))
                    .zip(to)
                    .map(|(a, b)| (ordinal, a, b));
            }
            return Ok(false);
        }
    }
    Ok(true)
}

/// Sort surviving occurrences by source and increasing source clock. An empty
/// removal mask means no spans were contracted on this side of the comparison.
fn ordered_source_uses<'a>(
    native: &'a QuotientFaces,
    removed: &ContractedSpans,
    work: &mut impl Work,
) -> Result<Vec<SourceUse<'a>>> {
    let mut order = Vec::new();
    for span in &native.spans {
        work.charge_product_into_error(span.owners.len(), 1)?;
        if removed.contains(span.id) {
            continue;
        }
        order.extend(span.owners.iter().map(|owner| SourceUse { span, owner }));
    }
    ordering::try_sort_by_with_work(&mut order, work, |x, y, work| {
        let [x, y] = [x.owner, y.owner];
        if x.source_edge == y.source_edge {
            x.source_range
                .start
                .try_cmp_with_work(&y.source_range.start, work)
        } else {
            Ok(x.source_edge.cmp(&y.source_edge))
        }
    })?;
    Ok(order)
}
