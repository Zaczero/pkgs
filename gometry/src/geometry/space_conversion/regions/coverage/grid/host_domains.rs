//! Host obligations restricted by the same current selected native geometry.
//!
//! The source domain decides which intervals and singleton uses survive.
//! Current mixed input ancestry and connected original faces decide their
//! hosts. Neither a field-only port nor an empty native index selects geometry.

use std::cell::OnceCell;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;

use super::{HostUseIndex, JointRenderDrawing, PreparedBoundedGrid, RenderHostCheck};
use crate::error::Result;
use crate::geometry::ExactRational;
use crate::geometry::embedding_completion::rounding::PlanarInputCells as _;
use crate::geometry::graph::CellTopology as _;
use crate::geometry::space_conversion::regions::coverage::interfaces::{
    OriginalCoverageFace, OriginalHostFaces, OriginalHostGerm,
};
use crate::geometry::space_conversion::regions::coverage::rendering::hosts::{
    self, DirectedGerm, GermFragment, OriginalAuthority, OriginalFaceAssignment,
};
use crate::geometry::space_conversion::regions::source_location::{
    OriginalCartesianRootDomain, OriginalGeometryLocation, OriginalNativeDomain,
    OriginalSphericalRootDomain, SurvivingNativeSpan, SurvivingNativeUse, SurvivingRootUse,
};
use crate::geometry::space_conversion::regions::source_view::OriginalNativeInterval;
use crate::geometry::topology::SphericalCarrierStation;

/// One separating axis on the common target sheet and its original exterior germ.
pub(super) struct MeridianExterior {
    axis: ExactRational,
    side: std::cmp::Ordering,
    face: OriginalCoverageFace,
}

/// Host evidence from one mixed drawing and one checked original carrier.
#[derive(Clone, Copy)]
pub(super) struct MixedHostEvidence<'drawing> {
    /// Actual routed input occurrences indexed in original source clocks.
    pub(super) index: &'drawing HostUseIndex,
    /// Original carrier's face identities transported through the mixed drawing.
    pub(super) faces: &'drawing OriginalFaceAssignment,
    /// Mapping from current source port identities to mixed input vertices.
    pub(super) identities: &'drawing BTreeMap<usize, u32>,
    /// Host faces of mixed nodes without incident darts, sorted by node.
    pub(super) isolated: &'drawing [(u32, u32)],
}

/// The geometry-clock bridge borrowed from one current native domain.
pub(super) enum RootDomain<'current> {
    Cartesian(OriginalCartesianRootDomain<'current>),
    Spherical(OriginalSphericalRootDomain<'current>),
    Unavailable,
}

impl<'current> RootDomain<'current> {
    /// Prepare only the bridge supported by this same current source.
    pub(super) fn from_native(domain: &'current OriginalNativeDomain<'current>) -> Result<Self> {
        if let Some(roots) = domain.cartesian_roots()? {
            Ok(Self::Cartesian(roots))
        } else if let Some(roots) = domain.spherical_roots()? {
            Ok(Self::Spherical(roots))
        } else {
            Ok(Self::Unavailable)
        }
    }
}

/// Whether a genuine point lies strictly inside the requested original interval.
fn point_meets_open(point: &ExactRational, ends: [&ExactRational; 2]) -> Result<bool> {
    let [lower, upper] = if ends[0].try_cmp(ends[1])?.is_gt() {
        [ends[1], ends[0]]
    } else {
        ends
    };
    Ok(point.try_cmp(lower)?.is_gt() && point.try_cmp(upper)?.is_lt())
}

/// Whether two original-clock intervals share a nonempty open portion.
fn span_meets_open(span: [&ExactRational; 2], ends: [&ExactRational; 2]) -> Result<bool> {
    let [lower, upper] = if ends[0].try_cmp(ends[1])?.is_gt() {
        [ends[1], ends[0]]
    } else {
        ends
    };
    if lower == upper {
        return Ok(false);
    }
    let [first, last] = if span[0].try_cmp(span[1])?.is_gt() {
        [span[1], span[0]]
    } else {
        span
    };
    Ok(first.try_cmp(upper)?.is_lt() && last.try_cmp(lower)?.is_gt())
}

/// The native relation supplies every selected occurrence of this original span.
fn native_open_excluded(
    domain: &OriginalNativeDomain<'_>,
    span: usize,
    ends: [&ExactRational; 2],
) -> Result<bool> {
    for use_ in domain.uses(span) {
        let meets = match use_ {
            SurvivingNativeUse::Point { parameter, .. } => point_meets_open(parameter, ends)?,
            SurvivingNativeUse::SphericalPoint { station, .. } => {
                let a = domain.spherical_point_against(station, ends[0])?;
                let b = domain.spherical_point_against(station, ends[1])?;
                !a.is_eq() && a == b.reverse()
            },
            SurvivingNativeUse::Span(SurvivingNativeSpan { interval, .. }) => {
                interval.meets_open(ends)?
            },
        };
        if meets {
            return Ok(false);
        }
    }
    Ok(true)
}

/// A spherical Root's internal native-chain junctions remain inside its open germ.
fn spherical_chain_open_excluded(
    domain: &OriginalNativeDomain<'_>,
    chain: &[OriginalNativeInterval],
) -> Result<bool> {
    let Some(original) = domain.spherical_original() else {
        return Ok(false);
    };
    let mut active = false;
    let mut pending_junction = false;
    for interval in chain {
        let [first, last] = interval.spherical_stations(original);
        let direction = original.compare_stations(&first, &last)?;
        if direction.is_eq() && !active {
            continue;
        }
        // A previously visited last endpoint only belongs to the open germ
        // once a later nonzero use proves that it was an internal junction.
        if !direction.is_eq() && pending_junction {
            return Ok(false);
        }
        let [lower, upper] = if direction.is_gt() {
            [&last, &first]
        } else {
            [&first, &last]
        };
        let mut at_last = false;
        for use_ in domain.uses(interval.span()) {
            let [mut a, mut b] = match use_ {
                SurvivingNativeUse::Span(SurvivingNativeSpan { interval, .. }) => {
                    interval.spherical_stations(original)
                },
                SurvivingNativeUse::SphericalPoint { station, .. } => {
                    [station.clone(), station.clone()]
                },
                SurvivingNativeUse::Point { parameter, .. } => {
                    let station = original.rational_station(interval.span(), parameter.clone());
                    [station.clone(), station]
                },
            };
            if original.compare_stations(&a, &b)?.is_gt() {
                std::mem::swap(&mut a, &mut b);
            }
            if !direction.is_eq()
                && original.compare_stations(&a, upper)?.is_lt()
                && original.compare_stations(&b, lower)?.is_gt()
            {
                return Ok(false);
            }
            let contains = |station| -> Result<bool> {
                Ok(original.compare_stations(&a, station)?.is_le()
                    && original.compare_stations(&b, station)?.is_ge())
            };
            if !direction.is_eq() && active && contains(&first)? {
                return Ok(false);
            }
            at_last |= contains(&last)?;
        }
        if direction.is_eq() {
            pending_junction |= at_last;
        } else {
            active = true;
            pending_junction = at_last;
        }
    }
    // An entirely collapsed loan cannot prove exclusion of a nonempty Root germ.
    Ok(active)
}

/// A Cartesian Root loan retains its own geometry clock and every native use.
fn root_use_meets_open(use_: &SurvivingRootUse<'_>, ends: [&ExactRational; 2]) -> Result<bool> {
    match use_ {
        SurvivingRootUse::Point { parameter, .. } => point_meets_open(parameter, ends),
        SurvivingRootUse::Span { directed, .. } => span_meets_open(directed.each_ref(), ends),
    }
}

/// A rational render-host query can borrow exact bounds only when both
/// execution nominations compare equal to their original stations.
fn rational_host_bounds(interval: &OriginalNativeInterval) -> Result<bool> {
    let Some(original) = interval.spherical_source() else {
        return Ok(true);
    };
    for (station, probe) in interval
        .spherical_stations(original)
        .iter()
        .zip(interval.directed())
    {
        if !original.station_against(station, probe)?.is_eq() {
            return Ok(false);
        }
    }
    Ok(true)
}

impl JointRenderDrawing<'_, '_, '_, '_, '_> {
    /// Check a bounded host using source-issued algebraic fragment boundaries.
    /// Rendered sides still require their own carrier's original face evidence.
    fn check_spherical_native_host(
        &self,
        groups: [usize; 2],
        germ_id: usize,
        native_span: usize,
        germ: [SphericalCarrierStation; 2],
        expected: [OriginalCoverageFace; 2],
        domain: &OriginalNativeDomain<'_>,
        index: &HostUseIndex,
        faces: &OriginalFaceAssignment,
        mut prepared: Option<&mut PreparedBoundedGrid>,
    ) -> Result<Option<RenderHostCheck>> {
        let pending = || Some(RenderHostCheck::Unresolved(vec![germ_id]));
        let source = self.source.stages.group(groups[1]);
        let crate::geometry::OriginalSource::Spherical(original) = &source.group.source else {
            return Ok(pending());
        };
        let compare = |a: &_, b: &_| original.compare_stations(a, b);
        let descending = compare(&germ[0], &germ[1])?.is_gt();
        let mut bounds = germ;
        if descending {
            bounds.reverse();
        }
        let mut required = BTreeMap::<usize, Vec<_>>::new();
        let mut points = Vec::new();
        for native in domain.uses(native_span) {
            match native {
                SurvivingNativeUse::Span(SurvivingNativeSpan {
                    current_span,
                    interval,
                }) => {
                    let mut range = interval.spherical_stations(original);
                    if compare(&range[0], &range[1])?.is_gt() {
                        range.reverse();
                    }
                    let [first, last] = &mut range;
                    let [start, stop] = &bounds;
                    if compare(first, start)?.is_lt() {
                        *first = start.clone();
                    }
                    if compare(last, stop)?.is_gt() {
                        *last = stop.clone();
                    }
                    if compare(first, last)?.is_lt() {
                        required.entry(*current_span).or_default().push(range);
                    }
                },
                SurvivingNativeUse::Point {
                    current_node,
                    parameter,
                } => points.push((
                    *current_node,
                    original.rational_station(native_span, parameter.clone()),
                )),
                SurvivingNativeUse::SphericalPoint {
                    current_node,
                    station,
                } => {
                    points.push((*current_node, station.clone()));
                },
            }
        }
        let mut closure = Vec::new();
        let exterior = OnceCell::new();
        for (current_span, requirements) in required {
            if self
                .inputs
                .zero
                .iter()
                .any(|(_, use_)| use_.group == groups[1] && use_.interval.span == current_span)
            {
                // A collapsed chord needs its own point-sector proof.
                return Ok(pending());
            }
            let mut pieces = Vec::new();
            let fragments = index.spherical_fragments.get(&(groups[1], current_span));
            for fragment in fragments.into_iter().flatten() {
                let Some(uses) = source.stage.spherical_fragment_uses(
                    &source.group.source,
                    domain,
                    &fragment.interval,
                )?
                else {
                    return Ok(pending());
                };
                for directed in uses
                    .into_iter()
                    .filter(|use_| use_[0].span() == native_span)
                {
                    let direction = compare(&directed[0], &directed[1])?;
                    let mut range = directed.clone();
                    if direction.is_gt() {
                        range.reverse();
                    }
                    if compare(&range[1], &bounds[0])?.is_le()
                        || compare(&range[0], &bounds[1])?.is_ge()
                    {
                        continue;
                    }
                    if direction.is_eq()
                        || compare(&range[0], &bounds[0])?.is_lt()
                        || compare(&range[1], &bounds[1])?.is_gt()
                    {
                        return Ok(pending());
                    }
                    let Some(reflected) =
                        source.native_host_reflection(current_span, native_span, direction.is_gt())
                    else {
                        return Ok(pending());
                    };
                    let reverse = direction.is_gt() ^ descending ^ fragment.reversed ^ reflected;
                    let Some(actual) = self.complete_fragment_hosts(
                        groups,
                        fragment.mixed_span,
                        &fragment.interval,
                        fragment.mixed_faces.map(|face| faces.original(face)),
                        reverse,
                        &exterior,
                    )?
                    else {
                        return Ok(Some(RenderHostCheck::Conflict { germ: germ_id }));
                    };
                    if actual
                        .iter()
                        .zip(expected)
                        .any(|(known, expected)| known.is_some_and(|known| known != expected))
                    {
                        return Ok(Some(RenderHostCheck::Conflict { germ: germ_id }));
                    }
                    if actual.iter().any(Option::is_none) {
                        if prepared
                            .as_deref_mut()
                            .is_some_and(|route| route.excludes_open(groups[1], &fragment.interval))
                        {
                            pieces.push(range);
                            continue;
                        }
                        return Ok(pending());
                    }
                    pieces.push(range);
                    closure.extend(
                        directed.into_iter().zip(
                            fragment
                                .interval
                                .samples
                                .iter()
                                .map(|sample| source.source_coordinate_identity(sample.port)),
                        ),
                    );
                }
            }
            if !hosts::covers_germ_uses_by(&requirements, &pieces, compare)? {
                return Ok(pending());
            }
        }
        for (current_node, station) in points {
            if compare(&station, &bounds[0])?.is_lt() || compare(&station, &bounds[1])?.is_gt() {
                continue;
            }
            let Some(port) = source.stage.current_node_port(current_node) else {
                return Ok(pending());
            };
            if prepared
                .as_deref()
                .is_some_and(|route| route.excluded_event_ports.contains(&(groups[1], port)))
            {
                continue;
            }
            let physical = source.source_coordinate_identity(port);
            let mut matched = false;
            for (actual, node) in &closure {
                matched |= *node == physical && compare(actual, &station)?.is_eq();
            }
            if !matched {
                return Ok(pending());
            }
        }
        Ok(Some(RenderHostCheck::Consistent))
    }

    /// Retire a shared open interval when one participant's complete current
    /// selection excludes it in that participant's own geometry clock.
    pub(super) fn shared_open_interval_excluded<'current>(
        &self,
        groups: [usize; 2],
        ends: [&super::super::contacts::ContactEvent; 2],
        domains: &'current [OriginalNativeDomain<'current>],
        root_domains: &mut BTreeMap<usize, RootDomain<'current>>,
    ) -> Result<bool> {
        use crate::geometry::space_conversion::regions::coverage::relation::PairSide;
        let [carrier, foreign] = groups;
        for (side, group) in [(PairSide::Carrier, carrier), (PairSide::Foreign, foreign)] {
            #[expect(
                clippy::indexing_slicing,
                reason = "relationship groups are issued from the same current domain census"
            )]
            let domain = &domains[group];
            if domain.excludes_all_geometry() {
                return Ok(true);
            }
            if !domain.is_complete() {
                continue;
            }
            let locations = ends
                .each_ref()
                .map(|end| end.original_locations(side).collect::<Vec<_>>());
            if locations[0].is_empty() || locations[0].len() != locations[1].len() {
                continue;
            }
            let mut excluded = true;
            for first in &locations[0] {
                let mut matches = locations[1].iter().filter(|last| match (first, *last) {
                    (
                        OriginalGeometryLocation::NativeSpan { span: a, .. },
                        OriginalGeometryLocation::NativeSpan { span: b, .. },
                    ) => a == b,
                    (
                        OriginalGeometryLocation::Root { root: a, .. },
                        OriginalGeometryLocation::Root { root: b, .. },
                    ) => a == b,
                    _ => false,
                });
                let Some(last) = matches.next() else {
                    excluded = false;
                    break;
                };
                if matches.next().is_some() {
                    excluded = false;
                    break;
                }
                match (first, last) {
                    (
                        OriginalGeometryLocation::NativeSpan {
                            span, parameter: a, ..
                        },
                        OriginalGeometryLocation::NativeSpan { parameter: b, .. },
                    ) => {
                        if a == b {
                            // Equal transported limits do not prove that two
                            // distinct retained interface fractions have no
                            // intervening original geometry.
                            excluded = false;
                            break;
                        }
                        excluded &= native_open_excluded(domain, *span, [a, b])?;
                    },
                    (
                        OriginalGeometryLocation::Root {
                            root, parameter: a, ..
                        },
                        OriginalGeometryLocation::Root { parameter: b, .. },
                    ) => {
                        if a == b {
                            // Root placement can lose a distinction retained by
                            // the shared interface; it cannot prove exclusion.
                            excluded = false;
                            break;
                        }
                        let roots = match root_domains.entry(group) {
                            Entry::Occupied(entry) => entry.into_mut(),
                            Entry::Vacant(entry) => entry.insert(RootDomain::from_native(domain)?),
                        };
                        match roots {
                            RootDomain::Cartesian(roots) => {
                                let Some(uses) = roots.uses(*root) else {
                                    excluded = false;
                                    break;
                                };
                                for use_ in uses {
                                    if root_use_meets_open(&use_?, [a, b])? {
                                        excluded = false;
                                        break;
                                    }
                                }
                            },
                            RootDomain::Spherical(roots) => {
                                let Some(chain) = roots.native_germ([first, last])? else {
                                    excluded = false;
                                    break;
                                };
                                excluded &= spherical_chain_open_excluded(domain, &chain)?;
                            },
                            RootDomain::Unavailable => {
                                excluded = false;
                                break;
                            },
                        }
                    },
                    _ => unreachable!("endpoint pairing retains the same original authority"),
                }
                if !excluded {
                    break;
                }
            }
            if excluded {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Read original sides from every actual native carrier use on this same
    /// mixed dart. This local evidence does not label adjacent mixed faces.
    fn direct_host_sides(
        &self,
        group: usize,
        mixed_span: usize,
    ) -> Result<Option<[OriginalCoverageFace; 2]>> {
        let carrier = self.source.stages.group(group);
        let mut found = None;
        for (use_, reversed) in self
            .inputs
            .span_uses(&self.cells, mixed_span)
            .filter(|(use_, _)| use_.group == group)
        {
            let Some(originals) = carrier
                .stage
                .original_interval_uses(&carrier.group.source, &use_.interval)?
            else {
                return Ok(None);
            };
            if originals.is_empty() {
                return Ok(None);
            }
            let [Some(left), Some(right)] =
                carrier.stage.original_interval_faces(use_.interval.span)
            else {
                return Ok(None);
            };
            let mut sides = [left, right].map(|face| carrier.group.geometry.face(face));
            if reversed {
                sides.reverse();
            }
            if found.is_some_and(|prior| prior != sides) {
                return Ok(None);
            }
            found = Some(sides);
        }
        Ok(found)
    }

    /// Complete this actual mixed dart's labels without labeling its faces globally.
    /// Contradictory local and transported identities reject the drawing.
    fn complete_fragment_hosts(
        &self,
        groups: [usize; 2],
        mixed_span: usize,
        interval: &super::super::super::RefinementInterval,
        mut actual: [Option<OriginalCoverageFace>; 2],
        reverse: bool,
        exterior: &OnceCell<Option<MeridianExterior>>,
    ) -> Result<Option<[Option<OriginalCoverageFace>; 2]>> {
        let check = |actual: &[Option<OriginalCoverageFace>; 2],
                     proof: [OriginalCoverageFace; 2]| {
            actual
                .iter()
                .zip(proof)
                .all(|(known, direct)| known.is_none_or(|face| face == direct))
        };
        if actual.iter().any(Option::is_none) {
            if let Some(proof) = self.direct_host_sides(groups[0], mixed_span)? {
                if !check(&actual, proof) {
                    return Ok(None);
                }
                actual = proof.map(Some);
            } else if let Some(MeridianExterior { axis, side, face }) =
                exterior.get_or_try_init(|| self.local_meridian_exterior(groups))?
            {
                let [first, last] = interval
                    .samples
                    .each_ref()
                    .map(|sample| &self.source.coordinates(groups[1], sample.port)[0]);
                let [a, b] = [first.try_cmp(axis)?, last.try_cmp(axis)?];
                if (a == *side && (b == *side || b.is_eq())) || (b == *side && a.is_eq()) {
                    if !check(&actual, [*face; 2]) {
                        return Ok(None);
                    }
                    actual = [Some(*face); 2];
                }
            }
        }
        if reverse {
            actual.reverse();
        }
        Ok(Some(actual))
    }

    /// A local exterior germ proof under one common longitude order law.
    /// No entire mixed face is assigned an original identity by this operation.
    fn local_meridian_exterior(&self, groups: [usize; 2]) -> Result<Option<MeridianExterior>> {
        let [carrier, foreign] = groups.map(|index| self.source.stages.group(index));
        let (crate::geometry::TopologyDomain::Chart(frame)
        | crate::geometry::TopologyDomain::Spherical(frame)) = carrier.request.source_domain()
        else {
            return Ok(None);
        };
        let requests = [carrier.request, foreign.request];
        let identity = requests
            .iter()
            .all(|request| request.is_literal_cartesian_identity());
        let raw = frame == crate::geographic::GeographicFrame::crs84()
            && requests.iter().all(|request| {
                request.is_raw_web_mercator_forward()
                    && matches!(request.source_coordinate_sheet(),
                        crate::crs::SourceCoordinateSheet::Geographic(sheet) if sheet == frame)
            });
        if !identity && !raw {
            return Ok(None);
        }
        let Some(exterior) = super::super::meridian::original_meridian_exterior(
            carrier.group,
            foreign.group,
            frame,
        )?
        else {
            return Ok(None);
        };
        let image_x = |longitude: ExactRational| -> Result<Option<ExactRational>> {
            if raw {
                // On this ordinary sheet both held raw kernels have a common
                // monotone, latitude-independent X. We check strict separation
                // on the actual mixed chords below; this lends no Y or pin proof.
                let native = longitude.round()?;
                if ExactRational::from_f64(native) != longitude {
                    return Ok(None);
                }
                let point = crate::geometry::Point::new_raw_xy(native, 0.0);
                let [a, b] = [
                    requests[0].map_sample_xy(point)?,
                    requests[1].map_sample_xy(point)?,
                ];
                if a.x.to_bits() != b.x.to_bits() || !a.x.is_finite() {
                    return Ok(None);
                }
                return self
                    .source
                    .stages
                    .grid
                    .position_exact(&ExactRational::from_f64(a.x), &ExactRational::zero())
                    .map(|[x, _]| Some(x));
            }
            // Original boundary admission established the ordinary longitude sheet.
            // Only its separating axis and exterior witness are being placed,
            // not a range of arbitrary Chart inputs. The actual support ports
            // still have to lie on the other side in this drawing below.
            self.source
                .stages
                .grid
                .position_exact(&longitude, &ExactRational::zero())
                .map(|[x, _]| Some(x))
        };
        let (Some(axis), Some(probe)) = (image_x(exterior.axis)?, image_x(exterior.probe)?) else {
            return Ok(None);
        };
        let side = probe.try_cmp(&axis)?;
        if side.is_eq()
            || !carrier.stage.selected_support_ports_satisfy(|port| {
                Ok(self.source.coordinates(groups[0], port)[0].try_cmp(&axis)? != side)
            })?
        {
            return Ok(None);
        }
        Ok(Some(MeridianExterior {
            axis,
            side,
            face: exterior.face,
        }))
    }

    /// Check surviving geometry in the germ's own native or qualified Root clock.
    ///
    /// Repeated native occurrences stay separate. A proof-chord census cannot
    /// claim complete selection; the borrowed source domain supplies that fact.
    pub(super) fn check_surviving_host(
        &self,
        groups: [usize; 2],
        germ_id: usize,
        germ: &OriginalHostGerm,
        domain: &OriginalNativeDomain<'_>,
        root_domain: Option<&OriginalCartesianRootDomain<'_>>,
        spherical_roots: Option<&OriginalSphericalRootDomain<'_>>,
        exterior: &OnceCell<Option<MeridianExterior>>,
        evidence: MixedHostEvidence<'_>,
        mut prepared: Option<&mut PreparedBoundedGrid>,
    ) -> Result<Option<RenderHostCheck>> {
        let MixedHostEvidence {
            index,
            faces,
            identities,
            isolated,
        } = evidence;
        let pending = || Some(RenderHostCheck::Unresolved(vec![germ_id]));
        let OriginalHostFaces::Sides(expected) = &germ.faces else {
            return Ok(None);
        };
        if !domain.is_complete() {
            return Ok(pending());
        }
        let Some(clock) = DirectedGerm::from_locations(&germ.foreign) else {
            return Ok(pending());
        };
        let [lower, upper] = clock.closed_bounds()?;
        let source = self.source.stages.group(groups[1]);
        // Preparing the exact Cartesian geometry-clock bridge is conditional.
        // Its borrowed uses retain native occurrences; field-root ranges cannot
        // supply liveness or substitute for an unavailable geometry relation.
        let uses = match clock.authority() {
            OriginalAuthority::NativeSpan(span) => {
                let [first, last] = clock.parameters();
                let mut uses = Vec::new();
                for native in domain.uses(span) {
                    uses.push(match native {
                        SurvivingNativeUse::Span(native @ SurvivingNativeSpan { interval, .. }) => {
                            if !rational_host_bounds(interval)? {
                                if interval.meets_open([&lower, &upper])? {
                                    let Some(original) = domain.spherical_original() else {
                                        return Ok(pending());
                                    };
                                    return self.check_spherical_native_host(
                                        groups,
                                        germ_id,
                                        span,
                                        [first, last]
                                            .map(|at| original.rational_station(span, at.clone())),
                                        *expected,
                                        domain,
                                        index,
                                        faces,
                                        prepared,
                                    );
                                }
                                continue;
                            }
                            SurvivingRootUse::Span {
                                native,
                                directed: interval.directed().map(Clone::clone),
                            }
                        },
                        SurvivingNativeUse::Point {
                            current_node,
                            parameter,
                        } => SurvivingRootUse::Point {
                            current_node: *current_node,
                            parameter: parameter.clone(),
                        },
                        SurvivingNativeUse::SphericalPoint {
                            current_node,
                            station,
                        } => {
                            let a = domain.spherical_point_against(station, &lower)?;
                            let b = domain.spherical_point_against(station, &upper)?;
                            let parameter = if a.is_eq() {
                                lower.clone()
                            } else if b.is_eq() {
                                upper.clone()
                            } else if a.is_gt() && b.is_lt() {
                                return Ok(pending());
                            } else {
                                continue;
                            };
                            SurvivingRootUse::Point {
                                current_node: *current_node,
                                parameter,
                            }
                        },
                    });
                }
                uses
            },
            OriginalAuthority::Root(root) => {
                let Some(root_domain) = root_domain else {
                    let Some(roots) = spherical_roots else {
                        return Ok(pending());
                    };
                    let Some(chain) = roots.native_germ(germ.foreign.each_ref())? else {
                        return Ok(pending());
                    };
                    // The source loan supplies a directed native locus, never
                    // copied angular fractions or transverse host credit.
                    // Every carrier still discharges its actual selected uses
                    // through the same source/mixed-face checker below.
                    let mut unresolved = false;
                    for interval in chain {
                        if !rational_host_bounds(&interval)? {
                            unresolved = true;
                            continue;
                        }
                        let directed = interval.directed().map(Clone::clone);
                        let native_germ = OriginalHostGerm {
                            foreign: directed.map(|parameter| {
                                OriginalGeometryLocation::NativeSpan {
                                    span: interval.span(),
                                    parameter,
                                }
                            }),
                            faces: germ.faces.clone(),
                        };
                        match self.check_surviving_host(
                            groups,
                            germ_id,
                            &native_germ,
                            domain,
                            None,
                            None,
                            exterior,
                            evidence,
                            prepared.as_deref_mut(),
                        )? {
                            Some(RenderHostCheck::Consistent) => {},
                            Some(
                                check @ (RenderHostCheck::Conflict { .. }
                                | RenderHostCheck::FaceConflict { .. }),
                            ) => {
                                return Ok(Some(check));
                            },
                            Some(RenderHostCheck::Unresolved(_)) | None => unresolved = true,
                        }
                    }
                    return Ok(if unresolved {
                        pending()
                    } else {
                        Some(RenderHostCheck::Consistent)
                    });
                };
                let Some(uses) = root_domain.uses(root) else {
                    return Ok(pending());
                };
                uses.collect::<Result<Vec<_>>>()?
            },
        };
        if uses.is_empty() {
            return Ok(Some(RenderHostCheck::Consistent));
        }
        let overlapping = index.overlapping(groups[1], clock)?;
        // Endpoint host evidence is matched against each genuine current point's
        // own image port before borrowing a checked span's downward closure.
        let mut closure = Vec::<(ExactRational, usize)>::new();
        let mut required = BTreeMap::<usize, Vec<[ExactRational; 2]>>::new();
        for use_ in &uses {
            let SurvivingRootUse::Span {
                native: SurvivingNativeSpan { current_span, .. },
                directed,
            } = use_
            else {
                continue;
            };
            let [lo, hi] = if directed[0].try_cmp(&directed[1])?.is_gt() {
                [&directed[1], &directed[0]]
            } else {
                [&directed[0], &directed[1]]
            };
            let lo = if lo.try_cmp(&lower)?.is_lt() {
                &lower
            } else {
                lo
            };
            let hi = if hi.try_cmp(&upper)?.is_gt() {
                &upper
            } else {
                hi
            };
            if lo.try_cmp(hi)?.is_ge() {
                continue;
            }
            required
                .entry(*current_span)
                .or_default()
                .push([lo.clone(), hi.clone()]);
        }
        for (current_span, requirements) in required {
            let mut pieces = Vec::new();
            for fragment in overlapping
                .iter()
                .filter(|fragment| fragment.current_span == current_span)
            {
                match hosts::germ_fragment(&germ.foreign, &fragment.original)? {
                    GermFragment::Different => {},
                    GermFragment::CrossesEnd => return Ok(pending()),
                    GermFragment::Inside { reversed, range } => {
                        use super::chart_hosts::LocalFaces;

                        let transported = fragment.mixed_faces.map(|face| faces.original(face));
                        let mut actual =
                            match self.chart_host_faces(groups, fragment, transported)? {
                                LocalFaces::Inapplicable => transported,
                                LocalFaces::Known(faces) => faces.map(Some),
                                LocalFaces::Conflict => {
                                    return Ok(Some(RenderHostCheck::Conflict { germ: germ_id }));
                                },
                                LocalFaces::Unresolved => return Ok(pending()),
                            };
                        let local = actual;
                        if reversed ^ fragment.reversed {
                            actual.reverse();
                        }
                        let compatible = |faces: &[Option<OriginalCoverageFace>; 2]| {
                            faces
                                .iter()
                                .zip(expected)
                                .all(|(known, want)| known.is_none_or(|face| face == *want))
                        };
                        if fragment.original_reversed.is_none() {
                            // A complete no-link proof owes no directed side
                            // there. Still reject evidence incompatible with
                            // either orientation; never choose an orientation.
                            let mut reverse = actual;
                            reverse.reverse();
                            if !compatible(&actual) && !compatible(&reverse) {
                                return Ok(Some(RenderHostCheck::Conflict { germ: germ_id }));
                            }
                            if prepared.as_deref_mut().is_some_and(|route| {
                                route.excludes_open(groups[1], &fragment.interval)
                            }) {
                                pieces.push(range);
                                continue;
                            }
                            return Ok(pending());
                        }
                        let reverse = reversed
                            ^ fragment.reversed
                            ^ (fragment.original_reversed == Some(true));
                        let Some(actual) = self.complete_fragment_hosts(
                            groups,
                            fragment.mixed_span,
                            &fragment.interval,
                            local,
                            reverse,
                            exterior,
                        )?
                        else {
                            return Ok(Some(RenderHostCheck::Conflict { germ: germ_id }));
                        };
                        if !compatible(&actual) {
                            return Ok(Some(RenderHostCheck::Conflict { germ: germ_id }));
                        }
                        if actual.iter().any(Option::is_none)
                            && prepared.as_deref_mut().is_some_and(|route| {
                                route.excludes_open(groups[1], &fragment.interval)
                            })
                        {
                            // This exact routed occurrence has no directional
                            // output edge. Its field visits remain mandatory;
                            // it lends no checked span-side or endpoint closure.
                            pieces.push(range);
                            continue;
                        }
                        match actual {
                            [Some(_), Some(_)] => {
                                pieces.push(range);
                                for (address, physical) in
                                    fragment.original.iter().zip(fragment.physical)
                                {
                                    let parameter = match address {
                                        OriginalGeometryLocation::CoordinateCircleWall {
                                            ..
                                        } => {
                                            return Ok(pending());
                                        },
                                        OriginalGeometryLocation::NativeSpan {
                                            parameter, ..
                                        }
                                        | OriginalGeometryLocation::Root { parameter, .. } => {
                                            parameter
                                        },
                                    };
                                    closure.push((parameter.clone(), physical));
                                }
                            },
                            _ => {
                                return Ok(pending());
                            },
                        }
                    },
                }
            }
            // A current source interval can collapse to one mixed node without
            // disappearing from the selected original domain. Its source uses
            // still count separately. Only an equal-sided original host can be
            // carried by a point; directed sectors require a nonzero wall.
            for (vertex, use_) in
                self.inputs.zero.iter().filter(|(_, use_)| {
                    use_.group == groups[1] && use_.interval.span == current_span
                })
            {
                let Some(originals) = source
                    .stage
                    .original_interval_uses(&source.group.source, &use_.interval)?
                else {
                    return Ok(pending());
                };
                for original in originals {
                    let range = match hosts::germ_fragment(&germ.foreign, &original)? {
                        GermFragment::Different => continue,
                        GermFragment::CrossesEnd => return Ok(pending()),
                        GermFragment::Inside { range, .. } => range,
                    };
                    if expected[0] != expected[1] {
                        return Ok(pending());
                    }
                    let node = self.cells.input_node_image(*vertex);
                    let first = isolated.partition_point(|&(site, _)| site < node);
                    let mut found = false;
                    let mut other = false;
                    for face in self
                        .cells
                        .incident_darts(node)
                        .flat_map(|dart| {
                            [self.cells.left_face(dart), self.cells.left_face(dart ^ 1)]
                        })
                        .chain(
                            isolated
                                .iter()
                                .skip(first)
                                .take_while(|&&(site, _)| site == node)
                                .map(|&(_, face)| face),
                        )
                    {
                        let Some(actual) = faces.original(face) else {
                            return Ok(pending());
                        };
                        found |= actual == expected[0];
                        other |= actual != expected[0];
                    }
                    if !found {
                        return Ok(if other {
                            Some(RenderHostCheck::Conflict { germ: germ_id })
                        } else {
                            pending()
                        });
                    }
                    if other {
                        // Another incident sector is not evidence about this
                        // collapsed use's own retained original direction.
                        return Ok(pending());
                    }
                    pieces.push(range);
                    for (address, sample) in original.iter().zip(&use_.interval.samples) {
                        let parameter = match address {
                            OriginalGeometryLocation::CoordinateCircleWall { .. } => {
                                return Ok(pending());
                            },
                            OriginalGeometryLocation::NativeSpan { parameter, .. }
                            | OriginalGeometryLocation::Root { parameter, .. } => parameter,
                        };
                        closure.push((
                            parameter.clone(),
                            source.source_coordinate_identity(sample.port),
                        ));
                    }
                }
            }
            if !hosts::covers_germ_uses(&requirements, &pieces)? {
                return Ok(pending());
            }
        }
        for use_ in &uses {
            let SurvivingRootUse::Point {
                current_node,
                parameter,
            } = use_
            else {
                continue;
            };
            if parameter.try_cmp(&lower)?.is_lt() || parameter.try_cmp(&upper)?.is_gt() {
                continue;
            }
            // The borrowed current-domain relation already identifies this
            // genuine node. Reversing its Root address would enumerate other
            // occurrences again and lose this point's direct association.
            let Some(port) = source.stage.current_node_port(*current_node) else {
                return Ok(pending());
            };
            let physical = source.source_coordinate_identity(port);
            if closure
                .iter()
                .any(|(at, node)| at == parameter && *node == physical)
            {
                continue;
            }
            if prepared
                .as_deref()
                .is_some_and(|route| route.excluded_event_ports.contains(&(groups[1], port)))
            {
                // Its authentic endpoint pixel is strictly outside the actual
                // routed clipping support; this is neither an absent visit
                // nor a grant of the generated boundary endpoint's receipt.
                continue;
            }
            // A genuine singleton can borrow one original connected host
            // only when both original sides agree and every actual mixed
            // incident/isolated face has that same identity. Directional
            // sectors at a boundary need their retained point/contact actor.
            if expected[0] != expected[1] {
                return Ok(pending());
            }
            let identity = self.source.joint_identity(groups[1], port);
            let Some(&vertex) = identities.get(&identity) else {
                return Ok(pending());
            };
            let node = self.cells.input_node_image(vertex);
            let first = isolated.partition_point(|&(site, _)| site < node);
            let mut actual_faces = Vec::new();
            for face in self
                .cells
                .incident_darts(node)
                .flat_map(|dart| [self.cells.left_face(dart), self.cells.left_face(dart ^ 1)])
                .chain(
                    isolated
                        .iter()
                        .skip(first)
                        .take_while(|&&(site, _)| site == node)
                        .map(|&(_, face)| face),
                )
            {
                let Some(actual) = faces.original(face) else {
                    return Ok(pending());
                };
                if !actual_faces.contains(&actual) {
                    actual_faces.push(actual);
                }
            }
            if actual_faces.is_empty() {
                return Ok(pending());
            }
            if !actual_faces.contains(&expected[0]) {
                return Ok(Some(RenderHostCheck::Conflict { germ: germ_id }));
            }
            if actual_faces.len() != 1 {
                // Other incident sectors are not the directed side germ.
                return Ok(pending());
            }
        }
        Ok(Some(RenderHostCheck::Consistent))
    }
}

#[cfg(test)]
mod tests;
