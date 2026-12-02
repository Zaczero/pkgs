//! Original spherical-carrier relationships in the same native construction.
//!
//! Original normal-arc contributors and genuine endpoint images establish an
//! oriented carrier chain. Angular/root fractions are never relabelled as native
//! ray-blend fractions. Incoming geometry is evaluated once and numerically
//! located on that chain before intersecting current native uses.

use std::collections::{BTreeMap, BTreeSet};

use super::OriginalNativeDomain;
use crate::error::{ResourceError, Result};
use crate::geographic::spherical_angles::{OriginalSphericalCarrier, OriginalSphericalPair};
use crate::geometry::graph::CellTopology as _;
use crate::geometry::ordinates::{RootCatalog as _, RootId, RootSourceData};
use crate::geometry::space_conversion::regions::source_location::{
    OriginalGeometryLocation, SourceSampleParameter,
};
use crate::geometry::space_conversion::regions::source_placement::SourceInterior;
use crate::geometry::space_conversion::regions::source_view::OriginalNativeInterval;
use crate::geometry::space_conversion::regions::{RegionSource, SpanSampling};
use crate::geometry::topology::RetainedSphericalSource;
use crate::geometry::{ExactRational, OriginalSource};

/// Complete spherical-root carrier chains borrowed from one current domain.
///
/// The original normal-arc family supplies the locus; geometric contributor
/// ownership supplies its native carriers. Genuine original endpoint-node
/// images orient the entire connected chain. The current native-domain loan
/// independently owns surviving intervals, singleton uses and completeness.
pub(in crate::geometry::space_conversion::regions) struct OriginalSphericalRootDomain<'current> {
    native: &'current OriginalNativeDomain<'current>,
    facts: &'current OriginalSphericalRootFacts,
}

/// Root nominations and complete chains share one immutable-original traversal.
///
/// Contributors nominate carriers only; absence of a complete chain does not
/// erase those candidates or create a geometry-clock conversion.
pub(super) struct OriginalSphericalRootFacts {
    contributors: BTreeMap<RootId, Vec<usize>>,
    chains: BTreeMap<RootId, RootChain>,
}

/// One original carrier accounting for complete unchanged current curve inputs.
///
/// The current-source borrow retires this proof on source replacement. It lends
/// original angular expressions only; CRS/domain, fields, mapped incidence and
/// any curve-bank admission remain separate obligations.
pub(in crate::geometry::space_conversion::regions) struct CurrentSphericalCurve<'current> {
    source: &'current RetainedSphericalSource,
    identity: (usize, &'static str),
    pair: OriginalSphericalPair,
}

impl CurrentSphericalCurve<'_> {
    /// Borrow the original carrier only for the SAME checked current source.
    pub(in crate::geometry::space_conversion::regions) fn pair_for(
        &self,
        source: &impl RegionSource,
    ) -> Option<&OriginalSphericalPair> {
        (self.identity == super::current_source_identity(source)).then_some(&self.pair)
    }
}

impl<'current> CurrentSphericalCurve<'current> {
    /// Prepare the same original-chain proof directly from the current input owner.
    pub(in crate::geometry::space_conversion::regions) fn collect(
        source: &'current impl RegionSource,
    ) -> Result<Option<Self>> {
        let Some(original) = source.unchanged_spherical_source() else {
            return Ok(None);
        };
        let chains = original_chains(original, original_contributors(original)?)?;
        current_curve_from(source, original, &chains)
    }

    /// Authentic native primitives whose complete domain still needs admission.
    pub(in crate::geometry::space_conversion::regions) const fn source(
        &self,
    ) -> &RetainedSphericalSource {
        self.source
    }
}

/// One complete oriented chain of an original spherical carrier.
struct RootChain {
    intervals: Vec<OriginalNativeInterval>,
}

/// A practical native position ordered along the whole original root chain.
#[derive(PartialEq, Eq)]
struct ChainPosition {
    slot: usize,
    parameter: ExactRational,
}

impl<'current> OriginalSphericalRootDomain<'current> {
    pub(super) fn collect(
        native: &'current OriginalNativeDomain<'current>,
    ) -> Result<Option<Self>> {
        let OriginalSource::Spherical(source) = native.original else {
            return Ok(None);
        };
        let facts = native
            .spherical_roots
            .get_or_try_init(|| original_root_facts(source))?;
        Ok(Some(Self { native, facts }))
    }
}

impl OriginalSphericalRootDomain<'_> {
    /// Original geometric contributor names, without lending any Root/native clock.
    pub(in crate::geometry::space_conversion::regions) fn contributors(
        &self,
        root: RootId,
    ) -> &[usize] {
        self.facts
            .contributors
            .get(&root)
            .map_or(&[], Vec::as_slice)
    }

    /// Normalize interior geometry before checking current restriction.
    ///
    /// Retained construction controls use their genuine native image. Other
    /// positions use the declared original evaluator and the native projection
    /// owner. Junction aliases remain separate; no numerical station receives an
    /// Event, original record or field binding. Original endpoints keep their
    /// existing record/branch-aware path.
    pub(in crate::geometry::space_conversion::regions) fn native_locations(
        &self,
        location: &OriginalGeometryLocation,
    ) -> Result<Option<Vec<(usize, SourceSampleParameter)>>> {
        let OriginalGeometryLocation::Root { root, parameter } = location else {
            return Ok(None);
        };
        if parameter.is_zero() || parameter.is_one() {
            return Ok(None);
        }
        let OriginalSource::Spherical(source) = self.native.original else {
            return Ok(None);
        };
        let Some(chain) = self.facts.chains.get(root) else {
            return Ok(None);
        };
        let Some(position) = chain.position(source, *root, parameter)? else {
            return Ok(None);
        };
        let interval = chain.interval_at(&position);
        let parameter = interval.at(&position.parameter)?;
        let mut locations = vec![(
            interval.span(),
            SourceSampleParameter::numerical(parameter.clone()),
        )];
        if parameter.is_zero() || parameter.is_one() {
            let node = source.span_endpoint(interval.span(), parameter.is_one());
            for other in &chain.intervals {
                if other.span() == interval.span() {
                    continue;
                }
                for (end, other_node) in source.span_nodes(other.span()).into_iter().enumerate() {
                    if other_node == node {
                        locations.push((
                            other.span(),
                            SourceSampleParameter::numerical(if end == 0 {
                                ExactRational::zero()
                            } else {
                                ExactRational::one()
                            }),
                        ));
                    }
                }
            }
        }
        Ok(Some(locations))
    }
}

impl RootChain {
    /// Read a position issued by this exact canonical chain.
    #[expect(
        clippy::indexing_slicing,
        reason = "chain positions are issued by this chain's own intervals"
    )]
    fn interval_at(&self, position: &ChainPosition) -> &OriginalNativeInterval {
        &self.intervals[position.slot]
    }

    /// Numerically locate declared original geometry on its admitted native chain.
    ///
    /// Contributor incidence establishes the carrier; distance chooses its local
    /// span, not membership or an original-field inverse. Projection uses each
    /// actual native ray pair, avoiding a long whole-root ray blend.
    fn position(
        &self,
        source: &RetainedSphericalSource,
        root: RootId,
        parameter: &ExactRational,
    ) -> Result<Option<ChainPosition>> {
        if parameter.try_cmp(&ExactRational::zero())?.is_lt()
            || parameter.try_cmp(&ExactRational::one())?.is_gt()
        {
            return Ok(None);
        }
        if let Some(position) = self.known_position(source, root, parameter)? {
            return Ok(Some(position));
        }
        if let [interval] = self.intervals.as_slice()
            && let Some(RootSourceData::SphericalEdge { frame, points }) =
                source.sources().source_root(root)
            && points[0].x.to_bits() == points[1].x.to_bits()
            && let Some(station) =
                crate::geographic::NormalArc::axis_sample(*frame, points, parameter)?
            && let Some(coordinates) = station.native_ordinary_coordinates()?
            && source
                .latitude_station(interval.span(), &coordinates[1])?
                .is_some()
        {
            // This is the exact ordinary coordinate sent to native placement.
            // Do not convert it to a direction and back before issuing the
            // host limit in the same execution clock.
            let probe = source.project_native_exact(even_dart(interval.span())?, &coordinates)?;
            if let Some(parameter) = interval.parameter(&probe)? {
                return Ok(Some(ChainPosition { slot: 0, parameter }));
            }
        }
        let recipe = SourceSampleParameter::numerical(parameter.clone());
        let first = self
            .intervals
            .first()
            .expect("admitted root chain contains a native span");
        let Some(anchor) = source.angular_source_station(
            even_dart(first.span())?,
            SpanSampling::Original(root),
            &recipe,
        )?
        else {
            return Ok(None);
        };
        let frame = source.sources().spherical_frame();
        let limits = [
            SourceSampleParameter::endpoint(false, ExactRational::zero()),
            SourceSampleParameter::endpoint(true, ExactRational::one()),
        ];
        let mut best: Option<(f64, ChainPosition)> = None;
        for (slot, interval) in self.intervals.iter().enumerate() {
            let dart = even_dart(interval.span())?;
            let SourceInterior::Station(parameter) = source.locate_angular_source_station(
                dart,
                SpanSampling::Native,
                limits.each_ref(),
                &anchor,
            )?
            else {
                continue;
            };
            let sample = source.sample_even(interval.span(), parameter.parameter())?;
            let distance = anchor.separation(frame, sample)?;
            let Some(parameter) = interval.parameter(parameter.parameter())? else {
                continue;
            };
            let position = ChainPosition { slot, parameter }.canonical(self.intervals.len());
            if best
                .as_ref()
                .is_none_or(|(previous, _)| distance < *previous)
            {
                best = Some((distance, position));
            }
        }
        Ok(best.map(|(_, position)| position))
    }

    /// Resolve only source-issued controls on this complete oriented original chain.
    fn known_position(
        &self,
        source: &RetainedSphericalSource,
        root: RootId,
        parameter: &ExactRational,
    ) -> Result<Option<ChainPosition>> {
        if parameter.is_zero() {
            return Ok(Some(ChainPosition {
                slot: 0,
                parameter: ExactRational::zero(),
            }));
        }
        if parameter.is_one() {
            return Ok(Some(ChainPosition {
                slot: self.intervals.len().wrapping_sub(1),
                parameter: ExactRational::one(),
            }));
        }
        if *parameter != ExactRational::from_f64(0.5) {
            return Ok(None);
        }
        let mut control = None;
        for interval in &self.intervals {
            for (binding, _) in source.span_bindings(even_dart(interval.span())?) {
                if binding.root() != root {
                    continue;
                }
                let Some(image) = binding.conditioning_image() else {
                    continue;
                };
                if control.is_some_and(|previous| previous != image) {
                    return Ok(None);
                }
                control = Some(image);
            }
        }
        let Some(control) = control else {
            return Ok(None);
        };
        let mut position = None;
        for (slot, interval) in self.intervals.iter().enumerate() {
            for (end, node) in source.span_nodes(interval.span()).into_iter().enumerate() {
                if node != control {
                    continue;
                }
                let native = if end == 0 {
                    ExactRational::zero()
                } else {
                    ExactRational::one()
                };
                let Some(parameter) = interval.parameter(&native)? else {
                    return Ok(None);
                };
                let candidate = ChainPosition { slot, parameter }.canonical(self.intervals.len());
                if position
                    .as_ref()
                    .is_some_and(|previous| *previous != candidate)
                {
                    return Ok(None);
                }
                position = Some(candidate);
            }
        }
        Ok(position)
    }
}

/// Retain contributor nominations only for a phase that also performs sparse Root queries.
fn original_root_facts(source: &RetainedSphericalSource) -> Result<OriginalSphericalRootFacts> {
    let contributors = original_contributors(source)?;
    let chains = original_chains(
        source,
        contributors
            .iter()
            .map(|(&root, spans)| (root, spans.as_slice())),
    )?;
    Ok(OriginalSphericalRootFacts {
        contributors,
        chains,
    })
}

/// Nominate original native carriers from their raw geometric contributor names.
fn original_contributors(source: &RetainedSphericalSource) -> Result<BTreeMap<RootId, Vec<usize>>> {
    #[cfg(test)]
    super::ProjectionWork::record(|work| &mut work.root_preparations);
    let mut spans = BTreeMap::<RootId, Vec<usize>>::new();
    for span in 0..source.span_count() {
        let dart = even_dart(span)?;
        // This view exposes the raw geometric edge contributors across all
        // original rows. Attribute fractions and recipient scope are unused.
        for (binding, _) in source.span_bindings(dart) {
            let ids = spans.entry(binding.root()).or_default();
            if ids.last() != Some(&span) {
                ids.push(span);
            }
        }
    }
    Ok(spans)
}

/// Build complete chains, consuming transient contributor lists when no index is needed.
fn original_chains<Spans: AsRef<[usize]>>(
    source: &RetainedSphericalSource,
    contributors: impl IntoIterator<Item = (RootId, Spans)>,
) -> Result<BTreeMap<RootId, RootChain>> {
    let mut chains = BTreeMap::new();
    for (root, spans) in contributors {
        if !matches!(
            source.sources().source_root(root),
            Some(RootSourceData::SphericalEdge { .. })
        ) {
            continue;
        }
        let Some(ends) = source.original_images(root) else {
            continue;
        };
        if ends[0] == ends[1] {
            continue;
        }
        if let Some(chain) = carrier_chain(source, spans.as_ref(), ends)? {
            chains.insert(root, RootChain { intervals: chain });
        }
    }
    Ok(chains)
}

/// Lend one genuine original carrier containing every current nonareal input.
///
/// The first class is an unchanged spherical kernel: selected spans retain
/// their declared native primitives and each selected node has its canonical
/// input evaluator. Every selected span must contribute to the SAME complete
/// original chain, and every selected singleton must belong to that chain.
/// Selected areal faces, derived inputs, unrelated guards and missing ancestry
/// remain unavailable. No plane is fitted to sampled directions.
fn current_curve_from<'current>(
    source: &'current impl RegionSource,
    original: &'current RetainedSphericalSource,
    chains: &BTreeMap<RootId, RootChain>,
) -> Result<Option<CurrentSphericalCurve<'current>>> {
    let selected = source.closed_geometry_selection()?;
    if selected.faces.iter().any(|&selected| selected) {
        return Ok(None);
    }
    let Some(first_span) = selected.spans.iter().position(|&selected| selected) else {
        return Ok(None);
    };
    let mut candidates = original
        .span_bindings(even_dart(first_span)?)
        .map(|(binding, _)| binding.root())
        .filter(|root| chains.contains_key(root))
        .collect::<BTreeSet<_>>();
    for (span, &selected) in selected.spans.iter().enumerate() {
        if !selected || span == first_span {
            continue;
        }
        let roots = original
            .span_bindings(even_dart(span)?)
            .map(|(binding, _)| binding.root())
            .collect::<BTreeSet<_>>();
        candidates.retain(|root| roots.contains(root));
        if candidates.is_empty() {
            return Ok(None);
        }
    }
    for root in candidates {
        let chain = &chains[&root];
        let nodes = chain
            .intervals
            .iter()
            .flat_map(|interval| original.span_nodes(interval.span()))
            .collect::<BTreeSet<_>>();
        if selected.nodes.iter().enumerate().any(|(node, &selected)| {
            selected
                && !nodes.contains(&u32::try_from(node).expect("admitted original native node ID"))
        }) {
            continue;
        }
        let Some(RootSourceData::SphericalEdge { frame, points }) =
            original.sources().source_root(root)
        else {
            unreachable!("a spherical carrier chain retains its original spherical edge");
        };
        let pair = match frame.original_spherical_carrier(points)? {
            OriginalSphericalCarrier::Minor(pair) => pair,
            OriginalSphericalCarrier::Constant | OriginalSphericalCarrier::Unresolved => {
                continue;
            },
        };
        return Ok(Some(CurrentSphericalCurve {
            source: original,
            identity: super::current_source_identity(source),
            pair,
        }));
    }
    Ok(None)
}

impl OriginalSphericalRootDomain<'_> {
    /// Native counterpart of an entire directed original spherical root.
    ///
    /// The Boolean reverses the stored root direction for a one-to-zero germ.
    /// `None` retains an unresolved obligation: it never proves exclusion.
    /// Numeric root fractions are checked only for whole-domain limits; genuine
    /// endpoint authority comes independently from the original construction.
    /// Callers intersect each returned native carrier with the SAME loan's
    /// surviving uses. This grants no field, endpoint preference or target host.
    pub(in crate::geometry::space_conversion::regions) fn whole_root(
        &self,
        germ: [&OriginalGeometryLocation; 2],
    ) -> Option<(&[OriginalNativeInterval], bool)> {
        let [
            OriginalGeometryLocation::Root {
                root: first,
                parameter: from,
            },
            OriginalGeometryLocation::Root {
                root: last,
                parameter: to,
            },
        ] = germ
        else {
            return None;
        };
        if first != last || !self.native.is_complete() {
            return None;
        }
        let reversed = if from.is_zero() && to.is_one() {
            false
        } else if from.is_one() && to.is_zero() {
            true
        } else {
            return None;
        };
        self.facts
            .chains
            .get(first)
            .map(|chain| (chain.intervals.as_slice(), reversed))
    }

    /// Native-clock counterpart of a whole or partial spherical germ.
    ///
    /// Partial limits use the declared original evaluator and this complete
    /// chain's native projection. No Root fraction is relabelled as a ray fraction.
    /// Missing carrier correspondence remains unresolved.
    ///
    /// Returned intervals describe the original germ, not current selection.
    /// Intersect them with THIS domain's surviving native uses, including points.
    /// A numerical limit grants no Event, original record, field or target-host
    /// authority. These native IDs expire with this current-domain loan.
    pub(in crate::geometry::space_conversion::regions) fn native_germ(
        &self,
        germ: [&OriginalGeometryLocation; 2],
    ) -> Result<Option<Vec<OriginalNativeInterval>>> {
        if let Some((chain, reversed)) = self.whole_root(germ) {
            return orient(chain.to_vec(), reversed).map(Some);
        }
        let [
            OriginalGeometryLocation::Root {
                root: first,
                parameter: from,
            },
            OriginalGeometryLocation::Root {
                root: last,
                parameter: to,
            },
        ] = germ
        else {
            return Ok(None);
        };
        if first != last || !self.native.is_complete() {
            return Ok(None);
        }
        for parameter in [from, to] {
            if parameter.try_cmp(&ExactRational::zero())?.is_lt()
                || parameter.try_cmp(&ExactRational::one())?.is_gt()
            {
                return Ok(None);
            }
        }
        let OriginalSource::Spherical(source) = self.native.original else {
            return Ok(None);
        };
        let Some(chain) = self.facts.chains.get(first) else {
            return Ok(None);
        };
        let positions = [
            chain.position(source, *first, from)?,
            chain.position(source, *first, to)?,
        ];
        let [Some(from_position), Some(to_position)] = positions else {
            return Ok(None);
        };
        let direction = from.try_cmp(to)?;
        let native_direction = from_position.compare(&to_position)?;
        if !native_direction.is_eq() && direction != native_direction {
            // A reversed native order cannot stand for this directed root germ.
            return Ok(None);
        }
        let reversed = direction.is_gt();
        let [lower, upper] = if reversed {
            [to_position, from_position]
        } else {
            [from_position, to_position]
        };
        orient(chain.restrict_between(&lower, &upper)?, reversed).map(Some)
    }
}

impl RootChain {
    /// Restrict an ordered pair of positions issued by this same chain.
    fn restrict_between(
        &self,
        lower: &ChainPosition,
        upper: &ChainPosition,
    ) -> Result<Vec<OriginalNativeInterval>> {
        #[expect(
            clippy::indexing_slicing,
            reason = "both limits were ordered in this chain before restriction"
        )]
        let window = &self.intervals[lower.slot..=upper.slot];
        let zero = ExactRational::zero();
        let one = ExactRational::one();
        let mut output = Vec::with_capacity(window.len());
        for (index, interval) in window.iter().enumerate() {
            let start = if index == 0 { &lower.parameter } else { &zero };
            let end = if index == window.len().wrapping_sub(1) {
                &upper.parameter
            } else {
                &one
            };
            output.push(interval.restrict([start, end])?);
        }
        Ok(output)
    }
}

impl ChainPosition {
    /// Coalesce the two native names of one genuine chain junction.
    ///
    /// This ordering alias creates no original endpoint or field receipt.
    fn canonical(mut self, length: usize) -> Self {
        if self.parameter.is_one() && self.slot.wrapping_add(1) < length {
            self.slot = self.slot.wrapping_add(1);
            self.parameter = ExactRational::zero();
        }
        self
    }

    fn compare(&self, other: &Self) -> Result<std::cmp::Ordering> {
        let order = self.slot.cmp(&other.slot);
        if order.is_eq() {
            self.parameter.try_cmp(&other.parameter)
        } else {
            Ok(order)
        }
    }
}

/// Preserve each native use while reversing the original germ's traversal.
fn orient(
    mut intervals: Vec<OriginalNativeInterval>,
    reversed: bool,
) -> Result<Vec<OriginalNativeInterval>> {
    if reversed {
        intervals.reverse();
        for interval in &mut intervals {
            *interval = interval.restrict([&ExactRational::one(), &ExactRational::zero()])?;
        }
    }
    Ok(intervals)
}

/// Prove that every nominated native carrier belongs to one simple whole arc.
fn carrier_chain(
    source: &RetainedSphericalSource,
    spans: &[usize],
    ends: [u32; 2],
) -> Result<Option<Vec<OriginalNativeInterval>>> {
    let mut incident = BTreeMap::<u32, Vec<(usize, u32)>>::new();
    for &span in spans {
        let [a, b] = source.span_nodes(span);
        if a == b {
            return Ok(None);
        }
        let dart = even_dart(span)?;
        incident.entry(a).or_default().push((span, dart));
        incident.entry(b).or_default().push((span, dart ^ 1));
    }
    if incident
        .iter()
        .any(|(node, spans)| spans.len() != if ends.contains(node) { 1 } else { 2 })
    {
        return Ok(None);
    }
    let mut chain = Vec::with_capacity(spans.len());
    let mut node = ends[0];
    let mut previous = None;
    while chain.len() < spans.len() {
        let Some((span, dart)) = incident
            .get(&node)
            .and_then(|spans| spans.iter().find(|(span, _)| Some(*span) != previous))
        else {
            return Ok(None);
        };
        chain.push(OriginalNativeInterval::whole(*dart));
        previous = Some(*span);
        node = source.span_endpoint(*span, dart & 1 == 0);
        if node == ends[1] {
            return Ok((chain.len() == spans.len()).then_some(chain));
        }
    }
    Ok(None)
}

fn even_dart(span: usize) -> Result<u32> {
    u32::try_from(span)
        .map_err(|_| ResourceError::SizeOverflow)?
        .checked_mul(2)
        .ok_or_else(|| ResourceError::SizeOverflow.into())
}
