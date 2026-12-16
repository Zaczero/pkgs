//! Invocation-local source topology before mapped assignment and field staging.
//!
//! Ordinary views delegate directly. A finite bank partition owns derived native
//! pieces over one unchanged source catalog; coincident cut sites in different
//! pieces remain different nodes. The source selector and coordinate executor
//! stay outside this owner.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

mod members;
mod mercator;

use super::super::RequestedImage;
use super::intervals::OutwardXYBounds;
use super::sampling::{
    BankSiteSampler, GeometryUseIdentity, GuardSiteSample, IdentifiedGeometryUse, SourceBankSample,
    SourcePositionBounds, SourcePositioning, SourcePositioningEnclosure, SourceSiteSampler,
};
use super::sewing::{SewnCells, SourceSide, SourceSpan, SourceUse};
use super::window::WindowSource;
use super::{
    FieldDemand, PublicationCause, RegionReference, RegionSource, RegionSourceSeed,
    RequestedAdmission, SpaceCoordinateRequest, SpanSampling, TargetAdmission,
};
use crate::collections::csr::CsrRows;
use crate::error::{ResourceError, Result};
use crate::geometry::graph::support::{PolygonFaces, RowSupport};
use crate::geometry::graph::{
    ArealLayout, CellSelection, CellTopology, SelectedLayout, forward_dart, restricted_row_layouts,
    selected_layout,
};
use crate::geometry::ordinates::{
    RequestProvenance, RequestRowInput, RootCatalog as _, RootId, RootRequest, RootSourceData,
    SourceParameterUncertainty,
};
use crate::geometry::segments::interpolation::interpolate_rational_segment;
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::segments::projection::project_rational_segment;
use crate::geometry::sources::{OriginalScope, SourceCatalog};
use crate::geometry::{
    Bounds, CoordinateAxes, ExactRational, GeometryErrorKind, Point, SourceEnvelope,
    TopologyDomain, topology,
};

mod coordinate_circle;
mod correspondence;
mod current_restriction;
mod geometry;
mod input_restriction;
mod parameters;
mod restriction;
pub(in crate::geometry::space_conversion) use coordinate_circle::SourceCircle;
pub(in crate::geometry::space_conversion::regions) use geometry::{
    NativeBracketRelation, NativeIntervalPosition, OriginalNativeInterval,
};
pub(super) use input_restriction::CurrentInputRestriction;
use parameters::BankParameterSampler;
pub(in crate::geometry::space_conversion::regions) use parameters::{
    original_longitude_near_anchor, original_point_near_anchor, original_point_near_span,
};
use restriction::SourceRestriction;
pub(super) use restriction::{SourceReplacement, SourceRestrictionDrawing, WindowClosure};

use super::sampling::source_position_bounds;

/// Topology and sampler ownership, independent of mapped-coordinate representation.
pub(super) enum SourceView<C, Derived = DerivedBankView<C>> {
    Native(C),
    Banked(Derived),
}

impl<C: RegionSource> SourceView<C> {
    /// The unchanged native view underlying every invocation-local bank partition.
    ///
    /// Source-named replacement instructions use this stable sampler namespace,
    /// not the former bank graph's temporary dart or mapped-chord IDs.
    pub(super) fn native_source(&self) -> &C {
        match self {
            Self::Native(source) => source,
            Self::Banked(source) => source.source.as_ref(),
        }
    }

    /// Enclose the CURRENT restricted pieces, including their generated guards.
    ///
    /// `None` retains an unchanged native owner's original support authority.
    /// Direct windows and banked views keep their connected drawing components
    /// separate; discarded support and gaps between components are not restored.
    /// A bounded chart face lies in the hull of its complete boundary curves.
    /// Every bound includes actual per-use positioning; unavailable facts remain
    /// unbounded rather than disappearing from source demand.
    pub(super) fn current_bank_envelopes(&self) -> Result<Option<Vec<SourceEnvelope>>> {
        let source = match self {
            Self::Native(source) if source.restricts_original_support() => {
                if let Some(envelopes) = source.current_drawing_envelopes()? {
                    return Ok(Some(envelopes));
                }
                // A closed native restriction supplies no opened-component
                // authority. Retain its existing whole-chart enclosure instead.
                let mut bounds = None;
                for span in 0..source.span_count() {
                    let dart = forward_dart(span);
                    let Some(cover) = source.native_span_coordinate_cover(dart)? else {
                        return Ok(Some(vec![SourceEnvelope::Unbounded]));
                    };
                    bounds = Some(bounds.map_or(cover, |old| hull_bounds(old, cover)));
                }
                for node in super::source_cell_nodes(source)? {
                    let Some(cover) = geometry_positioning_cover(&source.site_sampler(node))?
                    else {
                        return Ok(Some(vec![SourceEnvelope::Unbounded]));
                    };
                    bounds = Some(bounds.map_or(cover, |old| hull_bounds(old, cover)));
                }
                return Ok(Some(
                    bounds
                        .into_iter()
                        .map(SourceEnvelope::Coordinates)
                        .collect(),
                ));
            },
            Self::Native(_) => return Ok(None),
            Self::Banked(source) => source,
        };
        source.current_drawing_envelopes()
    }

    /// Retire an attempt's source drawing while retaining its unchanged authority.
    pub(super) fn into_native_owner(self) -> Arc<C> {
        match self {
            Self::Native(source) => Arc::new(source),
            Self::Banked(DerivedBankView { source, .. }) => source,
        }
    }
}

/// Complete input envelopes of connected CURRENT drawings, including sewn uses.
///
/// Connectivity belongs to current cells, not original roots or physical seam
/// aliases. Selected faces join their boundary components and hosted isolated
/// nodes; unselected faces do not fill gaps between retained guard components.
/// The caller supplies selection in its actual planar drawing.
pub(super) fn component_envelopes(
    source: &impl RegionSource,
    face_selected: impl Fn(u32) -> bool,
) -> Result<Vec<SourceEnvelope>> {
    if face_selected(0) {
        return Ok(vec![SourceEnvelope::Unbounded]);
    }
    let nodes = source.node_count();
    let size = nodes.wrapping_add(source.face_count());
    let mut components = crate::collections::UnionFind::new(size);
    // Face slots are grouping scratch, not new incidence or sampled hosts.
    for span in 0..source.span_count() {
        let [first, last] = source.span_nodes(span).map(|node| node as usize);
        components.union(first, last);
        let dart = forward_dart(span);
        for face in [source.left_face(dart), source.left_face(dart ^ 1)] {
            if face_selected(face) {
                components.union(first, nodes.wrapping_add(face as usize));
            }
        }
    }
    for (node, face) in source.isolated_hosts() {
        if face_selected(face) {
            components.union(node as usize, nodes.wrapping_add(face as usize));
        }
    }
    let mut covers = ComponentEnvelopes {
        slots: vec![None; size],
        bounds: Vec::new(),
    };
    for node in 0..nodes {
        let root = components.find_with_work(node, &mut crate::work::Unmetered)?;
        let node = u32::try_from(node).expect("admitted current source node domain");
        let cover = geometry_positioning_cover(&source.site_sampler(node))?;
        covers.add_node(root, cover);
    }
    for span in 0..source.span_count() {
        let root = components.find_with_work(
            source.span_endpoint(span, false) as usize,
            &mut crate::work::Unmetered,
        )?;
        let existing = covers.span_component(root);
        let dart = forward_dart(span);
        let cover = source.native_span_coordinate_cover(dart)?;
        ComponentEnvelopes::include(existing, cover);
    }
    Ok(covers
        .bounds
        .into_iter()
        .map(|cover| cover.map_or(SourceEnvelope::Unbounded, SourceEnvelope::Coordinates))
        .collect())
}

/// Maps representatives to output envelope rows in first native node order.
struct ComponentEnvelopes {
    slots: Vec<Option<usize>>,
    bounds: Vec<Option<Bounds>>,
}

impl ComponentEnvelopes {
    #[expect(
        clippy::indexing_slicing,
        reason = "the union-find root indexes its component slot and enrolled slots index the envelope rows"
    )]
    fn add_node(&mut self, root: usize, cover: Option<Bounds>) {
        let slot = &mut self.slots[root];
        if let Some(index) = *slot {
            Self::include(&mut self.bounds[index], cover);
        } else {
            *slot = Some(self.bounds.len());
            self.bounds.push(cover);
        }
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "the span's endpoint already enrolled its component in these rows"
    )]
    fn span_component(&mut self, root: usize) -> &mut Option<Bounds> {
        let slot = self.slots[root].expect("every span retains its already visited endpoint");
        &mut self.bounds[slot]
    }

    /// A missing bound from any contributing source use leaves the component unbounded.
    fn include(existing: &mut Option<Bounds>, cover: Option<Bounds>) {
        *existing = existing
            .zip(cover)
            .map(|(old, next)| hull_bounds(old, next));
    }
}

/// Include every actual node input, even when all sewn uses are native ties.
pub(super) fn geometry_positioning_cover(
    sampler: &impl SourceSiteSampler,
) -> Result<Option<Bounds>> {
    use std::ops::ControlFlow;

    let mut bounds = None;
    let traversal = super::sampling::try_visit_geometry_uses(sampler, |leaf| {
        let Some(cover) = positioning_cover(&leaf)? else {
            return Ok(ControlFlow::Break(()));
        };
        bounds = Some(bounds.map_or(cover, |old| hull_bounds(old, cover)));
        Ok(ControlFlow::Continue(()))
    })?;
    Ok(if traversal.is_continue() {
        bounds
    } else {
        None
    })
}

impl<'map, 'request, C: RegionSource> RegionSourceSeed<'map, 'request, C> {
    /// Preserve the ordinary source fast path at the canonical preparation owner.
    ///
    /// `new_view` owns all layout/reference/recipient/live/request/path preparation.
    /// A bank replacement calls that same owner with its new topology, rather than
    /// transplanting any staging from the former view.
    pub(super) fn new(
        source: C,
        layout: SelectedLayout,
        reference: RegionReference,
        admission: TargetAdmission,
        axes: CoordinateAxes,
        coordinates: &'map SpaceCoordinateRequest<'request>,
        field_demand: FieldDemand,
    ) -> Result<Self> {
        Self::new_view(
            SourceView::Native(source),
            layout,
            reference,
            RequestedAdmission::Known(admission),
            axes,
            coordinates,
            field_demand,
        )
    }

    /// Stage actual source obligations without asserting a target admission.
    ///
    /// The source reference retains native semantic walls and complete occupancy;
    /// it needs no global atlas wall or presumed unselected target point.
    pub(super) fn deferred(
        source: C,
        layout: SelectedLayout,
        reference: RegionReference,
        obligations: super::admission::SourceObligations,
        axes: CoordinateAxes,
        coordinates: &'map SpaceCoordinateRequest<'request>,
        field_demand: FieldDemand,
    ) -> Result<Self> {
        Self::new_view(
            SourceView::Native(source),
            layout,
            reference,
            RequestedAdmission::Deferred(obligations),
            axes,
            coordinates,
            field_demand,
        )
    }

    /// The actual replacement graph establishes semantic layout and face occupancy.
    pub(super) fn from_banks(
        derived: DerivedBankView<C>,
        admission: RequestedAdmission,
        axes: CoordinateAxes,
        coordinates: &'map SpaceCoordinateRequest<'request>,
        requested_image: &'map RequestedImage,
        field_demand: FieldDemand,
    ) -> Result<Self> {
        let layout = derived.selected_layout();
        let reference = RegionReference::regional(
            &derived,
            &layout,
            (0..derived.face_count()).map(|face| derived.face_selected(face as u32)),
            false,
        )?;
        let mut seed = Self::new_view(
            SourceView::Banked(derived),
            layout,
            reference,
            admission,
            axes,
            coordinates,
            field_demand,
        )?;
        seed.requested_image = requested_image;
        Ok(seed)
    }
}
/// One generated bank site's geometry and independent original field bindings.
///
/// Requests locate EACH original on the same directed side as `sample`, before
/// any Z transformation or aggregation. A limit never acquires retained endpoint
/// provenance merely because its numerical parameter rounds to zero or one.
pub(super) struct BankSiteBinding {
    pub(super) sample: SourceBankSample,
    /// Additional incident geometric approaches at this SAME logical source site.
    ///
    /// One representative executes XY, but each independent approach contributes
    /// its complete positioning obligation before the shared node is admitted.
    other_samples: Vec<SourceBankSample>,
    /// Actual original-source locations, independent of shared geometry.
    fields: Vec<BankFieldUse>,
}

/// Originals authentically sampled at one source position before Z aggregation.
struct BankFieldUse {
    position: [ExactRational; 2],
    requests: Vec<RootRequest>,
}

/// One bank site's source recipe and its applicable original-field authority.
pub(super) enum BankSite {
    Carrier(BankSiteBinding),
    /// An admitted native-view guard carries no fabricated original use.
    Guard(GuardSiteSample),
}

impl From<BankSiteBinding> for BankSite {
    fn from(binding: BankSiteBinding) -> Self {
        Self::Carrier(binding)
    }
}

impl BankSite {
    fn requests(&self) -> impl Iterator<Item = &RootRequest> {
        match self {
            Self::Carrier(binding) => Either::Native(binding.requests()),
            Self::Guard(_) => Either::Banked(std::iter::empty()),
        }
    }

    pub(super) fn sampler<'source, C: RegionSource>(
        &'source self,
        source: &'source C,
    ) -> impl SourceSiteSampler + 'source {
        self.sampler_for_carrier(source, None)
    }

    fn sampler_for_carrier<'source, C: RegionSource>(
        &'source self,
        source: &'source C,
        carrier: Option<usize>,
    ) -> impl SourceSiteSampler + 'source {
        match self {
            Self::Carrier(binding) => Either::Native(BoundBankSampler {
                source,
                binding,
                sample: binding.sample_for_carrier(carrier),
            }),
            Self::Guard(sample) => Either::Banked(sample),
        }
    }

    /// Actual endpoint motions belonging to this site's independent source uses.
    ///
    /// A corridor may retain these known incidences; this does not excuse a
    /// nonincident original constraint inside the source-side swept region.
    pub(super) fn visit_approaches(
        &self,
        source: &impl RegionSource,
        mut visit: impl FnMut([ExactRational; 2]) -> Result<()>,
    ) -> Result<()> {
        match self {
            Self::Carrier(binding) => {
                for sample in std::iter::once(&binding.sample).chain(&binding.other_samples) {
                    visit(source.sample_native_fraction(sample.dart, &sample.parameter)?)?;
                }
            },
            Self::Guard(sample) => visit(sample.sample_exact_xy()?)?,
        }
        Ok(())
    }

    /// Tighten every approach contributing to this shared positioning obligation.
    ///
    /// Guard clearance can require less source motion than the target accuracy
    /// goal. Each carrier keeps its own cut/parameter clock and rebuilds its
    /// fields at that actual approach. Keeping peers' old brackets would leave
    /// the shared enclosure unchanged while the representative narrows forever.
    pub(super) fn narrow_approaches(
        &mut self,
        source: &impl RegionSource,
        logical: &[ExactRational; 2],
    ) -> Result<bool> {
        match self {
            Self::Carrier(binding) => {
                let mut replacement: Option<BankSiteBinding> = None;
                let mut changed = false;
                for original in std::iter::once(&binding.sample).chain(&binding.other_samples) {
                    let mut sample = original.clone();
                    let parameter = sample
                        .parameter
                        .try_add(&sample.cut)?
                        .try_product(&ExactRational::from_f64(0.5))?;
                    if parameter != sample.parameter && parameter != sample.cut {
                        changed = true;
                        sample.parameter = parameter;
                        sample.bracket = if sample.parameter.try_cmp(&sample.cut)?.is_lt() {
                            [sample.parameter.clone(), sample.cut.clone()]
                        } else {
                            [sample.cut.clone(), sample.parameter.clone()]
                        };
                    }
                    let Some(other) = BankSiteBinding::on_planar_carrier(source, sample)? else {
                        return Ok(false);
                    };
                    if let Some(replacement) = &mut replacement {
                        replacement.include_original_uses(other);
                    } else {
                        replacement = Some(other);
                    }
                }
                if !changed {
                    return Ok(false);
                }
                *binding = replacement.expect("a binding has its representative carrier");
            },
            Self::Guard(guard) => {
                let previous = guard.sample_exact_xy()?;
                let position = [
                    previous[0]
                        .try_add(&logical[0])?
                        .try_product(&ExactRational::from_f64(0.5))?,
                    previous[1]
                        .try_add(&logical[1])?
                        .try_product(&ExactRational::from_f64(0.5))?,
                ];
                if position == previous {
                    return Ok(false);
                }
                let bounds =
                    SourcePositionBounds::from_points([logical.clone(), position.clone()])?;
                *guard = GuardSiteSample::at(position, Some(bounds));
            },
        }
        Ok(true)
    }
}

impl BankSiteBinding {
    /// The SAME authentic use selected by directed endpoint sampling.
    fn sample_for_carrier(&self, carrier: Option<usize>) -> &SourceBankSample {
        carrier
            .and_then(|carrier| {
                std::iter::once(&self.sample)
                    .chain(&self.other_samples)
                    .find(|sample| (sample.dart / 2) as usize == carrier)
            })
            .unwrap_or(&self.sample)
    }

    /// Slot of this immutable actual approach, independent of representative order.
    fn sample_index(&self, sample: &SourceBankSample) -> usize {
        std::iter::once(&self.sample)
            .chain(&self.other_samples)
            .position(|candidate| std::ptr::eq(candidate, sample))
            .expect("a bound sampler selects one of its retained actual approaches")
    }
    /// Original requests retain their authoritative per-use source location.
    pub(super) fn requests(&self) -> impl Iterator<Item = &RootRequest> {
        self.fields.iter().flat_map(|field| &field.requests)
    }

    /// Add incident originals from the SAME admitted logical site and bank.
    ///
    /// The source controller qualifies the correspondence. Each other carrier's
    /// actual source position remains attached to its requests; the common
    /// geometry representative never supplies another original's field input.
    pub(super) fn include_original_uses(&mut self, other: Self) {
        self.other_samples.push(other.sample);
        self.other_samples.extend(other.other_samples);
        self.fields.extend(other.fields);
    }

    /// Bind all eligible straight originals to the actual geometric approach.
    ///
    /// The rational source position is located analytically on EACH original
    /// carrier and reconstructed there before admitting the binding. Thus
    /// geometry and original Z share one bank without an independent numerical
    /// inverse. Directed bracket endpoints transport the positioning uncertainty;
    /// every request is projected provenance, including parameters zero and one.
    /// A nonstraight or mismatched carrier remains unavailable to this mechanism.
    pub(super) fn on_planar_carrier(
        source: &impl RegionSource,
        sample: SourceBankSample,
    ) -> Result<Option<Self>> {
        let position = source.sample_native_fraction(sample.dart, &sample.parameter)?;
        let bracket = [
            source.sample_native_fraction(sample.dart, &sample.bracket[0])?,
            source.sample_native_fraction(sample.dart, &sample.bracket[1])?,
        ];
        let ranges = super::coalesced_source_ranges(source.source_ranges(sample.dart)?)?;
        let mut requests = Vec::with_capacity(ranges.len());
        for (root, [start, end]) in ranges {
            let points = match source.source_catalog().source_root(root) {
                Some(RootSourceData::PlanarEdge(points)) => points,
                // Genuine original points belong only to their actual native
                // tie site, never a generated one-sided geometric limit.
                Some(RootSourceData::Point(_)) => continue,
                Some(RootSourceData::ChartEdge { .. } | RootSourceData::SphericalEdge { .. })
                | None => return Ok(None),
            };
            let points = points.map(|point| {
                [
                    ExactRational::from_f64(point.x),
                    ExactRational::from_f64(point.y),
                ]
            });
            let locate = |point: &[ExactRational; 2]| -> Result<Option<ExactRational>> {
                let parameter = project_rational_segment(&points, point)?;
                if parameter.try_cmp(&start)?.is_lt() || parameter.try_cmp(&end)?.is_gt() {
                    return Ok(None);
                }
                let reconstructed = interpolate_rational_segment(&points, &parameter)?;
                Ok((reconstructed == *point).then_some(parameter))
            };
            let Some(parameter) = locate(&position)? else {
                return Ok(None);
            };
            let mut radius = 0.0_f64;
            for boundary in &bracket {
                let Some(boundary) = locate(boundary)? else {
                    return Ok(None);
                };
                let (lower, upper) = boundary.try_subtract(&parameter)?.outward_bounds()?;
                radius = radius.max(lower.abs()).max(upper.abs());
            }
            requests.push(RootRequest::projected_with_work(
                root,
                parameter,
                SourceParameterUncertainty::Bounded(radius),
                &mut crate::work::Unmetered,
            )?);
        }
        let fields = if requests.is_empty() {
            Vec::new()
        } else {
            vec![BankFieldUse { position, requests }]
        };
        Ok(Some(Self {
            sample,
            other_samples: Vec::new(),
            fields,
        }))
    }
}

/// The chosen geometry sample with every incident approach's positioning facts.
struct BoundBankSampler<'source, C> {
    source: &'source C,
    binding: &'source BankSiteBinding,
    sample: &'source SourceBankSample,
}

impl<C: RegionSource> SourceSiteSampler for BoundBankSampler<'_, C> {
    fn geometry_use_identity(&self) -> GeometryUseIdentity {
        GeometryUseIdentity::binding(self.binding.sample_index(self.sample))
    }
    fn sample_xy(&self) -> Result<Point> {
        BankSiteSampler {
            source: self.source,
            sample: self.sample,
        }
        .sample_xy()
    }

    fn sample_exact_xy(&self) -> Result<[ExactRational; 2]> {
        BankSiteSampler {
            source: self.source,
            sample: self.sample,
        }
        .sample_exact_xy()
    }

    fn positioning(&self) -> SourcePositioning<'_> {
        SourcePositioning::OneSided(self)
    }

    fn visit_geometry_uses(
        &self,
        visit: &mut dyn FnMut(&dyn SourceSiteSampler) -> std::ops::ControlFlow<()>,
    ) -> Result<std::ops::ControlFlow<()>> {
        let selected = self.binding.sample_index(self.sample);
        for (index, sample) in std::iter::once((selected, self.sample)).chain(
            std::iter::once(&self.binding.sample)
                .chain(&self.binding.other_samples)
                .enumerate()
                .filter(|(index, _)| *index != selected),
        ) {
            let leaf = BankSiteSampler {
                source: self.source,
                sample,
            };
            let leaf = IdentifiedGeometryUse {
                sampler: &leaf,
                identity: GeometryUseIdentity::binding(index),
            };
            if visit(&leaf).is_break() {
                return Ok(std::ops::ControlFlow::Break(()));
            }
        }
        Ok(std::ops::ControlFlow::Continue(()))
    }
}

impl<C: RegionSource> SourcePositioningEnclosure for BoundBankSampler<'_, C> {
    fn source_bounds(&self) -> Result<Option<SourcePositionBounds>> {
        let mut cover: Option<SourcePositionBounds> = None;
        for sample in std::iter::once(&self.binding.sample).chain(&self.binding.other_samples) {
            let Some(bounds) = (BankSiteSampler {
                source: self.source,
                sample,
            })
            .source_bounds()?
            else {
                return Ok(None);
            };
            if let Some(cover) = &mut cover {
                cover.include(bounds)?;
            } else {
                cover = Some(bounds);
            }
        }
        Ok(cover)
    }
}

/// An admitted native restriction and sparse one-sided endpoint recipes.
///
/// The restriction owns cut-boundary closure, face parents and native fans.
/// Bindings change evaluation, not those logical coordinates or incidences.
pub(super) struct BankPiece<C> {
    view: SourceRestriction<C>,
    bindings: BTreeMap<u32, BankSite>,
    /// Derived cut guards, independently of coincident original carrier ancestry.
    approach_spans: BTreeSet<usize>,
}

/// Sparse source-evaluation instructions issued by one admitted bank producer.
///
/// An approach span uses a derived straight native-view sampler between endpoint
/// recipes, not a target chord or an interpolated coordinate-operation result.
/// It has no original-support use in THIS piece, even when the restriction
/// carrier has original ancestry. The producer preserves those original uses
/// on their actual tie bank, qualifies the source-side corridor and retains the
/// endpoints' directed uncertainty.
#[derive(Default)]
pub(super) struct BankPieceBindings {
    pub(super) sites: BTreeMap<u32, BankSite>,
    pub(super) approach_spans: BTreeSet<usize>,
}

/// A node in one piece of the canonical source-only assembly input.
#[derive(Clone, Copy)]
pub(super) struct BankNode {
    pub(super) piece: usize,
    pub(super) node: u32,
}

/// A directed native boundary in one source piece, before source sewing.
#[derive(Clone, Copy)]
pub(super) struct BankDart {
    pub(super) piece: usize,
    pub(super) dart: u32,
}

/// A complete source partition and its locally qualified interface incidence.
///
/// Pairs name THIS piece sequence, never mapped chords or reader components.
/// The producer aligns subdivisions and qualifies each named C0 interface.
/// Opposite directed exterior sides are paired; jump ports remain unpaired.
pub(super) struct BankAssembly<C> {
    pub(super) pieces: Vec<BankPiece<C>>,
    pub(super) nodes: Vec<[BankNode; 2]>,
    pub(super) spans: Vec<[BankDart; 2]>,
    /// Whole physical source fibers declared by the qualified source producer.
    pub(super) collapsed: Vec<BankDart>,
}

/// Native bank data after an inspection's source borrow has ended.
struct BankDrawing {
    drawing: SourceRestrictionDrawing,
    bindings: BTreeMap<u32, BankSite>,
    approach_spans: BTreeSet<usize>,
}

impl<C> BankAssembly<C> {
    /// A partition whose qualified banks have no source-fiber identifications.
    pub(super) const fn disjoint(pieces: Vec<BankPiece<C>>) -> Self {
        Self {
            pieces,
            nodes: Vec::new(),
            spans: Vec::new(),
            collapsed: Vec::new(),
        }
    }
}

/// Coordinate held constant by a continuous native bank interface.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum InterfaceAxis {
    X,
    Y,
}

impl InterfaceAxis {
    pub(super) const ALL: [Self; 2] = [Self::X, Self::Y];

    /// Provider axis for native grid-interface queries.
    pub(super) const fn index(self) -> usize {
        match self {
            Self::X => 0,
            Self::Y => 1,
        }
    }

    /// Place the interface-normal coordinate first and the along-axis second.
    /// The same exchange turns a normal/along pair back into original XY order.
    pub(super) fn normal_and_along<T>(self, [x, y]: [T; 2]) -> [T; 2] {
        match self {
            Self::X => [x, y],
            Self::Y => [y, x],
        }
    }

    /// Exact rectangle bounds on the held axis and on its interface interval.
    pub(super) const fn normal_and_along_bounds<T>(
        self,
        [west, south, east, north]: &[T; 4],
    ) -> [[&T; 2]; 2] {
        match self {
            Self::X => [[west, east], [south, north]],
            Self::Y => [[south, north], [west, east]],
        }
    }
}

impl<C: RegionSource> BankAssembly<C> {
    #[expect(
        clippy::indexing_slicing,
        reason = "named interface sides address pieces of this assembly"
    )]
    fn interface_piece(&self, piece: usize) -> &BankPiece<C> {
        &self.pieces[piece]
    }

    /// Identify an already-qualified local C0 interface after contact alignment.
    ///
    /// The source controller supplies the named interface and its continuity;
    /// this operation only matches its exact, opposite exterior subdivisions.
    /// A missing counterpart leaves the assembly untouched and unresolved.
    pub(super) fn try_identify_interface(
        &mut self,
        [left_piece, right_piece]: [usize; 2],
        axis: InterfaceAxis,
        coordinate: &ExactRational,
        [lower_limit, upper_limit]: [&ExactRational; 2],
    ) -> Result<bool> {
        let boundary = |piece: usize| -> Result<Vec<(ExactRational, ExactRational, u32)>> {
            let view = &self.interface_piece(piece).view;
            let mut spans = Vec::new();
            for span in 0..view.span_count() {
                let [first, last] = view.span_nodes(span);
                let first = view.source_exact_site(first)?;
                let last = view.source_exact_site(last)?;
                let [[a, mut lower], [b, mut upper]] =
                    [first, last].map(|point| axis.normal_and_along(point));
                if a != *coordinate || b != *coordinate {
                    continue;
                }
                if lower.try_cmp(&upper)?.is_gt() {
                    std::mem::swap(&mut lower, &mut upper);
                }
                if lower.try_cmp(lower_limit)?.is_lt() || upper.try_cmp(upper_limit)?.is_gt() {
                    continue;
                }
                let dart = (span as u32).wrapping_mul(2);
                let exterior = if view.left_face(dart) == 0 {
                    dart
                } else if view.left_face(dart ^ 1) == 0 {
                    dart ^ 1
                } else {
                    return Ok(Vec::new());
                };
                spans.push((lower, upper, exterior));
            }
            try_sort_by(&mut spans, |a, b| {
                Ok(a.0.try_cmp(&b.0)?.then(a.1.try_cmp(&b.1)?))
            })?;
            Ok(spans)
        };
        let left = boundary(left_piece)?;
        let right = boundary(right_piece)?;
        if left.is_empty() || left.len() != right.len() {
            return Ok(false);
        }
        if left.first().is_none_or(|span| span.0 != *lower_limit)
            || left.last().is_none_or(|span| span.1 != *upper_limit)
            || left.array_windows().any(|[prior, next]| prior.1 != next.0)
        {
            return Ok(false);
        }
        for (left, right) in left.iter().zip(&right) {
            if left.0 != right.0 || left.1 != right.1 {
                return Ok(false);
            }
        }
        self.spans
            .extend(left.into_iter().zip(right).map(|(left, right)| {
                [
                    BankDart {
                        piece: left_piece,
                        dart: left.2,
                    },
                    BankDart {
                        piece: right_piece,
                        dart: right.2,
                    },
                ]
            }));
        Ok(true)
    }
}

impl<C: RegionSource> BankPiece<C> {
    fn into_drawing(self) -> BankDrawing {
        let Self {
            view,
            bindings,
            approach_spans,
        } = self;
        let drawing = match view {
            SourceView::Native(view) => {
                let (source, drawing) = view.into_drawing();
                drop(source);
                SourceRestrictionDrawing::Straight(drawing)
            },
            SourceView::Banked(view) => SourceRestrictionDrawing::Spherical(view),
        };
        BankDrawing {
            drawing,
            bindings,
            approach_spans,
        }
    }
}

impl<C: RegionSource> BankPiece<C> {
    /// Construct a fixture bank through the actual window and binding owners.
    #[cfg(test)]
    pub(super) fn restrict(
        source: &Arc<C>,
        bounds: Bounds,
        selection: &CellSelection,
        bind: impl FnOnce(&C, &WindowSource<Arc<C>>) -> Result<BankPieceBindings>,
    ) -> Result<Self> {
        let view = WindowSource::build_windows(Arc::clone(source), &[bounds], selection)?;
        let instructions = bind(source.as_ref(), &view)?;
        Ok(Self::from_bound_window(view, instructions))
    }

    /// Consume a completed source-window binding pass before any target staging.
    pub(super) fn from_bound_window(
        view: WindowSource<Arc<C>>,
        instructions: BankPieceBindings,
    ) -> Self {
        let BankPieceBindings {
            sites: bindings,
            approach_spans,
        } = instructions;
        debug_assert!(
            bindings
                .keys()
                .all(|&node| (node as usize) < view.node_count()),
            "bank bindings use the new restriction's native-node namespace",
        );
        debug_assert!(
            bindings
                .values()
                .all(|binding| binding.requests().all(|request| {
                    matches!(request.provenance(), RequestProvenance::Projected(_))
                })),
            "one-sided bank approaches never assert retained original endpoints",
        );
        for &span in &approach_spans {
            debug_assert!(span < view.span_count());
        }
        Self {
            view: SourceView::Native(view),
            bindings,
            approach_spans,
        }
    }

    /// Whether this piece retains the carrier's actual original-support use.
    ///
    /// Derived face closure keeps native incidence while its original uses are
    /// projected only into the bank selected by authentic native execution.
    pub(super) fn original_span(&self, span: usize) -> bool {
        !self.approach_spans.contains(&span)
    }

    /// Whether a logical site's original point/tie belongs to this piece.
    pub(super) fn original_node(&self, node: u32) -> bool {
        !self.bindings.contains_key(&node)
    }

    /// Apply the SAME correspondence to any original closed-support scope.
    ///
    /// The graph owner takes downward closure after this projection: selected
    /// incident faces keep their derived guards, while an independent curve
    /// does not acquire a wrong-bank copy from that face's boundary.
    pub(super) fn project_original_support(&self, mut support: CellSelection) -> CellSelection {
        for &span in &self.approach_spans {
            if self.view.source_span_cell(span).is_some() {
                support.set_span(span, false);
            }
        }
        for &node in self.bindings.keys() {
            if !matches!(&self.view,SourceView::Native(view) if view.guard_node(node)) {
                support.set_node(node as usize, false);
            }
        }
        support
    }

    /// The piece's actual original geometry after guard and tie qualification.
    pub(super) fn selected_cells(&self) -> CellSelection {
        self.project_original_support(self.view.selected_cells())
    }

    /// Complete native input product of this Cartesian straight-window geometry.
    ///
    /// Native carriers and approached guards interpolate their own endpoints.
    /// Include closure of selected faces/spans even when an original tie belongs
    /// to another bank; independent field inputs do not expand this product.
    pub(super) fn straight_geometry_input_bounds(&self, source: &C) -> Result<Option<Bounds>> {
        if !matches!(source.source_catalog().domain, TopologyDomain::Cartesian) {
            return Ok(None);
        }
        let mut selected = self.selected_cells();
        for span in 0..self.view.span_count() {
            if selected.covers_span(&self.view, span) {
                for node in self.view.span_nodes(span) {
                    selected.set_node(node as usize, true);
                }
            }
        }
        let mut result: Option<Bounds> = None;
        for (node, selected) in selected.nodes.into_iter().enumerate() {
            if !selected {
                continue;
            }
            let sampler = self.site_sampler(source, node as u32);
            let Some(bounds) = super::sampling::geometry_use_position_bounds(&sampler)? else {
                return Ok(None);
            };
            // The held executor narrows these exact source positions first.
            // Nearest narrowing is monotone, including midpoint and zero ties.
            let bounds = Bounds::new_raw(
                bounds.lower[0].round()?,
                bounds.lower[1].round()?,
                bounds.upper[0].round()?,
                bounds.upper[1].round()?,
            );
            if let Some(result) = &mut result {
                result.include_bounds(bounds);
            } else {
                result = Some(bounds);
            }
        }
        Ok(result)
    }

    /// Project one unchanged original feature or polygon through this bank's uses.
    ///
    /// Scope IDs stay in the original catalog namespace across every piece.
    /// This selection keeps face closure and the actual-tie boundary as separate
    /// contributing support; final member liveness is decided after publication.
    pub(super) fn scoped_selection(&self, scope: OriginalScope) -> Result<CellSelection> {
        self.view
            .scoped_selection(scope)
            .map(|support| self.project_original_support(support))
    }

    fn site_sampler<'source>(
        &'source self,
        source: &'source C,
        node: u32,
    ) -> impl SourceSiteSampler + 'source {
        self.bindings.get(&node).map_or_else(
            || Either::Native(self.view.site_sampler(node)),
            |binding| Either::Banked(binding.sampler(source)),
        )
    }

    /// Sample THIS directed original use while retaining ALL shared positioning.
    fn span_site_sampler<'source>(
        &'source self,
        source: &'source C,
        node: u32,
        dart: u32,
    ) -> impl SourceSiteSampler + 'source {
        self.bindings.get(&node).map_or_else(
            || Either::Native(self.view.site_sampler(node)),
            |binding| {
                Either::Banked(
                    binding.sampler_for_carrier(
                        source,
                        self.view.source_span_cell((dart / 2) as usize),
                    ),
                )
            },
        )
    }

    /// Actual source guard endpoints, retaining the one canonical node recipes.
    fn approach_ends(&self, source: &C, dart: u32) -> Result<[[ExactRational; 2]; 2]> {
        let nodes = self.view.dart_nodes(dart);
        Ok([
            self.site_sampler(source, nodes[0]).sample_exact_xy()?,
            self.site_sampler(source, nodes[1]).sample_exact_xy()?,
        ])
    }

    /// Place a physical nomination on this approach's own declared input sheet.
    fn approach_input(
        &self,
        source: &C,
        dart: u32,
        point: [ExactRational; 2],
    ) -> Result<[ExactRational; 2]> {
        let frame = match self.view.source_catalog().domain {
            TopologyDomain::Cartesian => return Ok(point),
            TopologyDomain::Spherical(frame)
                if frame.longitude().unit().recognized_period().is_none() =>
            {
                return Ok(point);
            },
            TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => frame,
        };
        let ends = self.approach_ends(source, dart)?;
        original_point_near_anchor(frame, &ends[0], point)
    }
}

/// Prefix in the composite node, paired-span and bounded-face namespaces.
struct PieceOffset {
    node: u32,
    span: u32,
    /// A local bounded face f maps to face+f; all local exterior faces map to0.
    face: u32,
}

/// A bank piece and the disjoint input ranges it received before sewing.
struct LocatedPiece<C> {
    piece: BankPiece<C>,
    offset: PieceOffset,
}

impl<C> LocatedPiece<C> {
    #[expect(
        clippy::indexing_slicing,
        reason = "named interface participants and range searches address this enrolled piece order"
    )]
    const fn at(pieces: &[Self], ordinal: usize) -> &Self {
        &pieces[ordinal]
    }

    /// Locate the piece owning a node in the complete pre-sewing node directory.
    fn node_ordinal(pieces: &[Self], node: u32) -> usize {
        pieces
            .partition_point(|piece| piece.offset.node <= node)
            .wrapping_sub(1)
    }

    /// Locate the piece owning an undirected span in the pre-sewing span directory.
    fn span_ordinal(pieces: &[Self], span: usize) -> usize {
        pieces
            .partition_point(|piece| piece.offset.span as usize <= span)
            .wrapping_sub(1)
    }

    /// Translate an admitted local node into the pre-sewing node namespace.
    const fn input_node(&self, node: u32) -> u32 {
        node.wrapping_add(self.offset.node)
    }

    /// Translate an admitted local directed edge without changing its side.
    const fn input_dart(&self, dart: u32) -> u32 {
        dart.wrapping_add(self.offset.span.wrapping_mul(2))
    }
}

/// Convert one source recipe's complete positioning enclosure outward once.
pub(super) fn positioning_cover(sampler: &impl SourceSiteSampler) -> Result<Option<Bounds>> {
    let exact = sampler.sample_exact_xy()?;
    let native = sampler.sample_xy()?;
    let mut cover = OutwardXYBounds::from_site(native);
    cover.include_exact(&exact)?;
    if let Some(positioning) = sampler.positioning().enclosure() {
        let Some(bounds) = positioning.source_bounds()? else {
            return Ok(None);
        };
        cover.include_exact(&bounds.lower)?;
        cover.include_exact(&bounds.upper)?;
    }
    Ok(cover.finish())
}

const fn hull_bounds(left: Bounds, right: Bounds) -> Bounds {
    Bounds::new_raw(
        left.minx().min(right.minx()),
        left.miny().min(right.miny()),
        left.maxx().max(right.maxx()),
        left.maxy().max(right.maxy()),
    )
}

/// One inspected source drawing, independent of the native source borrow.
///
/// All indices and recipes still name that unchanged construction. Reattaching
/// ownership preserves the drawn incidence; it does not rebuild a source,
/// retain target observations or transfer coordinate execution authority.
pub(super) struct BankedDrawing {
    pieces: Vec<(BankDrawing, PieceOffset)>,
    cells: SewnCells,
    node_images: Vec<u32>,
    node_uses: CsrRows<u32>,
}

impl BankedDrawing {
    /// Attach the owned authority of the SAME construction inspected by the draw.
    pub(super) fn with_source<C: RegionSource>(self, source: Arc<C>) -> DerivedBankView<C> {
        let Self {
            pieces,
            cells,
            node_images,
            node_uses,
        } = self;
        let pieces = pieces
            .into_iter()
            .map(|(drawing, offset)| {
                let BankDrawing {
                    drawing,
                    bindings,
                    approach_spans,
                } = drawing;
                LocatedPiece {
                    piece: BankPiece {
                        view: drawing.with_source(Arc::clone(&source)),
                        bindings,
                        approach_spans,
                    },
                    offset,
                }
            })
            .collect();
        DerivedBankView {
            source,
            pieces,
            cells,
            node_images,
            node_uses,
        }
    }
}

/// Canonical banked-piece graph over one original or existing native source view.
///
/// The pieces have disjoint relative interiors in source space. Their logical
/// boundary coordinates may coincide, but their native nodes and spans do not.
/// Each bounded native face retains its piece's ancestry. Where a finite
/// Cartesian embedding is qualified, face 0 is the unbounded exterior and
/// enclosed complement faces have no piece ancestor. Otherwise piece exteriors
/// retain their shared provisional face until further admission.
/// Target contact, common embedding and global image-side admission remain with
/// the existing mapped-assignment engine.
pub(super) struct DerivedBankView<C> {
    source: Arc<C>,
    pieces: Vec<LocatedPiece<C>>,
    cells: SewnCells,
    /// Input piece nodes projected to the SAME sewn source incidence.
    node_images: Vec<u32>,
    /// Independent input-node source uses, grouped by sewn geometric node.
    node_uses: CsrRows<u32>,
}

/// One common geometry sample with all incident source-positioning obligations.
struct BankNodeSampler<'source, C> {
    source: &'source DerivedBankView<C>,
    node: u32,
}

impl<C: RegionSource> SourceSiteSampler for BankNodeSampler<'_, C> {
    fn bank_piece(&self) -> Result<Option<usize>> {
        Ok(Some(LocatedPiece::node_ordinal(
            &self.source.pieces,
            self.source.node_origin(self.node),
        )))
    }
    fn sample_xy(&self) -> Result<Point> {
        let (part, local) = self.source.node_piece(self.node);
        part.piece
            .site_sampler(self.source.source.as_ref(), local)
            .sample_xy()
    }

    fn sample_exact_xy(&self) -> Result<[ExactRational; 2]> {
        let (part, local) = self.source.node_piece(self.node);
        part.piece
            .site_sampler(self.source.source.as_ref(), local)
            .sample_exact_xy()
    }

    fn positioning(&self) -> SourcePositioning<'_> {
        let one_sided = self.source.node_origins(self.node).iter().any(|&input| {
            let (part, local) = DerivedBankView::input_node_piece(&self.source.pieces, input);
            part.piece
                .site_sampler(self.source.source.as_ref(), local)
                .positioning()
                .is_one_sided()
        });
        if one_sided {
            SourcePositioning::OneSided(self)
        } else {
            SourcePositioning::Native
        }
    }

    fn visit_geometry_uses(
        &self,
        visit: &mut dyn FnMut(&dyn SourceSiteSampler) -> std::ops::ControlFlow<()>,
    ) -> Result<std::ops::ControlFlow<()>> {
        let selected = self.source.node_origin(self.node);
        for input in std::iter::once(selected).chain(
            self.source
                .node_origins(self.node)
                .iter()
                .copied()
                .filter(|&input| input != selected),
        ) {
            let (part, local) = DerivedBankView::input_node_piece(&self.source.pieces, input);
            let sampler = part.piece.site_sampler(self.source.source.as_ref(), local);
            if sampler
                .visit_geometry_uses(&mut |leaf| {
                    visit(&IdentifiedGeometryUse {
                        sampler: leaf,
                        identity: leaf.geometry_use_identity().at_node(input),
                    })
                })?
                .is_break()
            {
                return Ok(std::ops::ControlFlow::Break(()));
            }
        }
        Ok(std::ops::ControlFlow::Continue(()))
    }
}

impl<C: RegionSource> SourcePositioningEnclosure for BankNodeSampler<'_, C> {
    fn source_bounds(&self) -> Result<Option<SourcePositionBounds>> {
        let mut result: Option<SourcePositionBounds> = None;
        for &input in self.source.node_origins(self.node) {
            let (part, local) = DerivedBankView::input_node_piece(&self.source.pieces, input);
            let sampler = part.piece.site_sampler(self.source.source.as_ref(), local);
            let Some(bounds) = source_position_bounds(&sampler)? else {
                return Ok(None);
            };
            if let Some(result) = &mut result {
                result.include(bounds)?;
            } else {
                result = Some(bounds);
            }
        }
        Ok(result)
    }
}

impl<C: RegionSource> DerivedBankView<C> {
    /// End an inspection borrow before consuming/replacing the old source seed.
    pub(super) fn into_drawing(self) -> BankedDrawing {
        let Self {
            source,
            pieces,
            cells,
            node_images,
            node_uses,
        } = self;
        drop(source);
        BankedDrawing {
            pieces: pieces
                .into_iter()
                .map(|LocatedPiece { piece, offset }| (piece.into_drawing(), offset))
                .collect(),
            cells,
            node_images,
            node_uses,
        }
    }
}

impl<C: RegionSource> DerivedBankView<C> {
    /// Replace a source view before layout, recipients, paths or fields are staged.
    ///
    /// All pieces are built from this single shared source through `BankPiece`.
    /// The producer owns actual branch admission and finite partition coverage;
    /// an empty list means an empty derived support, not failed domain inference.
    pub(super) fn build(
        source: C,
        build: impl FnOnce(&Arc<C>) -> Result<BankAssembly<C>>,
    ) -> Result<Self> {
        let source = Arc::new(source);
        Self::build_shared(source, build)
    }

    /// Reuse the retained native owner without unwrapping shared bank samplers.
    pub(super) fn build_shared(
        source: Arc<C>,
        build: impl FnOnce(&Arc<C>) -> Result<BankAssembly<C>>,
    ) -> Result<Self> {
        let assembly = build(&source)?;
        Self::from_assembly(source, assembly)
    }

    // Keep sewing independent of the producer closure: only the source type
    // determines how to interpret the completed bank assembly.
    fn from_assembly(source: Arc<C>, assembly: BankAssembly<C>) -> Result<Self> {
        let BankAssembly {
            pieces: parts,
            nodes: node_pairs,
            spans: span_pairs,
            collapsed,
        } = assembly;
        let mut nodes = 0_usize;
        let mut spans = 0_usize;
        let mut faces = 1_usize;
        let mut pieces = Vec::with_capacity(parts.len());
        for piece in parts {
            debug_assert!(
                piece.view.same_source(&source),
                "bank pieces and native sampler recipes use the SAME source-view namespace",
            );
            let offset = PieceOffset {
                node: u32::try_from(nodes).map_err(|_| ResourceError::SizeOverflow)?,
                span: u32::try_from(spans).map_err(|_| ResourceError::SizeOverflow)?,
                face: u32::try_from(faces.wrapping_sub(1))
                    .map_err(|_| ResourceError::SizeOverflow)?,
            };
            nodes = nodes
                .checked_add(piece.view.node_count())
                .ok_or(ResourceError::SizeOverflow)?;
            spans = spans
                .checked_add(piece.view.span_count())
                .ok_or(ResourceError::SizeOverflow)?;
            faces = faces
                .checked_add(piece.view.face_count().wrapping_sub(1))
                .ok_or(ResourceError::SizeOverflow)?;
            u32::try_from(nodes).map_err(|_| ResourceError::SizeOverflow)?;
            u32::try_from(spans.checked_mul(2).ok_or(ResourceError::SizeOverflow)?)
                .map_err(|_| ResourceError::SizeOverflow)?;
            u32::try_from(faces).map_err(|_| ResourceError::SizeOverflow)?;
            pieces.push(LocatedPiece { piece, offset });
        }
        let mut identified_nodes = Vec::with_capacity(
            node_pairs
                .len()
                .saturating_add(span_pairs.len().saturating_mul(2)),
        );
        let piece_at = |id| LocatedPiece::at(&pieces, id);
        let node_id = |site: BankNode| piece_at(site.piece).input_node(site.node);
        let mut pair_nodes = |a: BankNode, b: BankNode| -> Result<()> {
            let first = piece_at(a.piece).piece.view.source_exact_site(a.node)?;
            let last = piece_at(b.piece).piece.view.source_exact_site(b.node)?;
            // Named interfaces already carry their producer's C0 qualification.
            // A geographic source's two prescribed seam ports are one physical
            // endpoint; their original input spellings remain independent uses.
            let same_geographic_site = match source.source_catalog().domain {
                crate::geometry::TopologyDomain::Spherical(frame)
                | crate::geometry::TopologyDomain::Chart(frame) => {
                    let half = ExactRational::from_f64(frame.longitude().half_period());
                    let west = ExactRational::from_f64(-frame.longitude().half_period());
                    let same_seam = first[1] == last[1]
                        && (first[0] == west && last[0] == half
                            || first[0] == half && last[0] == west);
                    let pole = ExactRational::from_f64(frame.pole());
                    let south = ExactRational::from_f64(-frame.pole());
                    same_seam || first[1] == last[1] && (first[1] == pole || first[1] == south)
                },
                crate::geometry::TopologyDomain::Cartesian => false,
            };
            if first != last && !same_geographic_site {
                return Err(crate::geometry::GeometryErrorKind::message(
                    "a named source interface has different physical endpoint coordinates",
                ));
            }
            identified_nodes.push([node_id(a), node_id(b)]);
            Ok(())
        };
        for [a, b] in node_pairs {
            pair_nodes(a, b)?;
        }
        let mut identified_spans = Vec::with_capacity(span_pairs.len());
        let mut omitted = BTreeSet::new();
        for [a, b] in span_pairs {
            let ends = |named: BankDart| {
                let mut nodes = piece_at(named.piece)
                    .piece
                    .view
                    .span_nodes((named.dart / 2) as usize);
                if named.dart & 1 != 0 {
                    nodes.reverse();
                }
                nodes.map(|node| BankNode {
                    piece: named.piece,
                    node,
                })
            };
            for named in [a, b] {
                if piece_at(named.piece).piece.view.left_face(named.dart) != 0 {
                    return Err(crate::geometry::GeometryErrorKind::message(
                        "a named source join would remove a retained bounded face",
                    ));
                }
            }
            let [a0, a1] = ends(a);
            let [b0, b1] = ends(b);
            pair_nodes(a0, b1)?;
            pair_nodes(a1, b0)?;
            let input = [a, b].map(|named| piece_at(named.piece).input_dart(named.dart));
            omitted.extend(input);
            identified_spans.push(input);
        }
        let node_images = super::sewing::node_fibers(nodes, &identified_nodes)?;
        drop(identified_nodes);
        let mut input_spans = Vec::with_capacity(spans);
        let collapsed = collapsed
            .into_iter()
            .map(|named| piece_at(named.piece).input_dart(named.dart) / 2)
            .collect::<BTreeSet<_>>();
        for part in &pieces {
            for span in 0..part.piece.view.span_count() {
                let dart = (span as u32).wrapping_mul(2);
                let sides = [dart, dart ^ 1].map(|local| {
                    let input = part.input_dart(local);
                    if omitted.contains(&input) {
                        SourceSide::Omitted
                    } else {
                        let face = part.piece.view.left_face(local);
                        SourceSide::Native(if face == 0 {
                            0
                        } else {
                            face.wrapping_add(part.offset.face)
                        })
                    }
                });
                input_spans.push(SourceSpan {
                    nodes: part
                        .piece
                        .view
                        .span_nodes(span)
                        .map(|node| part.input_node(node)),
                    sides,
                    collapsed: collapsed.contains(&(span as u32).wrapping_add(part.offset.span)),
                });
            }
        }
        let cells = SewnCells::build(
            &node_images,
            &input_spans,
            &identified_spans,
            faces,
            |dart| {
                let (part, local) = Self::input_dart_piece(&pieces, dart);
                part.piece
                    .view
                    .successor(local)
                    .wrapping_add(part.offset.span.wrapping_mul(2))
            },
            pieces.iter().flat_map(|part| {
                part.piece.view.isolated_hosts().map(|(node, face)| {
                    (
                        node.wrapping_add(part.offset.node),
                        SourceSide::Native(if face == 0 {
                            0
                        } else {
                            face.wrapping_add(part.offset.face)
                        }),
                    )
                })
            }),
        )?;
        drop(input_spans);
        drop(identified_spans);
        drop(omitted);
        debug_assert_eq!(node_images.len(), nodes);
        let node_uses = CsrRows::group_input_ordinals(cells.node_count(), &node_images);
        let mut result = Self {
            source,
            pieces,
            cells,
            node_images,
            node_uses,
        };
        if matches!(
            result.source.source_catalog().domain,
            TopologyDomain::Cartesian
        ) && result
            .pieces
            .iter()
            .all(|part| !part.piece.view.selected_face(0))
            && result.cells.has_multiple_exterior_walks()
        {
            let points = (0..result.cells.node_count())
                .map(|node| {
                    let (part, local) = result.node_piece(node as u32);
                    let [x, y] = part.piece.view.source_exact_site(local)?;
                    Ok(topology::ExactChartPoint { x, y })
                })
                .collect::<Result<Vec<_>>>()?;
            result
                .cells
                .separate_cartesian_exterior(points, &mut crate::work::Unmetered)?;
        }
        Ok(result)
    }

    fn input_node_piece(pieces: &[LocatedPiece<C>], node: u32) -> (&LocatedPiece<C>, u32) {
        let piece = LocatedPiece::at(pieces, LocatedPiece::node_ordinal(pieces, node));
        (piece, node.wrapping_sub(piece.offset.node))
    }

    fn input_dart_piece(pieces: &[LocatedPiece<C>], dart: u32) -> (&LocatedPiece<C>, u32) {
        let piece = LocatedPiece::at(
            pieces,
            LocatedPiece::span_ordinal(pieces, (dart / 2) as usize),
        );
        (piece, dart.wrapping_sub(piece.offset.span.wrapping_mul(2)))
    }

    /// Every independent source-use binding at one sewn geometric node.
    fn node_origins(&self, node: u32) -> &[u32] {
        self.node_uses.row(node as usize)
    }

    /// Prefer an actual native tie when the C0 group contains one.
    fn node_origin(&self, node: u32) -> u32 {
        for &input in self.node_origins(node) {
            let (part, local) = Self::input_node_piece(&self.pieces, input);
            if !part
                .piece
                .site_sampler(self.source.as_ref(), local)
                .positioning()
                .is_one_sided()
            {
                return input;
            }
        }
        *self
            .node_origins(node)
            .first()
            .expect("a sewn node has an original use")
    }

    fn node_piece(&self, node: u32) -> (&LocatedPiece<C>, u32) {
        Self::input_node_piece(&self.pieces, self.node_origin(node))
    }

    /// Geometry can share incidence; source uses retain their own field identity.
    fn dart_piece(&self, dart: u32) -> (&LocatedPiece<C>, u32) {
        let uses = self.cells.span_uses((dart / 2) as usize);
        let item = self.native_span_input(uses);
        Self::input_dart_piece(
            &self.pieces,
            (item.span as u32).wrapping_mul(2) ^ u32::from(item.reversed) ^ (dart & 1),
        )
    }

    /// The same actual native carrier supplies geometry and leaf enumeration.
    fn native_span_input<'uses>(&self, uses: &'uses [SourceUse]) -> &'uses SourceUse {
        uses.iter()
            .find(|item| {
                let (part, local) =
                    Self::input_dart_piece(&self.pieces, (item.span as u32).wrapping_mul(2));
                part.piece.original_span((local / 2) as usize)
                    && part
                        .piece
                        .view
                        .source_span_cell((local / 2) as usize)
                        .is_some()
            })
            .unwrap_or_else(|| uses.first().expect("a sewn span retains a source use"))
    }

    /// Locate a preserved bounded face in its source piece.
    ///
    /// The shared generated exterior has no unique piece or original ancestor.
    fn face_piece(&self, face: u32) -> Option<(&LocatedPiece<C>, u32)> {
        let native_faces = self.pieces.last().map_or(1, |part| {
            // Admission checked the combined face count as each piece was appended.
            (part.offset.face as usize).wrapping_add(part.piece.view.face_count())
        });
        if face == 0 || face as usize >= native_faces {
            return None;
        }
        let index = self
            .pieces
            .partition_point(|piece| piece.offset.face < face)
            .wrapping_sub(1);
        let piece = LocatedPiece::at(&self.pieces, index);
        Some((piece, face.wrapping_sub(piece.offset.face)))
    }

    /// Original selected occupancy of a composite native face.
    fn face_selected(&self, face: u32) -> bool {
        match self.face_piece(face) {
            Some((part, face)) => part.piece.view.selected_face(face),
            None if face == 0 => self
                .pieces
                .iter()
                .any(|piece| piece.piece.view.selected_face(0)),
            None => false,
        }
    }

    /// Restrict the explicitly straight guard, including its directed uncertainty.
    fn guard_interval_cover(
        &self,
        part: &LocatedPiece<C>,
        dart: u32,
        parameters: [&ExactRational; 2],
    ) -> Result<Option<Bounds>> {
        let nodes = part.piece.view.dart_nodes(dart);
        let first = part.piece.site_sampler(self.source.as_ref(), nodes[0]);
        let last = part.piece.site_sampler(self.source.as_ref(), nodes[1]);
        let mut cover = None;
        for parameter in parameters {
            let sample = GuardSiteSample::between(&first, &last, parameter)?;
            let Some(bounds) = positioning_cover(&sample)? else {
                return Ok(None);
            };
            cover = Some(cover.map_or(bounds, |previous| hull_bounds(previous, bounds)));
        }
        // Both the source sample and each bound are affine in this fraction.
        // Convex extrema therefore cover the whole restricted straight guard.
        Ok(cover)
    }

    /// Project a COMPLETE common source box into this straight guard's sampler.
    ///
    /// Its represented projection is affine before clamping, so corner extrema
    /// cover every possible station. Guard interpolation and one-sided endpoint
    /// uncertainty are then bounded by their existing owner.
    fn guard_source_box_cover(
        &self,
        part: &LocatedPiece<C>,
        dart: u32,
        bounds: Bounds,
    ) -> Result<Option<Bounds>> {
        let ends = part.piece.approach_ends(self.source.as_ref(), dart)?;
        let mut lifted = None;
        if !super::source_placement::include_anchored_cover(
            part.piece.view.source_catalog().domain,
            &ends[0],
            &mut lifted,
            bounds,
        )? {
            return Ok(None);
        }
        let Some(bounds) = lifted else {
            return Ok(None);
        };
        let mut lower = None;
        let mut upper = None;
        for x in [bounds.minx(), bounds.maxx()] {
            for y in [bounds.miny(), bounds.maxy()] {
                let parameter =
                    project_rational_segment(&ends, &[x, y].map(ExactRational::from_f64))?;
                if match lower.as_ref() {
                    None => true,
                    Some(old) => parameter.try_cmp(old)?.is_lt(),
                } {
                    lower = Some(parameter.clone());
                }
                if match upper.as_ref() {
                    None => true,
                    Some(old) => parameter.try_cmp(old)?.is_gt(),
                } {
                    upper = Some(parameter);
                }
            }
        }
        self.guard_interval_cover(part, dart, [
            lower.as_ref().expect("a source box has corners"),
            upper.as_ref().expect("a source box has corners"),
        ])
    }

    /// Complete selected cells of this current bank, including native cut closure.
    pub(super) fn selected_cells(&self) -> CellSelection {
        self.project_piece_cells(self.pieces.iter().map(|part| part.piece.selected_cells()))
    }

    /// Complete selected support of the source partition, with native cut closure.
    pub(super) fn selected_layout(&self) -> SelectedLayout {
        selected_layout(self, &self.selected_cells())
    }

    /// Source pieces used by selected geometry after sewing all node/span uses.
    ///
    /// A selected shared node or span commissions every authentic input use,
    /// including source-free guards from a neighboring piece. Field-only
    /// support is intentionally not promoted to occupied geometry here.
    pub(super) fn geometry_piece_indices(&self, layout: &SelectedLayout) -> Vec<usize> {
        if matches!(&layout.areal, ArealLayout::Full) {
            return (0..self.pieces.len()).collect();
        }
        let mut nodes = layout.points.clone();
        let mut spans = Vec::new();
        for walk in &layout.lines {
            nodes.extend(walk.nodes(self));
            spans.extend(walk.darts().iter().map(|dart| (*dart / 2) as usize));
        }
        if let ArealLayout::Boundaries(walks) = &layout.areal {
            for (_, walk) in walks {
                nodes.extend(walk.nodes(self));
                spans.extend(walk.darts().iter().map(|dart| (*dart / 2) as usize));
            }
        }
        nodes.sort_unstable();
        nodes.dedup();
        spans.sort_unstable();
        spans.dedup();
        let mut used = vec![false; self.pieces.len()];
        #[expect(
            clippy::indexing_slicing,
            reason = "the origin search returns an ordinal in the same complete piece directory"
        )]
        let mut mark_used = |ordinal: usize| used[ordinal] = true;
        for node in nodes {
            for &input in self.node_origins(node) {
                mark_used(LocatedPiece::node_ordinal(&self.pieces, input));
            }
        }
        for span in spans {
            for source_use in self.cells.span_uses(span) {
                mark_used(LocatedPiece::span_ordinal(&self.pieces, source_use.span));
            }
        }
        used.into_iter()
            .enumerate()
            .filter_map(|(index, used)| used.then_some(index))
            .collect()
    }

    /// Project one mask per native piece through the canonical sewn incidence.
    ///
    /// Native face IDs survive sewing. Span and node masks combine only their
    /// actual source uses; callers apply the piece-owned original/guard rule
    /// before projection. Scope forwarding uses this same operation.
    fn project_piece_cells(
        &self,
        local: impl ExactSizeIterator<Item = CellSelection>,
    ) -> CellSelection {
        debug_assert_eq!(local.len(), self.pieces.len());
        let mut selection = CellSelection {
            faces: vec![false; self.face_count()],
            spans: Vec::with_capacity(self.span_count()),
            nodes: vec![false; self.node_count()],
        };
        let span_count = self.pieces.last().map_or(0, |part| {
            // The sum was admitted before sewing the input span directory.
            (part.offset.span as usize).wrapping_add(part.piece.view.span_count())
        });
        let mut input_spans = Vec::with_capacity(span_count);
        for (part, local) in self.pieces.iter().zip(local) {
            let exterior = selection
                .faces
                .first_mut()
                .expect("the joined selection includes its exterior");
            let (outside, finite_faces) = local
                .faces
                .split_first()
                .expect("each local selection includes its exterior");
            *exterior |= *outside;
            let start = (part.offset.face as usize).wrapping_add(1);
            let end = (part.offset.face as usize).wrapping_add(local.faces.len());
            #[expect(
                clippy::indexing_slicing,
                reason = "part face offsets are issued from the joined selection's original face columns"
            )]
            let destination = &mut selection.faces[start..end];
            destination.copy_from_slice(finite_faces);
            input_spans.extend(local.spans);
            for (local, selected) in local.nodes.into_iter().enumerate() {
                let input = part.input_node(local as u32);
                #[expect(
                    clippy::indexing_slicing,
                    reason = "each original node in this piece has one canonical sewn image"
                )]
                let image = self.node_images[input as usize];
                selection.union_node(image as usize, selected);
            }
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "sewn source uses retain offsets in the same complete input span directory"
        )]
        let selected_input = |span: usize| input_spans[span];
        selection.spans.extend((0..self.span_count()).map(|span| {
            self.cells
                .span_uses(span)
                .iter()
                .any(|item| selected_input(item.span))
        }));
        selection
    }

    /// Project feature or original-polygon support through the SAME bank map.
    pub(super) fn scoped_cells(&self, scope: OriginalScope) -> Result<CellSelection> {
        let local = self
            .pieces
            .iter()
            .map(|part| part.piece.scoped_selection(scope))
            .collect::<Result<Vec<_>>>()?;
        Ok(self.project_piece_cells(local.into_iter()))
    }
}

impl<C: RegionSource> CellTopology for DerivedBankView<C> {
    fn node_count(&self) -> usize {
        self.cells.node_count()
    }
    fn span_count(&self) -> usize {
        self.cells.span_count()
    }
    fn face_count(&self) -> usize {
        self.cells.face_count()
    }
    fn span_nodes(&self, span: usize) -> [u32; 2] {
        self.cells.span_nodes(span)
    }
    fn left_face(&self, dart: u32) -> u32 {
        self.cells.left_face(dart)
    }
    fn successor(&self, dart: u32) -> u32 {
        self.cells.successor(dart)
    }
    fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        self.cells.incident_darts(node)
    }
    fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.cells.isolated_hosts()
    }
}

/// Static source dispatch without a boxed evaluator or iterator allocation.
enum Either<A, B> {
    Native(A),
    Banked(B),
}

impl<A: Iterator, B: Iterator<Item = A::Item>> Iterator for Either<A, B> {
    type Item = A::Item;
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Native(iter) => iter.next(),
            Self::Banked(iter) => iter.next(),
        }
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Self::Native(iter) => iter.size_hint(),
            Self::Banked(iter) => iter.size_hint(),
        }
    }
}

impl<A: SourceSiteSampler, B: SourceSiteSampler> SourceSiteSampler for Either<A, B> {
    fn bank_piece(&self) -> Result<Option<usize>> {
        match self {
            Self::Native(sampler) => sampler.bank_piece(),
            Self::Banked(sampler) => sampler.bank_piece(),
        }
    }
    fn geometry_use_identity(&self) -> GeometryUseIdentity {
        match self {
            Self::Native(sampler) => sampler.geometry_use_identity(),
            Self::Banked(sampler) => sampler.geometry_use_identity(),
        }
    }
    fn sample_xy(&self) -> Result<Point> {
        match self {
            Self::Native(sampler) => sampler.sample_xy(),
            Self::Banked(sampler) => sampler.sample_xy(),
        }
    }
    fn sample_exact_xy(&self) -> Result<[ExactRational; 2]> {
        match self {
            Self::Native(sampler) => sampler.sample_exact_xy(),
            Self::Banked(sampler) => sampler.sample_exact_xy(),
        }
    }
    fn positioning(&self) -> SourcePositioning<'_> {
        match self {
            Self::Native(sampler) => sampler.positioning(),
            Self::Banked(sampler) => sampler.positioning(),
        }
    }

    fn visit_geometry_uses(
        &self,
        visit: &mut dyn FnMut(&dyn SourceSiteSampler) -> std::ops::ControlFlow<()>,
    ) -> Result<std::ops::ControlFlow<()>> {
        match self {
            Self::Native(sampler) => sampler.visit_geometry_uses(visit),
            Self::Banked(sampler) => sampler.visit_geometry_uses(visit),
        }
    }
}

impl<C: RegionSource> RegionSource for DerivedBankView<C> {
    fn geometry_selection(&self) -> Result<CellSelection> {
        Ok(self.selected_cells())
    }
    fn polygon_faces(&self) -> Option<PolygonFaces<'_>> {
        self.original_polygon_faces()
    }
    fn polygon_selection(&self, polygon: usize) -> Result<CellSelection> {
        self.scoped_cells(OriginalScope::Polygon(polygon))
    }
    fn visit_grid_input_intervals(
        &self,
        span: usize,
        sampling: SpanSampling,
        limits: [&super::source_location::SourceSampleParameter; 2],
        visit: &mut dyn FnMut(
            Option<super::sampling::GeometryCarrierKey>,
            super::source_placement::grid::SourceGridInterval,
        ) -> std::ops::ControlFlow<()>,
    ) -> Result<std::ops::ControlFlow<()>> {
        self.grid_input_intervals(span, sampling, limits, visit)
    }
    fn source_parameter_resolution(
        &self,
        dart: u32,
        sampling: SpanSampling,
    ) -> super::source_placement::SourceParameterResolution {
        let (part, local) = self.dart_piece(dart);
        if matches!(sampling, SpanSampling::Native | SpanSampling::Guard)
            && part.piece.approach_spans.contains(&((local / 2) as usize))
        {
            super::source_placement::SourceParameterResolution::Exact
        } else {
            part.piece.view.source_parameter_resolution(local, sampling)
        }
    }
    fn original_native_rays(&self, span: usize) -> Option<[[f64; 3]; 2]> {
        self.source.original_native_rays(span)
    }
    fn visit_node_native_parameters<Visitor: FnMut(usize, ExactRational) -> Result<()>>(
        &self,
        node: u32,
        mut visit: Visitor,
    ) -> Result<super::source_location::OriginalSampleProjection> {
        use super::source_location::OriginalSampleProjection;
        let mut complete = true;
        for &input in self.node_origins(node) {
            let (part, local) = Self::input_node_piece(&self.pieces, input);
            match part.piece.bindings.get(&local) {
                Some(BankSite::Guard(_)) => {},
                Some(BankSite::Carrier(binding)) => {
                    if matches!(self.source_catalog().domain, TopologyDomain::Spherical(_)) {
                        // A shifted bank sample is an execution approach, not
                        // the original carrier contact at the cut site.
                        complete = false;
                        continue;
                    }
                    for sample in std::iter::once(&binding.sample).chain(&binding.other_samples) {
                        complete &= matches!(
                            self.source.visit_original_native_intervals(
                                sample.dart,
                                |interval| {
                                    visit(interval.span(), interval.at(&sample.parameter)?)
                                }
                            )?,
                            OriginalSampleProjection::Complete
                        );
                    }
                },
                None => {
                    complete &= matches!(
                        part.piece
                            .view
                            .visit_node_native_parameters(local, &mut visit)?,
                        OriginalSampleProjection::Complete
                    );
                },
            }
        }
        Ok(if complete {
            OriginalSampleProjection::Complete
        } else {
            OriginalSampleProjection::Unresolved
        })
    }
    fn visit_spherical_node_stations<
        Visitor: FnMut(topology::SphericalCarrierStation) -> Result<()>,
    >(
        &self,
        node: u32,
        original: &topology::RetainedSphericalSource,
        mut visit: Visitor,
    ) -> Result<super::source_location::OriginalSampleProjection> {
        use super::source_location::OriginalSampleProjection;
        let mut complete = true;
        for &input in self.node_origins(node) {
            let (part, local) = Self::input_node_piece(&self.pieces, input);
            // Read the logical site in the piece, including carrier-bound
            // ports. Its positioning approach may run on a different clock.
            complete &= matches!(
                part.piece
                    .view
                    .visit_spherical_node_stations(local, original, &mut visit)?,
                OriginalSampleProjection::Complete,
            );
        }
        Ok(if complete {
            OriginalSampleProjection::Complete
        } else {
            OriginalSampleProjection::Unresolved
        })
    }
    fn visit_original_native_intervals<Visitor: FnMut(OriginalNativeInterval) -> Result<()>>(
        &self,
        dart: u32,
        mut visit: Visitor,
    ) -> Result<super::source_location::OriginalSampleProjection> {
        let mut complete = true;
        for item in self.cells.span_uses((dart / 2) as usize) {
            let (part, local) = Self::input_dart_piece(
                &self.pieces,
                (item.span as u32).wrapping_mul(2) ^ u32::from(item.reversed) ^ (dart & 1),
            );
            if !part.piece.original_span((local / 2) as usize) {
                continue;
            }
            complete &= matches!(
                part.piece
                    .view
                    .visit_original_native_intervals(local, &mut visit)?,
                super::source_location::OriginalSampleProjection::Complete,
            );
        }
        Ok(if complete {
            super::source_location::OriginalSampleProjection::Complete
        } else {
            super::source_location::OriginalSampleProjection::Unresolved
        })
    }

    fn original_native_face(&self, face: u32) -> Option<u32> {
        let (part, face) = self.face_piece(face)?;
        part.piece.view.original_native_face(face)
    }

    fn visit_node_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
        &self,
        node: u32,
        mut visit: Visitor,
    ) -> Result<()> {
        for &input in self.node_origins(node) {
            let (part, local) = Self::input_node_piece(&self.pieces, input);
            match part.piece.bindings.get(&local) {
                Some(BankSite::Guard(_)) => {},
                Some(BankSite::Carrier(binding)) => {
                    for sample in std::iter::once(&binding.sample).chain(&binding.other_samples) {
                        self.source
                            .visit_original_carriers(sample.dart, &mut visit)?;
                    }
                },
                None => part
                    .piece
                    .view
                    .visit_node_original_carriers(local, &mut visit)?,
            }
        }
        Ok(())
    }

    fn original_geometry(
        &self,
        address: &super::source_location::OriginalGeometryLocation,
    ) -> Result<[ExactRational; 2]> {
        self.source.original_geometry(address)
    }
    fn parameter_sampler<'source>(
        &'source self,
        span: usize,
        sampling: SpanSampling,
        parameter: &'source super::source_location::SourceSampleParameter,
    ) -> impl SourceSiteSampler + 'source {
        BankParameterSampler::new(self, span, sampling, parameter)
    }
    fn visit_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
        &self,
        dart: u32,
        mut visit: Visitor,
    ) -> Result<()> {
        for item in self.cells.span_uses((dart / 2) as usize) {
            let (part, local) = Self::input_dart_piece(
                &self.pieces,
                (item.span as u32).wrapping_mul(2) ^ u32::from(item.reversed) ^ (dart & 1),
            );
            if part.piece.original_span((local / 2) as usize) {
                part.piece.view.visit_original_carriers(local, &mut visit)?;
            }
        }
        Ok(())
    }

    fn source_catalog(&self) -> &SourceCatalog {
        self.source.source_catalog()
    }
    fn restricts_original_support(&self) -> bool {
        true
    }
    fn current_drawing_envelopes(&self) -> Result<Option<Vec<SourceEnvelope>>> {
        component_envelopes(self, |face| self.face_selected(face)).map(Some)
    }
    fn native_point_is_unselected(&self, point: Point) -> Result<Option<bool>> {
        let mut unavailable = false;
        for part in &self.pieces {
            if !part.piece.bindings.is_empty() || !part.piece.approach_spans.is_empty() {
                unavailable = true;
                continue;
            }
            match part.piece.view.native_point_is_unselected(point)? {
                Some(false) => return Ok(Some(false)),
                Some(true) => {},
                None => unavailable = true,
            }
        }
        if !unavailable {
            return Ok(Some(true));
        }
        let frame = match self.source_catalog().domain {
            TopologyDomain::Cartesian => None,
            TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => Some(frame),
        };
        let point = if let Some(frame) = frame {
            frame
                .canonical_computed_point(point)
                .map_err(|error| GeometryErrorKind::message(error.to_string()))?
        } else {
            point
        };
        // These covers include complete current curves, all sewn positioning
        // uses and bounded selected interiors. They can prove absence, never
        // membership or equivalence to the unchanged original source.
        for envelope in component_envelopes(self, |face| self.face_selected(face))? {
            let SourceEnvelope::Coordinates(bounds) = envelope else {
                return Ok(None);
            };
            if frame.is_some_and(|frame| !frame.bounds_certify_ordinary_support(bounds))
                || (bounds.minx() <= point.x
                    && point.x <= bounds.maxx()
                    && bounds.miny() <= point.y
                    && point.y <= bounds.maxy())
            {
                return Ok(None);
            }
        }
        Ok(Some(true))
    }
    fn native_circle_inputs(&self, span: usize, circle: &SourceCircle) -> Result<bool> {
        for item in self.cells.span_uses(span) {
            let (part, local) = Self::input_dart_piece(
                &self.pieces,
                (item.span as u32).wrapping_mul(2) ^ u32::from(item.reversed),
            );
            let local_span = (local / 2) as usize;
            if part.piece.approach_spans.contains(&local_span)
                || part
                    .piece
                    .view
                    .span_nodes(local_span)
                    .into_iter()
                    .any(|node| part.piece.bindings.contains_key(&node))
                || !part.piece.view.native_circle_inputs(local_span, circle)?
            {
                // An actual displaced input needs its own commutation law;
                // immutable original ancestry does not undo the displacement.
                return Ok(false);
            }
        }
        Ok(true)
    }
    fn recipient_layouts(&self) -> Option<Vec<SelectedLayout>> {
        if self.pieces.iter().any(|part|{
            matches!(&part.piece.view,SourceView::Native(view) if view.has_residual_guard_support())
        }){
            return None;
        }
        if !matches!(
            self.source.source_catalog().domain,
            crate::geometry::TopologyDomain::Cartesian
        ) {
            return None;
        }
        let support = self.source.native_row_support()?;
        let mut faces = Vec::with_capacity(self.face_count());
        faces.push(None);
        for part in &self.pieces {
            faces.extend(
                (1..part.piece.view.face_count())
                    .map(|face| part.piece.view.original_face(face as u32)),
            );
        }
        faces.resize(self.face_count(), None);
        let mut spans = Vec::with_capacity(self.span_count());
        for span in 0..self.span_count() {
            let mut parent = None;
            for item in self.cells.span_uses(span) {
                let (part, local) =
                    Self::input_dart_piece(&self.pieces, (item.span as u32).wrapping_mul(2));
                let local = (local / 2) as usize;
                if part.piece.original_span(local)
                    && let Some(source) = part.piece.view.source_span_cell(local)
                {
                    debug_assert!(parent.is_none_or(|old| old == source));
                    parent = Some(source);
                }
            }
            spans.push(parent);
        }
        Some(restricted_row_layouts(
            self,
            support,
            &faces,
            &spans,
            |node| {
                self.node_origins(node as u32).iter().find_map(|&input| {
                    let (part, local) = Self::input_node_piece(&self.pieces, input);
                    if part.piece.original_node(local) {
                        part.piece.view.source_node_cell(local)
                    } else {
                        None
                    }
                })
            },
        ))
    }
    fn row_selection(&self, row: usize) -> Result<CellSelection> {
        self.scoped_cells(OriginalScope::Feature(row))
    }
    fn source_site(&self, node: u32) -> Result<Point> {
        let (part, local) = self.node_piece(node);
        part.piece.view.source_site(local)
    }
    fn source_exact_site(&self, node: u32) -> Result<[ExactRational; 2]> {
        let (part, local) = self.node_piece(node);
        part.piece.view.source_exact_site(local)
    }
    fn site_sampler(&self, node: u32) -> impl SourceSiteSampler + '_ {
        BankNodeSampler { source: self, node }
    }
    fn visit_span_field_sources<Visitor: FnMut(&RootRequest, Point) -> Result<()>>(
        &self,
        span: usize,
        sampling: SpanSampling,
        parameter: &super::source_location::SourceSampleParameter,
        requests: &[RootRequest],
        visit: Visitor,
    ) -> Result<()> {
        self.span_field_sources(span, sampling, parameter, requests, visit)
    }
    fn visit_node_field_sources<Visitor: FnMut(&RootRequest, Point) -> Result<()>>(
        &self,
        node: u32,
        requests: &[RootRequest],
        mut visit: Visitor,
    ) -> Result<()> {
        /// A requested identity must retain at least one authentic source input.
        struct Wanted<'request> {
            request: &'request RootRequest,
            matched: bool,
        }

        if requests.is_empty() {
            return Ok(());
        }
        let origins = self.node_origins(node);
        if let [input] = origins {
            let (part, local) = Self::input_node_piece(&self.pieces, *input);
            if !part.piece.bindings.contains_key(&local) {
                return part
                    .piece
                    .view
                    .visit_node_field_sources(local, requests, visit);
            }
        }
        let mut wanted = BTreeMap::<RootId, Vec<Wanted<'_>>>::new();
        for request in requests {
            wanted.entry(request.root()).or_default().push(Wanted {
                request,
                matched: false,
            });
        }
        let mut emit = |candidate: &RootRequest, position: Point| -> Result<()> {
            let Some(group) = wanted.get_mut(&candidate.root()) else {
                return Ok(());
            };
            let mut matching = None;
            for wanted in group {
                if wanted.request == candidate {
                    wanted.matched = true;
                    matching.get_or_insert(wanted.request);
                }
            }
            if let Some(request) = matching {
                visit(request, position)?;
            }
            Ok(())
        };
        for &input in origins {
            let (part, local) = Self::input_node_piece(&self.pieces, input);
            match part.piece.bindings.get(&local) {
                Some(BankSite::Carrier(binding)) => {
                    for field in &binding.fields {
                        for request in &field.requests {
                            emit(
                                request,
                                Point::new_raw_xy(
                                    field.position[0].round()?,
                                    field.position[1].round()?,
                                ),
                            )?;
                        }
                    }
                },
                Some(BankSite::Guard(_)) => {},
                None => {
                    let row = part
                        .piece
                        .view
                        .request_nodes(&[local], CoordinateAxes::XYZM)?
                        .pop()
                        .expect("one native source request row");
                    part.piece
                        .view
                        .visit_node_field_sources(local, &row.requests, &mut emit)?;
                },
            }
        }
        if wanted.values().flatten().any(|request| !request.matched) {
            return Err(crate::geometry::GeometryErrorKind::message(
                "a sewn original field request has no authentic source use",
            ));
        }
        Ok(())
    }
    fn retained_endpoint_source(
        &self,
        node: u32,
        root: RootId,
        end: bool,
    ) -> Result<Option<Point>> {
        for &input in self.node_origins(node) {
            let (part, local) = Self::input_node_piece(&self.pieces, input);
            if !part.piece.bindings.contains_key(&local)
                && let Some(position) =
                    part.piece.view.retained_endpoint_source(local, root, end)?
            {
                return Ok(Some(position));
            }
        }
        Ok(None)
    }
    fn sample_native(&self, dart: u32, parameter: f64) -> Result<Point> {
        let (part, local) = self.dart_piece(dart);
        if part.piece.approach_spans.contains(&((local / 2) as usize)) {
            let [x, y] = self.sample_native_fraction(dart, &ExactRational::from_f64(parameter))?;
            Ok(Point::new_raw_xy(x.round()?, y.round()?))
        } else {
            part.piece.view.sample_native(local, parameter)
        }
    }
    fn sample_native_exact(&self, dart: u32, parameter: f64) -> Result<[ExactRational; 2]> {
        let (part, local) = self.dart_piece(dart);
        if part.piece.approach_spans.contains(&((local / 2) as usize)) {
            self.sample_native_fraction(dart, &ExactRational::from_f64(parameter))
        } else {
            part.piece.view.sample_native_exact(local, parameter)
        }
    }
    fn sample_native_fraction(
        &self,
        dart: u32,
        parameter: &ExactRational,
    ) -> Result<[ExactRational; 2]> {
        let (part, local) = self.dart_piece(dart);
        if part.piece.approach_spans.contains(&((local / 2) as usize)) {
            interpolate_rational_segment(
                &part.piece.approach_ends(self.source.as_ref(), local)?,
                parameter,
            )
        } else {
            part.piece.view.sample_native_fraction(local, parameter)
        }
    }
    fn project_native(&self, dart: u32, point: Point) -> Result<f64> {
        let (part, local) = self.dart_piece(dart);
        if part.piece.approach_spans.contains(&((local / 2) as usize)) {
            self.project_native_exact(dart, &[
                ExactRational::from_f64(point.x),
                ExactRational::from_f64(point.y),
            ])?
            .round()
        } else {
            part.piece.view.project_native(local, point)
        }
    }
    fn project_native_exact(&self, dart: u32, point: &[ExactRational; 2]) -> Result<ExactRational> {
        let (part, local) = self.dart_piece(dart);
        if part.piece.approach_spans.contains(&((local / 2) as usize)) {
            project_rational_segment(
                &part.piece.approach_ends(self.source.as_ref(), local)?,
                &part
                    .piece
                    .approach_input(self.source.as_ref(), local, point.clone())?,
            )
        } else {
            part.piece.view.project_native_exact(local, point)
        }
    }
    fn source_intervals(&self, dart: u32) -> Result<Vec<(RootId, [f64; 2])>> {
        let mut intervals = Vec::new();
        for item in self.cells.span_uses((dart / 2) as usize) {
            let (part, local) = Self::input_dart_piece(
                &self.pieces,
                (item.span as u32).wrapping_mul(2) ^ u32::from(item.reversed) ^ (dart & 1),
            );
            if part.piece.original_span((local / 2) as usize) {
                intervals.extend(part.piece.view.source_intervals(local)?);
            }
        }
        Ok(super::coalesced_intervals(intervals))
    }
    fn source_ranges(&self, dart: u32) -> Result<Vec<(RootId, [ExactRational; 2])>> {
        let mut ranges = Vec::new();
        for item in self.cells.span_uses((dart / 2) as usize) {
            let (part, local) = Self::input_dart_piece(
                &self.pieces,
                (item.span as u32).wrapping_mul(2) ^ u32::from(item.reversed) ^ (dart & 1),
            );
            if part.piece.original_span((local / 2) as usize) {
                ranges.extend(part.piece.view.source_ranges(local)?);
            }
        }
        super::coalesced_source_ranges(ranges)
    }
    fn request_span_point(
        &self,
        dart: u32,
        point: &[ExactRational; 2],
        axes: CoordinateAxes,
    ) -> Result<RequestRowInput> {
        let (part, local) = self.dart_piece(dart);
        if part.piece.original_span((local / 2) as usize) {
            part.piece.view.request_span_point(local, point, axes)
        } else {
            Ok(RequestRowInput {
                axes,
                requests: Vec::new(),
            })
        }
    }
    fn native_span_coordinate_cover(&self, dart: u32) -> Result<Option<Bounds>> {
        let limits = [
            super::source_location::SourceSampleParameter::endpoint(false, ExactRational::zero()),
            super::source_location::SourceSampleParameter::endpoint(true, ExactRational::one()),
        ];
        self.parameter_interval_cover(dart, SpanSampling::Native, limits.each_ref())
    }
    fn source_exact_interval_coordinate_cover(
        &self,
        dart: u32,
        sampling: SpanSampling,
        parameters: [&ExactRational; 2],
    ) -> Result<Option<Bounds>> {
        let limits = parameters.map(|parameter| {
            super::source_location::SourceSampleParameter::numerical(parameter.clone())
        });
        self.parameter_interval_cover(dart, sampling, limits.each_ref())
    }
    fn source_interval_coordinate_cover(
        &self,
        dart: u32,
        sampling: SpanSampling,
        limits: [&super::source_location::SourceSampleParameter; 2],
    ) -> Result<Option<Bounds>> {
        self.parameter_interval_cover(dart, sampling, limits)
    }
    fn request_nodes(&self, nodes: &[u32], axes: CoordinateAxes) -> Result<Vec<RequestRowInput>> {
        nodes
            .iter()
            .map(|&node| {
                let mut requests = Vec::new();
                for &input in self.node_origins(node) {
                    let (part, local) = Self::input_node_piece(&self.pieces, input);
                    if let Some(binding) = part.piece.bindings.get(&local) {
                        // Parameters retain original traversal even for XY.
                        requests.extend(binding.requests().cloned());
                    } else {
                        requests.extend(
                            part.piece
                                .view
                                .request_nodes(&[local], axes)?
                                .pop()
                                .expect("one native source request row")
                                .requests,
                        );
                    }
                }
                requests.sort_unstable_by_key(RootRequest::root);
                Ok(RequestRowInput { axes, requests })
            })
            .collect()
    }
    fn span_endpoint_parameter(
        &self,
        dart: u32,
        end: bool,
        root: RootId,
    ) -> Result<Option<ExactRational>> {
        for item in self.cells.span_uses((dart / 2) as usize) {
            let (part, local) = Self::input_dart_piece(
                &self.pieces,
                (item.span as u32).wrapping_mul(2) ^ u32::from(item.reversed) ^ (dart & 1),
            );
            if !part.piece.original_span((local / 2) as usize)
                || !part
                    .piece
                    .view
                    .source_ranges(local)?
                    .iter()
                    .any(|(candidate, _)| *candidate == root)
            {
                continue;
            }
            let mut nodes = part.piece.view.span_nodes((local / 2) as usize);
            if local & 1 != 0 {
                nodes.reverse();
            }
            let [start, finish] = nodes;
            let node = if end { finish } else { start };
            if let Some(parameter) = part.piece.view.span_endpoint_parameter(local, end, root)? {
                return Ok(Some(parameter));
            }
            match part.piece.view.original_endpoints(node, root)? {
                [true, false] => return Ok(Some(ExactRational::zero())),
                [false, true] => return Ok(Some(ExactRational::one())),
                [false, false] | [true, true] => {},
            }
            // Geometry chooses its parameter from the retained logical curve.
            // Actual bank input and original field eligibility stay independent.
            return super::source_placement::project(
                &part.piece.view,
                local,
                SpanSampling::Original(root),
                &part.piece.view.source_exact_site(node)?,
            )
            .map(Some);
        }
        Ok(None)
    }
    fn original_endpoints(&self, node: u32, root: RootId) -> Result<[bool; 2]> {
        let mut result = [false; 2];
        for &input in self.node_origins(node) {
            let (part, local) = Self::input_node_piece(&self.pieces, input);
            if !part.piece.bindings.contains_key(&local) {
                let endpoints = part.piece.view.original_endpoints(local, root)?;
                result[0] |= endpoints[0];
                result[1] |= endpoints[1];
            }
        }
        Ok(result)
    }
    fn proof_only_span(&self, dart: u32) -> bool {
        let (part, local) = self.dart_piece(dart);
        part.piece.view.proof_only_span(local)
    }
    fn is_axis_guard(&self, dart: u32) -> bool {
        // The representative chooses geometry, not the other uses' field obligations.
        self.cells
            .span_uses((dart / 2) as usize)
            .iter()
            .all(|item| {
                let (part, local) = Self::input_dart_piece(
                    &self.pieces,
                    (item.span as u32).wrapping_mul(2) ^ u32::from(item.reversed) ^ (dart & 1),
                );
                part.piece.view.is_axis_guard(local)
            })
    }
    fn publication_bank(&self, node: u32) -> Option<bool> {
        let (part, local) = self.node_piece(node);
        part.piece.view.publication_bank(local)
    }
    fn is_cut_bank(&self, node: u32) -> bool {
        let (part, local) = self.node_piece(node);
        // Arbitrary native cuts do not inherit the source-free Chart-meridian
        // serialization shortcut from the mere presence of a bank recipe.
        part.piece.view.is_cut_bank(local)
    }
    fn native_publication_causes(
        &self,
        node: u32,
        roots: &[RootRequest],
    ) -> Result<Vec<PublicationCause>> {
        let mut causes = Vec::new();
        for &input in self.node_origins(node) {
            let (part, local) = Self::input_node_piece(&self.pieces, input);
            if !part.piece.bindings.contains_key(&local) {
                causes.extend(part.piece.view.native_publication_causes(local, roots)?);
            }
        }
        Ok(causes)
    }
}

/// Delegate ordinary source behavior without allocating per-node dispatch state.
macro_rules! view_call {
    ($view:expr, $source:ident => $body:expr) => {
        match $view {
            SourceView::Native($source) => $body,
            SourceView::Banked($source) => $body,
        }
    };
}

impl<C: RegionSource, Derived: RegionSource> CellTopology for SourceView<C, Derived> {
    fn node_count(&self) -> usize {
        view_call!(self, source => source.node_count())
    }
    fn span_count(&self) -> usize {
        view_call!(self, source => source.span_count())
    }
    fn face_count(&self) -> usize {
        view_call!(self, source => source.face_count())
    }
    fn span_nodes(&self, span: usize) -> [u32; 2] {
        view_call!(self, source => source.span_nodes(span))
    }
    fn left_face(&self, dart: u32) -> u32 {
        view_call!(self, source => source.left_face(dart))
    }
    fn successor(&self, dart: u32) -> u32 {
        view_call!(self, source => source.successor(dart))
    }
    fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        match self {
            Self::Native(source) => Either::Native(source.incident_darts(node)),
            Self::Banked(source) => Either::Banked(source.incident_darts(node)),
        }
    }
    fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        match self {
            Self::Native(source) => Either::Native(source.isolated_hosts()),
            Self::Banked(source) => Either::Banked(source.isolated_hosts()),
        }
    }
}

impl<C: RegionSource, Derived: RegionSource> RegionSource for SourceView<C, Derived> {
    fn unchanged_spherical_source(&self) -> Option<&topology::RetainedSphericalSource> {
        match self {
            Self::Native(source) => source.unchanged_spherical_source(),
            Self::Banked(_) => None,
        }
    }
    fn geometry_selection(&self) -> Result<CellSelection> {
        view_call!(self, source => source.geometry_selection())
    }
    fn polygon_faces(&self) -> Option<PolygonFaces<'_>> {
        view_call!(self, source => source.polygon_faces())
    }
    fn polygon_selection(&self, polygon: usize) -> Result<CellSelection> {
        view_call!(self, source => source.polygon_selection(polygon))
    }
    fn window_polygon_selection(&self, polygon: usize, both_banks: bool) -> Result<CellSelection> {
        view_call!(self, source => source.window_polygon_selection(polygon, both_banks))
    }
    fn native_grid_curve(
        &self,
        dart: u32,
    ) -> Result<Option<super::source_placement::grid::SourceGridCurve>> {
        view_call!(self, source => source.native_grid_curve(dart))
    }
    fn visit_grid_input_intervals(
        &self,
        span: usize,
        sampling: SpanSampling,
        limits: [&super::source_location::SourceSampleParameter; 2],
        visit: &mut dyn FnMut(
            Option<super::sampling::GeometryCarrierKey>,
            super::source_placement::grid::SourceGridInterval,
        ) -> std::ops::ControlFlow<()>,
    ) -> Result<std::ops::ControlFlow<()>> {
        view_call!(self, source => source.visit_grid_input_intervals(span, sampling, limits, visit))
    }
    fn source_parameter_resolution(
        &self,
        dart: u32,
        sampling: SpanSampling,
    ) -> super::source_placement::SourceParameterResolution {
        view_call!(self,source=>source.source_parameter_resolution(dart,sampling))
    }
    fn source_interval_coordinate_cover(
        &self,
        dart: u32,
        sampling: SpanSampling,
        limits: [&super::source_location::SourceSampleParameter; 2],
    ) -> Result<Option<Bounds>> {
        view_call!(self,source=>source.source_interval_coordinate_cover(dart,sampling,limits))
    }
    fn source_interval_station(
        &self,
        dart: u32,
        sampling: SpanSampling,
        limits: [&super::source_location::SourceSampleParameter; 2],
        fraction: &ExactRational,
    ) -> Result<super::source_placement::SourceInterior> {
        view_call!(self,source=>source.source_interval_station(dart,sampling,limits,fraction))
    }
    fn visit_node_native_parameters<Visitor: FnMut(usize, ExactRational) -> Result<()>>(
        &self,
        node: u32,
        visit: Visitor,
    ) -> Result<super::source_location::OriginalSampleProjection> {
        view_call!(self,source=>source.visit_node_native_parameters(node,visit))
    }
    fn original_native_rays(&self, span: usize) -> Option<[[f64; 3]; 2]> {
        view_call!(self, source => source.original_native_rays(span))
    }
    fn visit_original_native_intervals<Visitor: FnMut(OriginalNativeInterval) -> Result<()>>(
        &self,
        dart: u32,
        visit: Visitor,
    ) -> Result<super::source_location::OriginalSampleProjection> {
        view_call!(self, source => source.visit_original_native_intervals(dart, visit))
    }

    fn visit_spherical_node_stations<
        Visitor: FnMut(topology::SphericalCarrierStation) -> Result<()>,
    >(
        &self,
        node: u32,
        original: &topology::RetainedSphericalSource,
        visit: Visitor,
    ) -> Result<super::source_location::OriginalSampleProjection> {
        view_call!(self, source => source.visit_spherical_node_stations(node, original, visit))
    }

    fn original_native_face(&self, face: u32) -> Option<u32> {
        view_call!(self, source => source.original_native_face(face))
    }

    fn original_geometry(
        &self,
        address: &super::source_location::OriginalGeometryLocation,
    ) -> Result<[ExactRational; 2]> {
        view_call!(self, source => source.original_geometry(address))
    }
    fn parameter_sampler<'source>(
        &'source self,
        span: usize,
        sampling: SpanSampling,
        parameter: &'source super::source_location::SourceSampleParameter,
    ) -> impl SourceSiteSampler + 'source {
        match self {
            Self::Native(source) => {
                Either::Native(source.parameter_sampler(span, sampling, parameter))
            },
            Self::Banked(source) => {
                Either::Banked(source.parameter_sampler(span, sampling, parameter))
            },
        }
    }
    fn visit_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
        &self,
        dart: u32,
        visit: Visitor,
    ) -> Result<()> {
        view_call!(self, source => source.visit_original_carriers(dart, visit))
    }
    fn visit_node_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
        &self,
        node: u32,
        visit: Visitor,
    ) -> Result<()> {
        view_call!(self, source => source.visit_node_original_carriers(node, visit))
    }

    fn native_row_support(&self) -> Option<&RowSupport> {
        match self {
            Self::Native(source) => source.native_row_support(),
            Self::Banked(_) => None,
        }
    }
    fn recipient_layouts(&self) -> Option<Vec<SelectedLayout>> {
        view_call!(self, source => source.recipient_layouts())
    }
    fn row_selection(&self, row: usize) -> Result<CellSelection> {
        view_call!(self, source => source.row_selection(row))
    }
    fn window_row_selection(&self, row: usize, both_banks: bool) -> Result<CellSelection> {
        view_call!(self, source => source.window_row_selection(row, both_banks))
    }
    fn source_catalog(&self) -> &SourceCatalog {
        view_call!(self, source => source.source_catalog())
    }
    fn restricts_original_support(&self) -> bool {
        view_call!(self, source => source.restricts_original_support())
    }
    fn current_drawing_envelopes(&self) -> Result<Option<Vec<SourceEnvelope>>> {
        view_call!(self, source => source.current_drawing_envelopes())
    }
    fn native_point_is_unselected(&self, point: Point) -> Result<Option<bool>> {
        view_call!(self, source => source.native_point_is_unselected(point))
    }
    fn native_circle_inputs(&self, span: usize, circle: &SourceCircle) -> Result<bool> {
        view_call!(self, source => source.native_circle_inputs(span, circle))
    }
    fn source_site(&self, node: u32) -> Result<Point> {
        view_call!(self, source => source.source_site(node))
    }
    fn source_exact_site(&self, node: u32) -> Result<[ExactRational; 2]> {
        view_call!(self, source => source.source_exact_site(node))
    }
    fn site_sampler(&self, node: u32) -> impl SourceSiteSampler + '_ {
        match self {
            Self::Native(source) => Either::Native(source.site_sampler(node)),
            Self::Banked(source) => Either::Banked(source.site_sampler(node)),
        }
    }
    fn visit_node_field_sources<Visitor: FnMut(&RootRequest, Point) -> Result<()>>(
        &self,
        node: u32,
        requests: &[RootRequest],
        visit: Visitor,
    ) -> Result<()> {
        view_call!(self, source => source.visit_node_field_sources(node, requests, visit))
    }
    fn visit_span_field_sources<Visitor: FnMut(&RootRequest, Point) -> Result<()>>(
        &self,
        span: usize,
        sampling: SpanSampling,
        parameter: &super::source_location::SourceSampleParameter,
        requests: &[RootRequest],
        visit: Visitor,
    ) -> Result<()> {
        view_call!(self, source => source.visit_span_field_sources(span, sampling, parameter, requests, visit))
    }
    fn retained_endpoint_source(
        &self,
        node: u32,
        root: RootId,
        end: bool,
    ) -> Result<Option<Point>> {
        view_call!(self, source => source.retained_endpoint_source(node, root, end))
    }
    fn sample_native(&self, dart: u32, parameter: f64) -> Result<Point> {
        view_call!(self, source => source.sample_native(dart, parameter))
    }
    fn sample_native_exact(&self, dart: u32, parameter: f64) -> Result<[ExactRational; 2]> {
        view_call!(self, source => source.sample_native_exact(dart, parameter))
    }
    fn sample_native_fraction(
        &self,
        dart: u32,
        parameter: &ExactRational,
    ) -> Result<[ExactRational; 2]> {
        view_call!(self, source => source.sample_native_fraction(dart, parameter))
    }
    fn project_native(&self, dart: u32, point: Point) -> Result<f64> {
        view_call!(self, source => source.project_native(dart, point))
    }
    fn project_native_exact(&self, dart: u32, point: &[ExactRational; 2]) -> Result<ExactRational> {
        view_call!(self, source => source.project_native_exact(dart, point))
    }
    fn source_intervals(&self, dart: u32) -> Result<Vec<(RootId, [f64; 2])>> {
        view_call!(self, source => source.source_intervals(dart))
    }
    fn source_ranges(&self, dart: u32) -> Result<Vec<(RootId, [ExactRational; 2])>> {
        view_call!(self, source => source.source_ranges(dart))
    }
    fn request_span_point(
        &self,
        dart: u32,
        point: &[ExactRational; 2],
        axes: CoordinateAxes,
    ) -> Result<RequestRowInput> {
        view_call!(self, source => source.request_span_point(dart, point, axes))
    }
    fn native_span_coordinate_cover(&self, dart: u32) -> Result<Option<Bounds>> {
        view_call!(self, source => source.native_span_coordinate_cover(dart))
    }
    fn source_exact_interval_coordinate_cover(
        &self,
        dart: u32,
        sampling: SpanSampling,
        parameters: [&ExactRational; 2],
    ) -> Result<Option<Bounds>> {
        view_call!(self, source =>
            source.source_exact_interval_coordinate_cover(dart, sampling, parameters))
    }
    fn request_nodes(&self, nodes: &[u32], axes: CoordinateAxes) -> Result<Vec<RequestRowInput>> {
        view_call!(self, source => source.request_nodes(nodes, axes))
    }
    fn span_endpoint_parameter(
        &self,
        dart: u32,
        end: bool,
        root: RootId,
    ) -> Result<Option<ExactRational>> {
        view_call!(self, source => source.span_endpoint_parameter(dart, end, root))
    }
    fn original_endpoints(&self, node: u32, root: RootId) -> Result<[bool; 2]> {
        view_call!(self, source => source.original_endpoints(node, root))
    }
    fn proof_only_span(&self, dart: u32) -> bool {
        view_call!(self, source => source.proof_only_span(dart))
    }
    fn is_axis_guard(&self, dart: u32) -> bool {
        view_call!(self, source => source.is_axis_guard(dart))
    }
    fn publication_bank(&self, node: u32) -> Option<bool> {
        view_call!(self, source => source.publication_bank(node))
    }
    fn is_cut_bank(&self, node: u32) -> bool {
        view_call!(self, source => source.is_cut_bank(node))
    }
    fn is_proof_carrier_port(&self, node: u32) -> bool {
        view_call!(self, source => source.is_proof_carrier_port(node))
    }
    fn native_publication_causes(
        &self,
        node: u32,
        roots: &[RootRequest],
    ) -> Result<Vec<PublicationCause>> {
        view_call!(self, source => source.native_publication_causes(node, roots))
    }
}

#[cfg(test)]
mod tests {
    use super::super::CanonicalRegion;
    use super::super::source_location::ProjectionWork;
    use super::*;
    use crate::crs::TransformOptions;
    use crate::crs::frame::Frame;
    use crate::geometry::space::{DirectedRegionAdmission, GeometryModel, Space};
    use crate::geometry::space_conversion::SpaceShapeTransform;
    use crate::geometry::space_conversion::regions::sampling::visit_geometry_inputs;
    use crate::geometry::topology::SelectedChartCut;
    use crate::geometry::{OriginalSource, XY, same_topological_coordinate};

    fn apply_input_candidate<C: RegionSource>(
        current: SourceView<C>,
        candidate: CurrentInputRestriction,
    ) -> SourceView<C> {
        match candidate {
            CurrentInputRestriction::Unchanged => current,
            CurrentInputRestriction::Replace(replacement) => {
                SourceView::Banked(replacement.build(current).unwrap())
            },
        }
    }

    #[test]
    fn input_windows_clip_a_proved_cartesian_chart_without_changing_original_authority() {
        let (original, _) = opposite_original_banks();
        let selection = original.conversion_selection();
        let bank = DerivedBankView::build(Arc::clone(&original), |source| {
            Ok(BankAssembly::disjoint(vec![BankPiece::restrict(
                source,
                Bounds::new_raw(-1.0, -1.0, 1.0, 1.0),
                &selection,
                |_, _| Ok(BankPieceBindings::default()),
            )?]))
        })
        .unwrap();
        let current: SourceView<_> = SourceView::Banked(bank);
        let windows = vec![Bounds::new_raw(-0.5, -0.5, 0.5, 0.5)];
        let candidate = current
            .current_input_restriction(&windows)
            .unwrap()
            .unwrap();
        assert!(matches!(&candidate, CurrentInputRestriction::Replace(_)));
        let current = apply_input_candidate(current, candidate);
        assert!(std::ptr::eq(
            current.source_catalog(),
            original.source_catalog()
        ));
        let layout = match &current {
            SourceView::Banked(bank) => bank.selected_layout(),
            SourceView::Native(_) => unreachable!(),
        };
        assert_eq!(layout.lines.len(), 1);
        let mut points = layout.lines[0]
            .nodes(&current)
            .map(|node| current.source_site(node).unwrap().x)
            .collect::<Vec<_>>();
        points.sort_unstable_by(f64::total_cmp);
        assert_eq!(points, [(-0.5_f64).next_down(), 0.5_f64.next_up()]);
        assert!(
            matches!(
                current
                    .current_input_restriction(&windows)
                    .unwrap()
                    .unwrap(),
                CurrentInputRestriction::Unchanged
            ),
            "a completed source cut must not repeat unchanged replacement"
        );
    }

    #[test]
    fn execution_input_restriction_keeps_a_displaced_logical_zero_and_excludes_only_proved_uses() {
        let (original, bank) = opposite_original_banks();
        let DerivedBankView {
            source, mut pieces, ..
        } = bank;
        let right = pieces.pop().unwrap().piece;
        let left = BankPiece::restrict(
            &source,
            Bounds::new_raw(-1.0, -1.0, 0.0, 1.0),
            &original.conversion_selection(),
            |_, _| Ok(BankPieceBindings::default()),
        )
        .unwrap();
        let bank = DerivedBankView::build_shared(source, |_| {
            Ok(BankAssembly::disjoint(vec![left, right]))
        })
        .unwrap();
        let current: SourceView<_> = SourceView::Banked(bank);
        let candidate = current
            .current_input_restriction(&[Bounds::new_raw(0.2, -0.5, 0.3, 0.5)])
            .unwrap()
            .unwrap();
        assert!(matches!(&candidate, CurrentInputRestriction::Replace(_)));
        let current = apply_input_candidate(current, candidate);
        let SourceView::Banked(bank) = &current else {
            unreachable!()
        };
        assert_eq!(
            bank.pieces[0].piece.view.node_count(),
            0,
            "the aligned left input is really excluded"
        );
        let layout = bank.selected_layout();
        assert_eq!(layout.lines.len(), 1);
        let node = (0..bank.node_count())
            .find(|&node| bank.source_site(node as u32).unwrap() == Point::new_raw_xy(0.0, 0.0))
            .expect("inputx+.25 retains its actual logicalx0 use") as u32;
        assert_eq!(
            bank.site_sampler(node).sample_xy().unwrap(),
            Point::new_raw_xy(0.25, 0.0)
        );
        assert!(bank.site_sampler(node).positioning().is_one_sided());
        assert_eq!(
            bank.request_nodes(&[node], CoordinateAxes::XYZ).unwrap()[0]
                .requests
                .len(),
            2
        );
        assert!(
            layout.lines[0]
                .nodes(bank)
                .any(|node| same_topological_coordinate(bank.source_site(node).unwrap().x, 1.0)),
            "the unproved piece is preserved for actual-input inspection, not silently trimmed"
        );
    }

    #[test]
    fn an_unknown_interface_use_preserves_both_actual_paired_sides_for_inspection() {
        let space = Space::planar(Frame::None);
        let transform = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let shape = crate::io::parse_wkt("POLYGON((-1 -1,1 -1,1 1,-1 1,-1 -1))").unwrap();
        let retained = transform.retain_source(&shape).unwrap();
        let CanonicalRegion::Planar(original) = retained.original().unwrap() else {
            unreachable!()
        };
        let bank = DerivedBankView::build(Arc::clone(original), |source| {
            let mut parts = Vec::new();
            for (index, bounds) in [
                Bounds::new_raw(-1.0, -1.0, 0.0, 1.0),
                Bounds::new_raw(0.0, -1.0, 1.0, 1.0),
            ]
            .into_iter()
            .enumerate()
            {
                parts.push(BankPiece::restrict(
                    source,
                    bounds,
                    &original.conversion_selection(),
                    |_, view| {
                        let mut bindings = BankPieceBindings::default();
                        if index == 0 {
                            let node = (0..view.node_count())
                                .find(|&node| {
                                    view.source_site(node as u32).unwrap()
                                        == Point::new_raw_xy(0.0, -1.0)
                                })
                                .unwrap() as u32;
                            bindings.sites.insert(
                                node,
                                BankSite::Guard(GuardSiteSample::at(
                                    view.source_exact_site(node)?,
                                    None,
                                )),
                            );
                        }
                        Ok(bindings)
                    },
                )?);
            }
            let mut assembly = BankAssembly::disjoint(parts);
            assert!(assembly.try_identify_interface(
                [0, 1],
                InterfaceAxis::X,
                &ExactRational::zero(),
                [&ExactRational::from_f64(-1.0), &ExactRational::one()],
            )?);
            Ok(assembly)
        })
        .unwrap();
        let current: SourceView<_> = SourceView::Banked(bank);
        assert!(matches!(
            current
                .current_input_restriction(&[Bounds::new_raw(-0.5, -0.25, 0.5, 0.25)])
                .unwrap()
                .unwrap(),
            CurrentInputRestriction::Unchanged
        ));
        let SourceView::Banked(bank) = current else {
            unreachable!()
        };
        let paired = (0..bank.span_count())
            .find(|&span| bank.cells.span_uses(span).len() == 2)
            .unwrap();
        assert!(
            bank.span_nodes(paired)
                .into_iter()
                .all(|node| [-1.0, 1.0].contains(&bank.source_site(node).unwrap().y)),
            "a missing input law cannot carve only one of two sewn sides"
        );
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native spherical source construction"
    )]
    fn a_current_meridian_restriction_keeps_its_native_ray_clock_and_original_fields() {
        let source_space =
            Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Spherical).unwrap();
        let target = Space::planar(Frame::Crs("EPSG:3857".into()));
        let transform = SpaceShapeTransform::new(
            &source_space,
            target,
            TransformOptions::default(),
            Some(0.01),
            false,
        )
        .unwrap();
        let input = crate::io::parse_wkt("LINESTRING ZM(0 -60 11 100,0 60 31 200)").unwrap();
        let retained = transform.retain_source(&input).unwrap();
        let CanonicalRegion::Spherical(original) = retained.original().unwrap() else {
            unreachable!()
        };
        let metric = || transform.source_metric();
        let context = super::super::SourceArcContext::new(
            transform.coordinates.source_domain(),
            Some(&metric as &_),
        );
        let mut work = crate::geometry::ExpansionBudget::new("to_space", "current meridian");
        let view = super::super::spherical_window::SphericalWindowSource::build(
            Arc::clone(original),
            &[Bounds::new_raw(-5.0, -65.0, 5.0, 65.0)],
            input.axes(),
            &context,
            transform.precision().unwrap(),
            &mut work,
        )
        .unwrap();
        let bank = DerivedBankView::build(Arc::clone(original), |_| {
            Ok(BankAssembly::disjoint(vec![BankPiece {
                view: SourceView::Banked(view),
                bindings: BTreeMap::new(),
                approach_spans: BTreeSet::new(),
            }]))
        })
        .unwrap();
        let current: SourceView<_> = SourceView::Banked(bank);
        let candidate = current
            .current_input_restriction(&[Bounds::new_raw(-1.0, 0.0, 1.0, 10.0)])
            .unwrap()
            .unwrap();
        let CurrentInputRestriction::Replace(replacement) = candidate else {
            panic!(
                "a real current native meridian must restrict without restoring original support"
            );
        };
        let restricted = replacement.build(current).unwrap();
        assert!(std::ptr::eq(
            restricted.source_catalog(),
            original.source_catalog()
        ));
        let layout = restricted.selected_layout();
        assert_eq!(layout.lines.len(), 1);
        let nodes = layout.lines[0].nodes(&restricted).collect::<Vec<_>>();
        let native_angle_noise = 1e-9;
        for &node in &nodes {
            let point = restricted.site_sampler(node).sample_xy().unwrap();
            assert!(point.x.abs() < native_angle_noise);
            assert!(point.y >= -native_angle_noise && point.y <= 10.0 + native_angle_noise);
            let rows = restricted.request_nodes(&[node], input.axes()).unwrap();
            assert!(
                !rows[0].requests.is_empty(),
                "genuine original line records survive restriction"
            );
            for request in &rows[0].requests {
                assert_eq!(
                    restricted.original_endpoints(node, request.root()).unwrap(),
                    [false; 2],
                    "new source contacts cannot borrow the original -60/60 endpoint authority"
                );
            }
        }
        let latitude = nodes
            .iter()
            .map(|&node| restricted.source_site(node).unwrap().y)
            .fold([f64::INFINITY, f64::NEG_INFINITY], |limits, y| {
                [limits[0].min(y), limits[1].max(y)]
            });
        assert!(latitude[0].abs() < native_angle_noise);
        assert!((latitude[1] - 10.0).abs() < native_angle_noise);
        for &dart in layout.lines[0].darts() {
            let dart = dart & !1;
            let fraction = ExactRational::from_f64(0.25);
            let station =
                super::super::source_location::SourceSampleParameter::numerical(fraction.clone());
            let actual = restricted
                .parameter_sampler((dart / 2) as usize, SpanSampling::Native, &station)
                .sample_xy()
                .unwrap();
            let mut native = Vec::new();
            restricted
                .visit_original_native_intervals(dart, |interval| {
                    native.push((interval.span(), interval.at(&fraction)?));
                    Ok(())
                })
                .unwrap();
            assert!(!native.is_empty());
            for (span, parameter) in native {
                let expected = original
                    .sample_native_fraction((span as u32).wrapping_mul(2), &parameter)
                    .unwrap();
                assert!((actual.x - expected[0].round().unwrap()).abs() < native_angle_noise);
                assert!(
                    (actual.y - expected[1].round().unwrap()).abs() < native_angle_noise,
                    "a child uses the retained original ray blend, not normalized endpoint blending"
                );
            }
        }
        let current: SourceView<_> = SourceView::Banked(restricted);
        assert!(
            matches!(
                current
                    .current_input_restriction(&[Bounds::new_raw(-1.0, 0.0, 1.0, 10.0)],)
                    .unwrap()
                    .unwrap(),
                CurrentInputRestriction::Unchanged,
            ),
            "the same curved request cannot issue an unchanged replacement"
        );
        let immutable = crate::geometry::OriginalSource::Spherical(Arc::clone(original));
        let domain = current.original_native_domain(&immutable).unwrap();
        assert!(domain.is_complete());
        let mut checked = 0;
        for span in 0..original.span_count() {
            if domain.uses(span).is_empty() {
                continue;
            }
            assert!(
                current
                    .current_circle_inputs(
                        &domain,
                        span,
                        &SourceCircle::Meridian(ExactRational::zero())
                    )
                    .unwrap()
            );
            let dart = (span as u32).wrapping_mul(2);
            let ends = original
                .span_nodes(span)
                .map(|node| original.source_site(node).unwrap());
            let native = original.sample_native(dart, 0.25).unwrap();
            let affine_latitude = ends[0].y + (ends[1].y - ends[0].y) * 0.25;
            assert_ne!(
                native.y, affine_latitude,
                "the admitted ray clock is not affine latitude"
            );
            checked += 1;
        }
        assert!(checked > 0);
        let other: SourceView<_> = SourceView::Native(Arc::clone(original));
        assert!(
            other
                .current_circle_inputs(&domain, 0, &SourceCircle::Meridian(ExactRational::zero()))
                .is_err(),
            "another live view cannot borrow this stage's current-use directory"
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot construct the native Chart source")]
    fn chart_window_meridian_inputs_keep_the_actual_literal_bank() {
        use crate::geometry::{ExpansionBudget, OriginalSource};

        let frame = crate::geographic::GeographicFrame::crs84();
        let original = OriginalSource::build_rows(
            TopologyDomain::Chart(frame),
            &[crate::io::parse_wkt("LINESTRING ZM(0 -30 11 100,0 30 31 200)").unwrap()],
            &mut ExpansionBudget::new("to_space", "Chart meridian inputs"),
        )
        .unwrap();
        let OriginalSource::Chart(owner) = &original else {
            unreachable!()
        };
        let cut = super::super::SelectedChartCut::open_complete_chart(Arc::clone(owner)).unwrap();
        let selection = cut.geometry_selection().unwrap();
        let source = WindowSource::build_windows(
            cut,
            &[Bounds::new_raw(-1.0, -10.0, 1.0, 10.0)],
            &selection,
        )
        .unwrap();
        let current: SourceView<_> = SourceView::Native(source);
        let domain = current.original_native_domain(&original).unwrap();
        assert!(domain.is_complete());
        let mut checked = 0;
        for span in 0..owner.span_count() {
            if domain.uses(span).is_empty()
                || !owner
                    .source_intervals((span as u32).wrapping_mul(2))
                    .unwrap()
                    .iter()
                    .any(|(root, _)| *root == RootId::from_index(0))
            {
                continue;
            }
            assert!(
                current
                    .current_circle_inputs(
                        &domain,
                        span,
                        &SourceCircle::Meridian(ExactRational::zero())
                    )
                    .unwrap()
            );
            assert!(
                !current
                    .current_circle_inputs(
                        &domain,
                        span,
                        &SourceCircle::Meridian(ExactRational::one())
                    )
                    .unwrap(),
                "a different literal longitude is a different raw-Mercator input bank"
            );
            checked += 1;
        }
        assert!(checked > 0);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot construct the native Chart source")]
    fn a_sewn_meridian_relation_keeps_displaced_peer_inputs_visible() {
        use crate::geometry::{ExpansionBudget, OriginalSource};

        let rows = [
            crate::io::parse_wkt("POLYGON((-1 -1,0 -1,0 1,-1 1,-1 -1))").unwrap(),
            crate::io::parse_wkt("POLYGON((0 -1,1 -1,1 1,0 1,0 -1))").unwrap(),
        ];
        let rows = DirectedRegionAdmission::default()
            .admit_shapes(&rows, |_| true)
            .unwrap();
        let original = OriginalSource::build_rows(
            TopologyDomain::Chart(crate::geographic::GeographicFrame::crs84()),
            &rows,
            &mut ExpansionBudget::new("to_space", "sewn meridian inputs"),
        )
        .unwrap();
        let OriginalSource::Chart(owner) = &original else {
            unreachable!()
        };
        let chart = Arc::new(SelectedChartCut::open_complete_chart(Arc::clone(owner)).unwrap());
        let bank =
            DerivedBankView::build(chart, |source| {
                let mut pieces = Vec::new();
                for (index, bounds) in [
                    Bounds::new_raw(-1.0, -1.0, 0.0, 1.0),
                    Bounds::new_raw(0.0, -1.0, 1.0, 1.0),
                ]
                .into_iter()
                .enumerate()
                {
                    pieces.push(BankPiece::restrict(
                        source,
                        bounds,
                        &source.geometry_selection()?,
                        |_, view| {
                            let mut bindings = BankPieceBindings::default();
                            if index == 0 {
                                for node in 0..view.node_count() {
                                    let node = node as u32;
                                    let point = view.source_exact_site(node)?;
                                    if point[0].is_zero() {
                                        let shifted =
                                            [ExactRational::from_f64(-0.001), point[1].clone()];
                                        bindings.sites.insert(
                                            node,
                                            BankSite::Guard(GuardSiteSample::at(
                                                shifted.clone(),
                                                Some(SourcePositionBounds {
                                                    lower: shifted,
                                                    upper: point,
                                                }),
                                            )),
                                        );
                                    }
                                }
                                for span in 0..view.span_count() {
                                    if view.span_nodes(span).into_iter().all(|node| {
                                        view.source_exact_site(node).unwrap()[0].is_zero()
                                    }) {
                                        bindings.approach_spans.insert(span);
                                    }
                                }
                            }
                            Ok(bindings)
                        },
                    )?);
                }
                let mut assembly = BankAssembly::disjoint(pieces);
                assert!(assembly.try_identify_interface(
                    [0, 1],
                    InterfaceAxis::X,
                    &ExactRational::zero(),
                    [&ExactRational::from_f64(-1.0), &ExactRational::one(),]
                )?);
                Ok(assembly)
            })
            .unwrap();
        let current: SourceView<_> = SourceView::Banked(bank);
        assert_eq!(
            current
                .native_point_is_unselected(Point::new_raw_xy(362.0, 0.0))
                .unwrap(),
            Some(true),
            "the physical alias is outside every complete displaced current cover"
        );
        assert_eq!(
            current
                .native_point_is_unselected(Point::new_raw_xy(360.0, 0.0))
                .unwrap(),
            None,
            "an in-cover physical alias is not a literal miss or original-membership proof"
        );
        let domain = current.original_native_domain(&original).unwrap();
        assert!(domain.is_complete());
        let mut checked = 0;
        for span in 0..owner.span_count() {
            if domain.uses(span).is_empty()
                || !owner
                    .native_circle_inputs(span, &SourceCircle::Meridian(ExactRational::zero()))
                    .unwrap()
            {
                continue;
            }
            assert!(
                !current
                    .current_circle_inputs(
                        &domain,
                        span,
                        &SourceCircle::Meridian(ExactRational::zero())
                    )
                    .unwrap(),
                "native ancestry on the ordinary peer cannot erase its actual displaced bank"
            );
            checked += 1;
        }
        assert!(checked > 0);
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native spherical source construction"
    )]
    fn fragmented_current_intervals_share_one_native_contact_sweep() {
        let source_space =
            Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Spherical).unwrap();
        let transform = SpaceShapeTransform::new(
            &source_space,
            Space::planar(Frame::Crs("EPSG:3857".into())),
            TransformOptions::default(),
            Some(0.01),
            false,
        )
        .unwrap();
        let input = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION(LINESTRING ZM(0 0 11 100,0 30 31 200),POINT ZM(1 1.25 61 610))",
        )
        .unwrap();
        let retained = transform.retain_source(&input).unwrap();
        let CanonicalRegion::Spherical(original) = retained.original().unwrap() else {
            unreachable!()
        };
        let metric = || transform.source_metric();
        let context = super::super::SourceArcContext::new(
            transform.coordinates.source_domain(),
            Some(&metric as &_),
        );
        let mut work = crate::geometry::ExpansionBudget::new("to_space", "fragmented meridian");
        let windows = (0..12)
            .map(|index| {
                let lower = f64::from(index) * 2.0 + 1.0;
                Bounds::new_raw(-2.0, lower, 2.0, lower + 1.0)
            })
            .collect::<Vec<_>>();
        let view = super::super::spherical_window::SphericalWindowSource::build(
            Arc::clone(original),
            &windows,
            input.axes(),
            &context,
            transform.precision().unwrap(),
            &mut work,
        )
        .unwrap();
        let layout = view.selected_layout();
        assert_eq!(layout.lines.len(), windows.len());
        assert_eq!(layout.points.len(), 1);
        let mut originals = std::collections::BTreeSet::new();
        for walk in &layout.lines {
            for &dart in walk.darts() {
                view.visit_original_native_intervals(dart, |interval| {
                    originals.insert(interval.span());
                    Ok(())
                })
                .unwrap();
            }
        }
        assert_eq!(
            originals.len(),
            1,
            "the workload must fragment one native carrier, not merely group many carriers"
        );
        let bank = DerivedBankView::build(Arc::clone(original), |_| {
            Ok(BankAssembly::disjoint(vec![BankPiece {
                view: SourceView::Banked(view),
                bindings: BTreeMap::new(),
                approach_spans: BTreeSet::new(),
            }]))
        })
        .unwrap();
        let current: SourceView<_> = SourceView::Banked(bank);
        let narrowed = windows
            .iter()
            .map(|window| Bounds::new_raw(-1.0, window.miny() + 0.25, 1.0, window.maxy() - 0.25))
            .collect::<Vec<_>>();
        let CurrentInputRestriction::Replace(replacement) = current
            .current_input_restriction(&narrowed)
            .unwrap()
            .unwrap()
        else {
            panic!("every current interval has a genuine smaller native range")
        };
        let restricted = replacement.build(current).unwrap();
        assert!(std::ptr::eq(
            restricted.source_catalog(),
            original.source_catalog()
        ));
        let layout = restricted.selected_layout();
        assert_eq!(layout.lines.len(), narrowed.len());
        assert_eq!(
            layout.points.len(),
            1,
            "closed window membership retains an isolated corner site"
        );
        let point = restricted
            .site_sampler(layout.points[0])
            .sample_xy()
            .unwrap();
        assert_eq!([point.x, point.y], [1.0, 1.25]);
        assert!(
            !restricted
                .request_nodes(&layout.points, input.axes())
                .unwrap()[0]
                .requests
                .is_empty()
        );
        let mut ranges = layout
            .lines
            .iter()
            .map(|walk| {
                walk.nodes(&restricted)
                    .map(|node| {
                        let requests = restricted.request_nodes(&[node], input.axes()).unwrap();
                        assert!(!requests[0].requests.is_empty());
                        restricted.site_sampler(node).sample_xy().unwrap().y
                    })
                    .fold([f64::INFINITY, f64::NEG_INFINITY], |range, y| {
                        [range[0].min(y), range[1].max(y)]
                    })
            })
            .collect::<Vec<_>>();
        ranges.sort_unstable_by(|a, b| a[0].total_cmp(&b[0]));
        for (actual, expected) in ranges.iter().zip(&narrowed) {
            let native_angle_noise = 1e-9;
            assert!((actual[0] - expected.miny()).abs() < native_angle_noise);
            assert!(
                (actual[1] - expected.maxy()).abs() < native_angle_noise,
                "every fragmented interval, including the final one, retains its actual contacts"
            );
        }
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native spherical source construction"
    )]
    fn a_current_selected_native_face_restricts_without_absorbing_field_inputs() {
        let source_space =
            Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Spherical).unwrap();
        let transform = SpaceShapeTransform::new(
            &source_space,
            Space::planar(Frame::Crs("EPSG:3857".into())),
            TransformOptions::default(),
            Some(0.01),
            false,
        )
        .unwrap();
        // Keep the original face wider than every later restriction, but
        // within one cube chart. Chart seams are not what distinguishes the
        // current face from the immutable original or field-only source.
        for (wkt, contains_field) in [
            ("POLYGON((-10 -20,10 -20,10 20,-10 20,-10 -20))", false),
            (
                "GEOMETRYCOLLECTION(POLYGON((-10 -20,10 -20,10 20,-10 20,-10 -20)),POINT Z(0 5 19))",
                true,
            ),
            (
                "POLYGON Z((710 -20 11,730 -20 23,730 20 37,710 20 41,710 -20 11))",
                false,
            ),
        ] {
            let input = crate::io::parse_wkt(wkt).unwrap();
            let input = DirectedRegionAdmission::default()
                .admit(&input)
                .expect("the geographic rectangle selects its directed interior");
            let retained = transform.retain_source(&input).unwrap();
            let CanonicalRegion::Spherical(original) = retained.original().unwrap() else {
                unreachable!()
            };
            let metric = || transform.source_metric();
            let context = super::super::SourceArcContext::new(
                transform.coordinates.source_domain(),
                Some(&metric as &_),
            );
            let mut work =
                crate::geometry::ExpansionBudget::new("to_space", "current selected face");
            let view = super::super::spherical_window::SphericalWindowSource::build(
                Arc::clone(original),
                &[Bounds::new_raw(-15.0, -25.0, 15.0, 25.0)],
                input.axes(),
                &context,
                transform.precision().unwrap(),
                &mut work,
            )
            .unwrap();
            let bank = DerivedBankView::build(Arc::clone(original), |_| {
                Ok(BankAssembly::disjoint(vec![BankPiece {
                    view: SourceView::Banked(view),
                    bindings: BTreeMap::new(),
                    approach_spans: BTreeSet::new(),
                }]))
            })
            .unwrap();
            let current: SourceView<_> = SourceView::Banked(bank);
            assert_eq!(
                current
                    .native_point_is_unselected(Point::new_raw_xy(0.0, 5.0))
                    .unwrap(),
                Some(false),
                "the current ordinary domain includes the original selected face"
            );
            assert_eq!(
                current
                    .native_point_is_unselected(Point::new_raw_xy(360.0, 5.0))
                    .unwrap(),
                Some(false),
                "membership uses the physical source alias, not a literal box miss"
            );
            assert_eq!(
                current
                    .native_point_is_unselected(Point::new_raw_xy(0.0, -5.0))
                    .unwrap(),
                Some(false),
                "the later exclusion probe must start inside the original face"
            );
            if wkt.starts_with("POLYGON Z") {
                let field_window = [Bounds::new_raw(709.0, -21.0, 731.0, 21.0)];
                let CurrentInputRestriction::Replace(replacement) = current
                    .current_input_restriction(&field_window)
                    .unwrap()
                    .unwrap()
                else {
                    panic!("geometry-domain exclusion still needs its independent field graph");
                };
                let empty = replacement.build(current).unwrap();
                let layout = empty.selected_layout();
                assert!(layout.lines.is_empty() && layout.points.is_empty());
                assert!(matches!(layout.areal, ArealLayout::Empty));
                let empty: SourceView<_> = SourceView::Banked(empty);
                assert_eq!(
                    empty
                        .native_point_is_unselected(Point::new_raw_xy(0.0, 5.0))
                        .unwrap(),
                    Some(true),
                    "geometry exclusion remains authoritative while polygon Z stays live"
                );
                let address = super::super::source_location::OriginalGeometryLocation::Root {
                    root: RootId::try_from(0_usize).unwrap(),
                    parameter: ExactRational::from_f64(0.5),
                };
                let mut geometry_uses = Vec::new();
                let projection = super::super::source_location::OriginalGeometryProjection::visit_original_geometry(
                    &empty,
                    retained.original().unwrap(),
                    &address,
                    |_| None,
                    |location| {
                        geometry_uses.push(location);
                        Ok(())
                    },
                ).unwrap();
                assert!(matches!(
                    projection,
                    super::super::source_location::OriginalSampleProjection::Complete
                ));
                assert!(
                    geometry_uses.is_empty(),
                    "a geometry request cannot restore the retained field-only graph"
                );
                let polygons = empty.polygon_layouts().unwrap();
                assert!(
                    polygons
                        .iter()
                        .all(|layout| matches!(layout.areal, ArealLayout::Empty))
                );
                let nodes = (0..empty.node_count())
                    .map(|node| node as u32)
                    .collect::<Vec<_>>();
                let requests = empty.request_nodes(&nodes, input.axes()).unwrap();
                let interest = super::super::field_interest::PolygonFieldInterest::build(
                    &empty,
                    &polygons,
                    &nodes,
                    &requests,
                    super::super::field_interest::FieldDemand::GridEligibility,
                )
                .unwrap();
                assert!(
                    !interest.is_empty(),
                    "geometry exclusion cannot erase polygon Z eligibility"
                );
                let geometry_domain = empty
                    .original_native_domain(retained.original().unwrap())
                    .unwrap();
                assert!(
                    geometry_domain.is_complete(),
                    "known geometry exclusion is complete despite retained field data"
                );
                assert!(
                    geometry_domain.excludes_all_geometry(),
                    "retained polygon fields do not create surviving geometry in any clock"
                );
                for span in 0..original.span_count() {
                    assert!(
                        geometry_domain.uses(span).is_empty(),
                        "field-only ancestry must not commission a geometry target host"
                    );
                }
                let mut original_fields = 0;
                let mut retained_fields = 0;
                for (&node, row) in nodes.iter().zip(&requests) {
                    let mut native_inputs = Vec::new();
                    visit_geometry_inputs(&empty.site_sampler(node), |point| {
                        native_inputs.push(point);
                    })
                    .unwrap();
                    empty
                        .visit_node_field_sources(node, &row.requests, |request, point| {
                            let endpoint = if request.provenance()
                                == RequestProvenance::Retained
                                && (request.parameter().is_zero() || request.parameter().is_one())
                            {
                                empty.retained_endpoint_source(
                                    node, request.root(), request.parameter().is_one(),
                                )?
                            } else {
                                None
                            };
                            if let Some(endpoint) = endpoint {
                                assert_eq!([point.x, point.y], [endpoint.x, endpoint.y]);
                                assert!([710.0, 730.0].contains(&point.x));
                                retained_fields += 1;
                            } else {
                                assert!(native_inputs.iter().any(|input| {
                                    XY::new(point.x, point.y) == XY::new(input.x, input.y)
                                }), "non-endpoint field bindings retain an actual issued native input");
                            }
                            assert!(
                                field_window[0].miny() <= point.y
                                    && point.y <= field_window[0].maxy()
                            );
                            original_fields += 1;
                            Ok(())
                        })
                        .unwrap();
                }
                assert!(
                    original_fields >= 4 && retained_fields >= 4,
                    "literal original polygon inputs survive the empty geometry"
                );
                continue;
            }
            let windows = [
                Bounds::new_raw(-1.0, 0.0, 1.0, 10.0),
                Bounds::new_raw(0.0, 3.0, 0.0, 8.0),
            ];
            let candidate = current
                .current_input_restriction(&windows)
                .unwrap()
                .unwrap();
            let CurrentInputRestriction::Replace(replacement) = candidate else {
                panic!("a clear selected current native face must have a real source action");
            };
            let restricted = replacement.build(current).unwrap();
            assert!(!matches!(
                restricted.selected_layout().areal,
                ArealLayout::Empty
            ));
            let restricted: SourceView<_> = SourceView::Banked(restricted);
            assert_eq!(
                restricted
                    .native_point_is_unselected(Point::new_raw_xy(0.0, 5.0))
                    .unwrap(),
                Some(false),
            );
            assert_eq!(
                restricted
                    .native_point_is_unselected(Point::new_raw_xy(0.0, -5.0))
                    .unwrap(),
                Some(true),
                "current-domain exclusion must not delegate to the full original polygon"
            );
            assert!(std::ptr::eq(
                restricted.source_catalog(),
                original.source_catalog()
            ));
            let polygon = restricted.polygon_selection(0).unwrap();
            assert!(
                polygon.faces.iter().any(|&selected| selected),
                "the selected face remains hosted by the genuine original polygon"
            );
            let mut retained_fields = 0_usize;
            for node in 0..restricted.node_count() {
                let node = node as u32;
                let point = restricted.site_sampler(node).sample_xy().unwrap();
                assert!(windows[0].minx() <= point.x && point.x <= windows[0].maxx());
                assert!(windows[0].miny() <= point.y && point.y <= windows[0].maxy());
                let rows = restricted.request_nodes(&[node], input.axes()).unwrap();
                if rows[0].requests.is_empty() {
                    assert!(
                        polygon.nodes[node as usize],
                        "new source-free closure inherits its actual original face scope"
                    );
                } else {
                    assert!(contains_field);
                    retained_fields += 1;
                    assert_eq!([point.x, point.y], [0.0, 5.0]);
                    restricted
                        .visit_node_field_sources(node, &rows[0].requests, |_, actual| {
                            assert_eq!(
                                [actual.x, actual.y],
                                [0.0, 5.0],
                                "the original record keeps its own actual field input"
                            );
                            Ok(())
                        })
                        .unwrap();
                }
            }
            assert_eq!(retained_fields, usize::from(contains_field));
            let mut literal_guards = 0_usize;
            for span in 0..restricted.span_count() {
                let dart = (span as u32).wrapping_mul(2);
                if !restricted.is_axis_guard(dart) {
                    continue;
                }
                literal_guards = literal_guards.wrapping_add(1);
                let station = super::super::source_location::SourceSampleParameter::numerical(
                    ExactRational::from_f64(0.25),
                );
                let point = restricted
                    .parameter_sampler(span, SpanSampling::Native, &station)
                    .sample_xy()
                    .unwrap();
                assert!(windows[0].minx() <= point.x && point.x <= windows[0].maxx());
                assert!(windows[0].miny() <= point.y && point.y <= windows[0].maxy());
                assert!(
                    [-1.0, 1.0].contains(&point.x) || [0.0, 10.0].contains(&point.y),
                    "the actual guard follows the new native rectangle"
                );
                let whole = restricted
                    .native_span_coordinate_cover(dart)
                    .unwrap()
                    .unwrap();
                let limits = [ExactRational::from_f64(0.25), ExactRational::from_f64(0.5)];
                let cover = restricted
                    .source_exact_interval_coordinate_cover(
                        dart,
                        SpanSampling::Native,
                        limits.each_ref(),
                    )
                    .unwrap()
                    .unwrap();
                let extent = |bounds: Bounds| {
                    (bounds.maxx() - bounds.minx()).max(bounds.maxy() - bounds.miny())
                };
                assert!(
                    extent(cover) < 0.5 * extent(whole),
                    "a strict guard subinterval must shrink its complete source cover"
                );
                for fraction in [0.25, 0.375, 0.5] {
                    let station = super::super::source_location::SourceSampleParameter::numerical(
                        ExactRational::from_f64(fraction),
                    );
                    let point = restricted
                        .parameter_sampler(span, SpanSampling::Native, &station)
                        .sample_xy()
                        .unwrap();
                    assert!(cover.minx() <= point.x && point.x <= cover.maxx());
                    assert!(cover.miny() <= point.y && point.y <= cover.maxy());
                }
            }
            assert!(literal_guards > 0);
            assert!(matches!(
                restricted
                    .current_input_restriction(&windows)
                    .unwrap()
                    .unwrap(),
                CurrentInputRestriction::Unchanged,
            ));
            assert!(
                matches!(
                    restricted
                        .current_input_restriction(&[Bounds::new_raw(-5.0, -5.0, 5.0, 15.0)])
                        .unwrap()
                        .unwrap(),
                    CurrentInputRestriction::Unchanged,
                ),
                "a wider later request cannot restore excluded original support"
            );
            let smaller = [Bounds::new_raw(-0.5, 2.0, 0.5, 8.0)];
            let CurrentInputRestriction::Replace(replacement) = restricted
                .current_input_restriction(&smaller)
                .unwrap()
                .unwrap()
            else {
                panic!("the current selected domain supports a second strict interior cut");
            };
            let smaller = replacement.build(restricted).unwrap();
            let smaller: SourceView<_> = SourceView::Banked(smaller);
            assert!(std::ptr::eq(
                smaller.source_catalog(),
                original.source_catalog()
            ));
            for node in 0..smaller.node_count() {
                let point = smaller.site_sampler(node as u32).sample_xy().unwrap();
                assert!(point.x.abs() <= 0.5 && point.y >= 2.0 && point.y <= 8.0);
            }
            assert!(
                matches!(
                    smaller
                        .current_input_restriction(&windows)
                        .unwrap()
                        .unwrap(),
                    CurrentInputRestriction::Unchanged,
                ),
                "the immutable base sampler cannot restore the previous selected rectangle"
            );
            let CurrentInputRestriction::Replace(replacement) = smaller
                .current_input_restriction(&[Bounds::new_raw(0.0, 1.0, 1.0, 9.0)])
                .unwrap()
                .unwrap()
            else {
                panic!(
                    "a partial overlap must intersect current guards, not the older base domain"
                );
            };
            let half = replacement.build(smaller).unwrap();
            let half: SourceView<_> = SourceView::Banked(half);
            for node in 0..half.node_count() {
                let point = half.site_sampler(node as u32).sample_xy().unwrap();
                assert!(point.x >= 0.0 && point.x <= 0.5 && point.y >= 2.0 && point.y <= 8.0);
            }
            if contains_field {
                let nodes = (0..half.node_count())
                    .map(|node| node as u32)
                    .collect::<Vec<_>>();
                let rows = half.request_nodes(&nodes, input.axes()).unwrap();
                assert!(
                    rows.iter().any(|row| !row.requests.is_empty()),
                    "a genuine original record survives when a current guard passes through it"
                );
                for (node, row) in nodes.into_iter().zip(rows) {
                    half.visit_node_field_sources(node, &row.requests, |_, point| {
                        assert_eq!([point.x, point.y], [0.0, 5.0]);
                        Ok(())
                    })
                    .unwrap();
                }
            }
            assert!(std::ptr::eq(
                half.source_catalog(),
                original.source_catalog()
            ));
            let CurrentInputRestriction::Replace(replacement) = half
                .current_input_restriction(&[Bounds::new_raw(3.0, 3.0, 4.0, 7.0)])
                .unwrap()
                .unwrap()
            else {
                panic!("the current domain can prove a genuine closed empty intersection");
            };
            let empty = replacement.build(half).unwrap();
            let layout = empty.selected_layout();
            assert!(layout.lines.is_empty());
            assert!(layout.points.is_empty());
            assert!(matches!(layout.areal, ArealLayout::Empty));
            let empty: SourceView<_> = SourceView::Banked(empty);
            let layout = selected_layout(&empty, &empty.row_selection(0).unwrap());
            assert!(layout.lines.is_empty() && layout.points.is_empty());
            assert!(matches!(layout.areal, ArealLayout::Empty));
            assert!(std::ptr::eq(
                empty.source_catalog(),
                original.source_catalog()
            ));
        }
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native spherical source construction or PROJ"
    )]
    fn partial_circle_root_restricted_to_a_point_keeps_only_its_native_node() {
        use super::super::source_location::{
            OriginalGeometryLocation, OriginalGeometryProjection as _, OriginalSampleProjection,
            ProjectedSourceLocation,
        };
        use crate::geometry::{ExpansionBudget, OriginalSource};

        let frame = crate::geographic::GeographicFrame::crs84();
        for (wkt, numerator, axis, fixed) in [
            ("LINESTRING(0 -30,0 30)", 5, 1, 0.0),
            ("LINESTRING(0 30,0 -30)", 1, 1, 0.0),
            ("LINESTRING(90 -30,90 30)", 5, 1, 90.0),
            ("LINESTRING(90 30,90 -30)", 1, 1, 90.0),
            ("LINESTRING(-30 0,30 0)", 5, 0, 0.0),
            ("LINESTRING(30 0,-30 0)", 1, 0, 0.0),
        ] {
            let mut budget = ExpansionBudget::new("source placement", "closed singleton");
            let original = OriginalSource::build_rows(
                TopologyDomain::Spherical(frame),
                &[crate::io::parse_wkt(wkt).unwrap()],
                &mut budget,
            )
            .unwrap();
            let OriginalSource::Spherical(owner) = &original else {
                unreachable!()
            };
            let context =
                crate::geometry::SourceArcContext::<crate::crs::GeodesicMetric>::cartesian();
            let precision = super::super::ConversionPrecision::Metric {
                tolerance: 0.01,
                metric: crate::crs::ResolvedMetric::COORDINATE,
            };
            let windowed = super::super::spherical_window::SphericalWindowSource::build(
                Arc::clone(owner),
                &[if axis == 1 {
                    Bounds::new_raw(fixed - 1.0, -20.0, fixed + 1.0, 20.0)
                } else {
                    Bounds::new_raw(-20.0, -1.0, 20.0, 1.0)
                }],
                CoordinateAxes::XY,
                &context,
                &precision,
                &mut budget,
            )
            .unwrap();
            let bank = DerivedBankView::build(Arc::clone(owner), |_| {
                Ok(BankAssembly::disjoint(vec![BankPiece {
                    view: SourceView::Banked(windowed),
                    bindings: BTreeMap::new(),
                    approach_spans: BTreeSet::new(),
                }]))
            })
            .unwrap();
            let current = SourceView::Banked(bank);
            let CurrentInputRestriction::Replace(replacement) = current
                .current_input_restriction(&[if axis == 1 {
                    Bounds::new_raw(fixed, 20.0, fixed + 1.0, 25.0)
                } else {
                    Bounds::new_raw(20.0, 0.0, 25.0, 1.0)
                }])
                .unwrap()
                .unwrap()
            else {
                panic!("a closed current endpoint must survive the strict source restriction");
            };
            let bank = replacement.build(current).unwrap();
            let layout = bank.selected_layout();
            assert!(layout.lines.is_empty());
            assert_eq!(layout.points.len(), 1);
            let current = SourceView::Banked(bank);
            let root = RootId::try_from(0_usize).unwrap();
            for sampling in [SpanSampling::Native, SpanSampling::Original(root)] {
                for (numerator, denominator, present) in [
                    (numerator, 6, true),
                    (1, 3, false),
                    (2, 3, false),
                    (0, 1, false),
                    (1, 1, false),
                ] {
                    let address = OriginalGeometryLocation::Root {
                        root,
                        parameter: ExactRational::from_f64(f64::from(numerator))
                            .try_quotient(&ExactRational::from_f64(f64::from(denominator)))
                            .unwrap(),
                    };
                    let mut uses = Vec::new();
                    let state = current
                        .visit_original_geometry(
                            &original,
                            &address,
                            |_| Some(sampling),
                            |location| {
                                uses.push(location);
                                Ok(())
                            },
                        )
                        .unwrap();
                    assert!(matches!(state, OriginalSampleProjection::Complete));
                    assert_eq!(!uses.is_empty(), present);
                    for location in uses {
                        let ProjectedSourceLocation::Node { node, .. } = location else {
                            panic!("the singleton must not repopulate an old native interval");
                        };
                        assert_eq!(current.original_endpoints(node, root).unwrap(), [false; 2]);
                    }
                }
            }
        }
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native spherical source construction or PROJ"
    )]
    fn native_preparation_consumes_a_partial_current_selected_face() {
        native_preparation_for_current_selected_face(
            Bounds::new_raw(-1.0, 0.0, 1.0, 10.0),
            [-1.0, 0.0, 1.0, 10.0],
            false,
        );
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native spherical source construction or PROJ"
    )]
    fn native_preparation_retains_current_east_carrier_fields() {
        native_preparation_for_current_selected_face(
            Bounds::new_raw(9.0, 1.0, 11.0, 10.0),
            [9.0, 1.0, 10.0, 10.0],
            false,
        );
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native spherical source construction or PROJ"
    )]
    fn native_preparation_retains_current_branching_cut() {
        native_preparation_for_current_selected_face(
            Bounds::new_raw(0.0, 0.0, 1.0, 10.0),
            [0.0, 0.0, 1.0, 10.0],
            true,
        );
    }

    fn native_preparation_for_current_selected_face(
        window: Bounds,
        selected_limits: [f64; 4],
        cut_branch: bool,
    ) {
        let source_space =
            Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Spherical).unwrap();
        let transform = SpaceShapeTransform::new(
            &source_space,
            Space::planar(Frame::Crs("EPSG:3857".into())),
            TransformOptions::default(),
            Some(0.01),
            false,
        )
        .unwrap();
        let input = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION(POLYGON ZM((-10 -60 11 101,10 -60 23 203,10 60 47 407,-10 60 59 509,-10 -60 11 101)),LINESTRING ZM(-5 0 67 607,5 10 79 709),LINESTRING ZM(-5 10 83 809,5 0 97 907))",
        )
        .unwrap();
        let input = DirectedRegionAdmission::default()
            .admit(&input)
            .expect("the geographic rectangle selects its directed interior");
        let retained = transform.retain_source(&input).unwrap();
        let CanonicalRegion::Spherical(original) = retained.original().unwrap() else {
            unreachable!()
        };
        transform
            .coordinates
            .with_request(|held| {
                assert!(held.is_raw_web_mercator_forward(), "the control uses the held Web Mercator executor");
                let metric = || transform.source_metric();
                let context =
                    super::super::SourceArcContext::new(held.source_domain(), Some(&metric as &_));
                let precision = transform.precision()?;
                let mut accounts =
                    crate::geometry::ExpansionBudget::new("to_space", "current face preparation");
                let view = super::super::spherical_window::SphericalWindowSource::build(
                    Arc::clone(original),
                    &[Bounds::new_raw(-15.0, -70.0, 15.0, 70.0)],
                    input.axes(),
                    &context,
                    precision,
                    &mut accounts,
                )?;
                let mut bank = DerivedBankView::build(Arc::clone(original), |_| {
                    Ok(BankAssembly::disjoint(vec![BankPiece {
                        view: SourceView::Banked(view),
                        bindings: BTreeMap::new(),
                        approach_spans: BTreeSet::new(),
                    }]))
                })?;
                let selected = bank.selected_cells();
                let mut has_structural_wall = false;
                let mut has_original_carrier = false;
                assert_eq!(selected.spans.len(), bank.span_count());
                for (span, &span_selected) in selected.spans.iter().enumerate() {
                    let dart = (span as u32).wrapping_mul(2);
                    let mut has_interval = false;
                    let ancestry = bank.visit_original_native_intervals(dart, |_| {
                        has_interval = true;
                        Ok(())
                    })?;
                    let faces = [dart, dart ^ 1]
                        .map(|side| bank.original_native_face(bank.left_face(side)));
                    if !span_selected
                        && bank.source_intervals(dart)?.is_empty()
                        && matches!(ancestry, super::super::source_location::OriginalSampleProjection::Complete)
                        && !has_interval && faces[0].is_some() && faces[0] == faces[1]
                    {
                        has_structural_wall = true;
                    }
                    has_original_carrier |= has_interval;
                }
                assert!(has_structural_wall, "the current source actually contains same-face computational walls");
                assert!(has_original_carrier, "semantic carrier and field ancestry remains independently present");
                if cut_branch {
                    let current: SourceView<_> = SourceView::Banked(bank);
                    let CurrentInputRestriction::Replace(replacement) =
                        current.current_input_restriction(&[window])?.unwrap()
                    else { panic!("a native guard must restrict the existing branching source sector"); };
                    bank = replacement.build(current)?;
                    assert!((0..bank.node_count()).any(|node| {
                        let node = node as u32;
                        let point = bank.site_sampler(node).sample_xy().unwrap();
                        let darts = bank.incident_darts(node).collect::<Vec<_>>();
                        point.x == 0.0 && point.y > 4.0 && point.y < 6.0 && darts.len() >= 4
                            && darts.iter().filter(|&&dart| bank.is_axis_guard(dart)).count() == 2
                    }), "the actual old native branch receives the two declared literal guard departures");
                }
                let lower = held
                    .observe_source_execution(crate::geometry::Point::new_raw_xy(
                        window.minx(), window.miny(),
                    ))?
                    .into_outcome()?;
                let upper = held
                    .observe_source_execution(crate::geometry::Point::new_raw_xy(
                        window.maxx(), window.maxy(),
                    ))?
                    .into_outcome()?;
                let requested = RequestedImage::Bounded(vec![Bounds::new_raw(
                    lower.x, lower.y, upper.x, upper.y,
                )].into_boxed_slice());
                let selection = bank.selected_cells();
                let seed = RegionSourceSeed::from_banks(
                    bank,
                    RequestedAdmission::Deferred(
                        super::super::admission::SourceObligations::Inspect {
                            support: Vec::new(),
                            selection,
                        },
                    ),
                    input.axes(),
                    held,
                    &requested,
                    FieldDemand::NodeAttributes,
                )?;
                let plan = super::super::source_preparation::prepare_source::<
                    _,
                    super::super::source_preparation::NativePreparation<'_, '_>,
                >(seed, &context, precision, &mut accounts)?.proposal;
                assert!(std::ptr::eq(
                    plan.assignment.complex.source_catalog(),
                    original.source_catalog(),
                ));
                let ArealLayout::Boundaries(walks) = &plan.assignment.layout.areal
                else { panic!("a finite selected current polygon retains actual boundary walks"); };
                assert!(!walks.is_empty());
                let inverse_rounding_noise = 1e-9;
                    if window.minx() < 0.0 {
                        assert!((0..plan.assignment.complex.node_count()).any(|node| {
                            let node = node as u32;
                            let point = plan.assignment.complex.site_sampler(node).sample_xy().unwrap();
                            point.x.abs() < inverse_rounding_noise && point.y > 4.0 && point.y < 6.0
                                && plan.assignment.complex.incident_darts(node).count() >= 4
                        }), "restriction must retain the actual interior branching native fan");
                    }
                let mut limits = [f64::INFINITY, f64::INFINITY, f64::NEG_INFINITY, f64::NEG_INFINITY];
                let mut native_field_inputs = 0_usize;
                for node in walks.iter().flat_map(|(_, walk)| walk.nodes(&plan.assignment.complex)) {
                    let point = plan.assignment.complex.site_sampler(node).sample_xy()?;
                    let rows = plan.assignment.complex.request_nodes(&[node], input.axes())?;
                    plan.assignment.complex.visit_node_field_sources(node, &rows[0].requests, |_, actual| {
                        assert!((actual.x - point.x).abs() < inverse_rounding_noise);
                        assert!((actual.y - point.y).abs() < inverse_rounding_noise,
                            "a new native contact must project its independent original field clock");
                        native_field_inputs = native_field_inputs.wrapping_add(1);
                        Ok(())
                    })?;
                    assert!(
                        point.x >= selected_limits[0] - inverse_rounding_noise
                            && point.x <= selected_limits[2] + inverse_rounding_noise,
                        "native preparation must consume the smaller current source"
                    );
                    assert!(
                        point.y >= selected_limits[1] - inverse_rounding_noise
                            && point.y <= selected_limits[3] + inverse_rounding_noise,
                        "off-window original polygon support cannot enter the prepared image"
                    );
                    limits[0] = limits[0].min(point.x);
                    limits[1] = limits[1].min(point.y);
                    limits[2] = limits[2].max(point.x);
                    limits[3] = limits[3].max(point.y);
                }
                for (actual, expected) in limits.into_iter().zip(selected_limits) {
                    assert!((actual - expected).abs() < inverse_rounding_noise,
                        "restriction retains the actual requested selected region, not an empty subset");
                }
                if window.minx() > 0.0 {
                    assert!(native_field_inputs > 0,
                        "the east-carrier case must retain genuine original Z/M inputs");
                        let mut native_pieces = 0_usize;
                        let selected = plan.assignment.complex.closed_geometry_selection()?;
                        assert_eq!(selected.spans.len(), plan.assignment.complex.span_count());
                        for (span, &span_selected) in selected.spans.iter().enumerate() {
                            if !span_selected { continue; }
                            let dart = (span as u32).wrapping_mul(2);
                            if plan.assignment.complex.is_axis_guard(dart) { continue; }
                            let cover = plan.assignment.complex.native_span_coordinate_cover(dart)?
                                .expect("a surviving native interval lends its actual complete cover");
                            // A shrinking native-ray cap is conservative beyond
                            // the literal window, but cannot restore the whole
                            // retired original carrier.
                            assert!(cover.miny() > -60.0 && cover.maxy() < 60.0,
                                "current native covers cannot revert to the original -60/60 carrier");
                            for fraction in [0.25, 0.5, 0.75] {
                                let station = super::super::source_location::SourceSampleParameter::numerical(
                                    ExactRational::from_f64(fraction),
                                );
                                let point = plan.assignment.complex.parameter_sampler(
                                    span, SpanSampling::Native, &station,
                                ).sample_xy()?;
                                assert!(cover.minx() <= point.x && point.x <= cover.maxx());
                                assert!(cover.miny() <= point.y && point.y <= cover.maxy());
                            }
                            native_pieces = native_pieces.wrapping_add(1);
                        }
                        assert!(native_pieces > 0, "the source-owned east carrier must really survive");
                }
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn displaced_paired_cartesian_inputs_restrict_with_one_common_source_schedule() {
        let space = Space::planar(Frame::None);
        let transform = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let shape = crate::io::parse_wkt("POLYGON((-1 -1,1 -1,1 1,-1 1,-1 -1))").unwrap();
        let retained = transform.retain_source(&shape).unwrap();
        let CanonicalRegion::Planar(original) = retained.original().unwrap() else {
            unreachable!()
        };
        let shifts = [-(2_f64.powi(-32)), 2_f64.powi(-30)];
        let bank = DerivedBankView::build(Arc::clone(original), |source| {
            let mut pieces = Vec::new();
            for (index, bounds) in [
                Bounds::new_raw(-1.0, -1.0, 0.0, 1.0),
                Bounds::new_raw(0.0, -1.0, 1.0, 1.0),
            ]
            .into_iter()
            .enumerate()
            {
                pieces.push(BankPiece::restrict(
                    source,
                    bounds,
                    &original.conversion_selection(),
                    |_, view| {
                        let mut bindings = BankPieceBindings::default();
                        for node in 0..view.node_count() {
                            let node = node as u32;
                            let logical = view.source_exact_site(node)?;
                            if !logical[0].is_zero() {
                                continue;
                            }
                            let actual =
                                [ExactRational::from_f64(shifts[index]), logical[1].clone()];
                            let (lower, upper) = if index == 0 {
                                (actual.clone(), logical)
                            } else {
                                (logical, actual.clone())
                            };
                            bindings.sites.insert(
                                node,
                                BankSite::Guard(GuardSiteSample::at(
                                    actual,
                                    Some(SourcePositionBounds { lower, upper }),
                                )),
                            );
                        }
                        for span in 0..view.span_count() {
                            let nodes = view.span_nodes(span);
                            if nodes
                                .into_iter()
                                .all(|node| view.source_exact_site(node).unwrap()[0].is_zero())
                            {
                                bindings.approach_spans.insert(span);
                            }
                        }
                        Ok(bindings)
                    },
                )?);
            }
            let mut assembly = BankAssembly::disjoint(pieces);
            assert!(assembly.try_identify_interface(
                [0, 1],
                InterfaceAxis::X,
                &ExactRational::zero(),
                [&ExactRational::from_f64(-1.0), &ExactRational::one()],
            )?);
            Ok(assembly)
        })
        .unwrap();
        let current: SourceView<_> = SourceView::Banked(bank);
        assert_eq!(
            current
                .native_point_is_unselected(Point::new_raw_xy(2.0, 0.0))
                .unwrap(),
            Some(true),
            "complete actual displaced covers can prove current-source exclusion"
        );
        assert_eq!(
            current
                .native_point_is_unselected(Point::new_raw_xy(0.0, 0.0))
                .unwrap(),
            None,
            "being inside a cover cannot recover displaced source membership"
        );
        let windows = [Bounds::new_raw(-0.5, -0.25, 0.5, 0.25)];
        let candidate = current
            .current_input_restriction(&windows)
            .unwrap()
            .unwrap();
        assert!(
            matches!(&candidate, CurrentInputRestriction::Replace(_)),
            "a proved displaced affine law must actually restrict a partial bank"
        );
        let current = apply_input_candidate(current, candidate);
        assert!(std::ptr::eq(
            current.source_catalog(),
            original.source_catalog()
        ));
        let SourceView::Banked(bank) = &current else {
            unreachable!()
        };
        let paired = (0..bank.span_count())
            .filter(|&span| bank.cells.span_uses(span).len() == 2)
            .collect::<Vec<_>>();
        assert_eq!(
            paired.len(),
            1,
            "the genuine named interface survives one shared cut schedule"
        );
        let nodes = bank.span_nodes(paired[0]);
        for node in nodes {
            let logical = bank.source_site(node).unwrap();
            assert!(
                logical.y.abs() > 0.25 && logical.y.abs() < 0.251,
                "the collar is source-local, not the width of the old interface"
            );
        }
        let station = super::super::source_location::SourceSampleParameter::numerical(
            ExactRational::from_f64(0.5),
        );
        let sampler = bank.parameter_sampler(paired[0], SpanSampling::Native, &station);
        let mut inputs = Vec::new();
        super::super::sampling::visit_geometry_inputs(&sampler, |point| inputs.push(point.x))
            .unwrap();
        inputs.sort_unstable_by(f64::total_cmp);
        inputs.dedup();
        assert_eq!(
            inputs, shifts,
            "restriction retains each actual one-sided evaluator"
        );
        assert!(
            matches!(
                current
                    .current_input_restriction(&windows)
                    .unwrap()
                    .unwrap(),
                CurrentInputRestriction::Unchanged,
            ),
            "the same conservative source cut must not rebuild the unchanged component"
        );
    }

    #[test]
    fn two_current_restrictions_do_not_restore_discarded_original_support() {
        let space = Space::planar(Frame::None);
        let transform = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let input = crate::io::parse_wkt("LINESTRING(-4 0,4 0)").unwrap();
        let retained = transform.retain_source(&input).unwrap();
        let CanonicalRegion::Planar(original) = retained.original().unwrap() else {
            panic!("one frozen Cartesian original")
        };
        let selection = original.row_selection(0).unwrap();
        let first = DerivedBankView::build(Arc::clone(original), |source| {
            let piece = BankPiece::restrict(
                source,
                Bounds::new_raw(-3.0, -1.0, 0.0, 1.0),
                &selection,
                |_, _| Ok(BankPieceBindings::default()),
            )?;
            Ok(BankAssembly::disjoint(vec![piece]))
        })
        .unwrap();
        let first = first
            .restrict_windows(&[Bounds::new_raw(-2.0, -1.0, 2.0, 1.0)])
            .unwrap();
        let current: SourceView<_> = SourceView::Banked(first);
        let candidate = current
            .current_input_restriction(&[Bounds::new_raw(-4.0, -1.0, 1.0, 1.0)])
            .unwrap()
            .unwrap();
        let SourceView::Banked(second) = apply_input_candidate(current, candidate) else {
            panic!("the unchanged restriction retains its current bank")
        };
        assert!(Arc::ptr_eq(second.source.as_ref(), original));
        let layout = second.selected_layout();
        assert_eq!(layout.lines.len(), 1);
        let mut xs = layout.lines[0]
            .nodes(&second)
            .map(|node| second.source_site(node).unwrap().x)
            .collect::<Vec<_>>();
        xs.sort_unstable_by(f64::total_cmp);
        assert_eq!(xs, [-2.0, 0.0], "neither old discarded end may return");
        let original_points = second
            .request_nodes(
                &layout.lines[0].nodes(&second).collect::<Vec<_>>(),
                CoordinateAxes::XY,
            )
            .unwrap();
        for row in original_points {
            assert!(!row.requests.is_empty());
            assert!(row.requests.iter().all(|request| {
                let parameter = request.parameter().round().unwrap();
                (0.25..=0.5).contains(&parameter)
            }));
        }
        let empty = second
            .restrict_windows(&[Bounds::new_raw(1.0, -1.0, 3.0, 1.0)])
            .unwrap();
        let still_empty = empty
            .restrict_windows(&[Bounds::new_raw(-4.0, -1.0, 4.0, 1.0)])
            .unwrap();
        let layout = still_empty.selected_layout();
        assert!(matches!(layout.areal, ArealLayout::Empty));
        assert!(layout.lines.is_empty());
        assert!(
            layout.points.is_empty(),
            "a later wider request cannot restore an empty current bank"
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native Chart construction")]
    fn current_chart_restriction_preserves_its_native_frame_and_original_authority() {
        let frame = crate::geographic::GeographicFrame::crs84();
        let original = crate::geometry::OriginalSource::build_rows(
            crate::geometry::TopologyDomain::Chart(frame),
            &[crate::io::parse_wkt("LINESTRING(0 0,30 0)").unwrap()],
            &mut crate::geometry::ExpansionBudget::for_input(
                "Chart restriction",
                "original records",
            ),
        )
        .unwrap();
        let crate::geometry::OriginalSource::Chart(native) = &original else {
            unreachable!()
        };
        let chart = Arc::new(SelectedChartCut::open_complete_chart(Arc::clone(native)).unwrap());
        let selection = chart.row_selection(0).unwrap();
        let first = DerivedBankView::build(chart, |source| {
            Ok(BankAssembly::disjoint(vec![BankPiece::restrict(
                source,
                Bounds::new_raw(0.0, -1.0, 20.0, 1.0),
                &selection,
                |_, _| Ok(BankPieceBindings::default()),
            )?]))
        })
        .unwrap();
        let current = first
            .restrict_windows(&[Bounds::new_raw(5.0, -1.0, 25.0, 1.0)])
            .unwrap()
            .restrict_windows(&[Bounds::new_raw(0.0, -1.0, 25.0, 1.0)])
            .unwrap();
        assert!(std::ptr::eq(current.source.original(), native.as_ref()));
        assert!(
            matches!(current.source_catalog().domain,crate::geometry::TopologyDomain::Chart(actual) if actual==frame)
        );
        let layout = current.selected_layout();
        assert_eq!(layout.lines.len(), 1);
        let mut xs = layout.lines[0]
            .nodes(&current)
            .map(|node| current.source_site(node).unwrap().x)
            .collect::<Vec<_>>();
        xs.sort_unstable_by(f64::total_cmp);
        assert_eq!(xs.first(), Some(&5.0));
        assert_eq!(xs.last(), Some(&20.0));
        assert!(xs.iter().all(|x| (5.0..=20.0).contains(x)));
        let row = selected_layout(&current, &current.row_selection(0).unwrap());
        assert_eq!(row.lines.len(), 1);
    }

    #[test]
    fn current_restriction_retains_nonvisible_original_field_carriers() {
        let space = Space::planar(Frame::None);
        let transform = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let input = crate::io::parse_wkt(
            "POLYGON Z((-2 -2 11,2 -2 11,2 2 11,-2 2 11,-2 -2 11),\
             (-3.5 -0.5 23,-2.5 -0.5 23,-2.5 0.5 23,-3.5 0.5 23,-3.5 -0.5 23))",
        )
        .unwrap();
        let retained = transform.retain_source(&input).unwrap();
        let CanonicalRegion::Planar(original) = retained.original().unwrap() else {
            panic!("the external hole retains fields without occupied support")
        };
        let selection = original.row_selection(0).unwrap();
        let first = DerivedBankView::build(Arc::clone(original), |source| {
            Ok(BankAssembly::disjoint(vec![BankPiece::restrict(
                source,
                Bounds::new_raw(-4.0, -2.0, 0.0, 2.0),
                &selection,
                |_, _| Ok(BankPieceBindings::default()),
            )?]))
        })
        .unwrap();
        let partial = first
            .restrict_windows(&[Bounds::new_raw(-3.25, -1.0, -1.0, 1.0)])
            .unwrap();
        let layout = partial.selected_layout();
        let ArealLayout::Boundaries(walks) = &layout.areal else {
            panic!("the selected shell portion remains two-dimensional")
        };
        assert_eq!(walks.len(), 1);
        assert!(layout.lines.is_empty(), "the external hole is not geometry");
        for (_, walk) in walks {
            assert!(walk.nodes(&partial).all(|node| {
                let x = partial.source_site(node).unwrap().x;
                (-2.0..=-1.0).contains(&x)
            }));
        }
        let mut field_uses = 0;
        for span in 0..partial.span_count() {
            let nodes = partial.span_nodes(span);
            if !nodes
                .into_iter()
                .all(|node| partial.source_site(node).unwrap().x < -2.0)
            {
                continue;
            }
            if partial
                .source_intervals((span as u32).wrapping_mul(2))
                .unwrap()
                .is_empty()
            {
                continue;
            }
            for node in nodes {
                let requests = partial
                    .request_nodes(&[node], CoordinateAxes::XYZ)
                    .unwrap()
                    .pop()
                    .unwrap();
                partial
                    .visit_node_field_sources(node, &requests.requests, |request, position| {
                        assert!(position.x < -2.0);
                        let mut curve =
                            crate::geometry::SourceCurve::<crate::crs::GeodesicMetric>::from_root(
                                partial
                                    .source_catalog()
                                    .source_root(request.root())
                                    .unwrap(),
                                None,
                            )
                            .unwrap();
                        assert_eq!(
                            curve
                                .sample_ordinates(request.parameter().round().unwrap())
                                .unwrap()
                                .0
                                .0,
                            Some(23.0)
                        );
                        field_uses += 1;
                        Ok(())
                    })
                    .unwrap();
            }
        }
        assert!(
            field_uses > 0,
            "independent active field inputs survive the partial bank"
        );
    }

    #[test]
    fn current_guard_closure_survives_line_and_point_restriction_without_fields() {
        let space = Space::planar(Frame::None);
        let transform = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let input =
            crate::io::parse_wkt("POLYGON Z((-3 -3 11,3 -3 11,3 3 11,-3 3 11,-3 -3 11))").unwrap();
        let retained = transform.retain_source(&input).unwrap();
        let CanonicalRegion::Planar(original) = retained.original().unwrap() else {
            unreachable!()
        };
        let selection = original.row_selection(0).unwrap();
        let first = DerivedBankView::build(Arc::clone(original), |source| {
            Ok(BankAssembly::disjoint(vec![BankPiece::restrict(
                source,
                Bounds::new_raw(-2.0, -2.0, 2.0, 2.0),
                &selection,
                |_, _| Ok(BankPieceBindings::default()),
            )?]))
        })
        .unwrap();
        let line = first
            .restrict_windows(&[Bounds::new_raw(0.0, -0.5, 0.0, 0.5)])
            .unwrap();
        assert!(matches!(line.selected_layout().areal, ArealLayout::Empty));
        assert_eq!(line.selected_layout().lines.len(), 1);
        assert_eq!(
            selected_layout(&line, &line.row_selection(0).unwrap())
                .lines
                .len(),
            1
        );
        for span in 0..line.span_count() {
            assert!(
                line.source_intervals((span as u32).wrapping_mul(2))
                    .unwrap()
                    .is_empty()
            );
        }
        let line = line
            .restrict_windows(&[Bounds::new_raw(0.0, -0.25, 0.0, 0.25)])
            .unwrap();
        assert_eq!(
            selected_layout(&line, &line.row_selection(0).unwrap())
                .lines
                .len(),
            1
        );
        let point = line
            .restrict_windows(&[Bounds::new_raw(0.0, 0.0, 0.0, 0.0)])
            .unwrap();
        let layout = point.selected_layout();
        assert!(layout.lines.is_empty());
        assert_eq!(layout.points.len(), 1);
        assert_eq!(
            selected_layout(&point, &point.row_selection(0).unwrap())
                .points
                .len(),
            1
        );
        let node = layout.points[0];
        assert_eq!(
            point.source_site(node).unwrap(),
            Point::new_raw_xy(0.0, 0.0)
        );
        let polygon = selected_layout(&point, &point.polygon_selection(0).unwrap());
        assert_eq!(
            polygon.points,
            [node],
            "the original polygon owns its collapsed guard closure"
        );
        assert!(
            source_position_bounds(&point.site_sampler(node))
                .unwrap()
                .is_some()
        );
        assert!(
            point.request_nodes(&[node], CoordinateAxes::XYZ).unwrap()[0]
                .requests
                .is_empty()
        );
    }

    #[test]
    fn current_restriction_preserves_jump_ports_and_each_one_sided_field_binding() {
        let (original, first) = opposite_original_banks();
        let partial = first
            .restrict_windows(&[Bounds::new_raw(-0.75, -0.5, 0.75, 0.5)])
            .unwrap();
        assert!(Arc::ptr_eq(partial.source.as_ref(), &original));
        assert_eq!(partial.selected_layout().lines.len(), 2);
        let cut_nodes = (0..partial.node_count())
            .filter(|&node| {
                partial.source_site(node as u32).unwrap() == Point::new_raw_xy(0.0, 0.0)
            })
            .collect::<Vec<_>>();
        assert_eq!(
            cut_nodes.len(),
            2,
            "shared original IDs do not identify a jump"
        );
        let mut samples = Vec::new();
        for node in cut_nodes {
            let sampler = partial.site_sampler(node as u32);
            assert!(sampler.positioning().is_one_sided());
            let x = sampler.sample_xy().unwrap().x;
            samples.push(x);
            let request = partial
                .request_nodes(&[node as u32], CoordinateAxes::XYZ)
                .unwrap()
                .pop()
                .unwrap();
            assert_eq!(request.requests.len(), 2);
            for request in request.requests {
                assert_eq!(
                    partial
                        .original_endpoints(node as u32, request.root())
                        .unwrap(),
                    [false; 2]
                );
                let mut curve =
                    crate::geometry::SourceCurve::<crate::crs::GeodesicMetric>::from_root(
                        partial
                            .source_catalog()
                            .source_root(request.root())
                            .unwrap(),
                        None,
                    )
                    .unwrap();
                let parameter = request.parameter().round().unwrap();
                assert_eq!(curve.sample_xy(parameter).unwrap().x, x);
                let expected = match (partial.source_catalog().source_row(request.root()), x < 0.0)
                {
                    (0, true) => 17.5,
                    (0, false) => 22.5,
                    (1, true) => 226.0,
                    (1, false) => 176.0,
                    _ => unreachable!(),
                };
                assert_eq!(
                    curve.sample_ordinates(parameter).unwrap().0.0,
                    Some(expected)
                );
            }
        }
        samples.sort_unstable_by(f64::total_cmp);
        assert_eq!(samples, [-0.25, 0.25]);
    }

    #[test]
    fn native_face_ancestry_distinguishes_unoccupied_holes_and_generated_exteriors() {
        use crate::geometry::{ExpansionBudget, OriginalSource, TopologyDomain};

        let shape = crate::io::parse_wkt(
            "POLYGON((0 0,10 0,10 10,0 10,0 0),\
             (1 1,3 1,3 3,1 3,1 1),(6 1,8 1,8 3,6 3,6 1))",
        )
        .unwrap();
        let original = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[shape],
            &mut ExpansionBudget::new("to_space", "original host faces"),
        )
        .unwrap();
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        // Name the two ORIGINAL hole faces from their known native walls, not
        // from a current-window number or their equal unoccupied status.
        let hole_face = |west: f64, east: f64| {
            (0..source.span_count())
                .find_map(|span| {
                    let ends = source.span_nodes(span).map(|node| source.node(node));
                    let wanted = [[west, 1.0], [east, 1.0]];
                    let actual = ends.map(|point| [point.x, point.y]);
                    if actual != wanted && actual != [wanted[1], wanted[0]] {
                        return None;
                    }
                    let dart = (span as u32).wrapping_mul(2);
                    [source.left_face(dart), source.left_face(dart ^ 1)]
                        .into_iter()
                        .find(|&face| !source.face_selected(face))
                })
                .expect("each hole retains its original bottom wall")
        };
        let left = hole_face(1.0, 3.0);
        let right = hole_face(6.0, 8.0);
        assert_ne!(left, right);
        assert_ne!(left, 0);
        assert_ne!(right, 0);
        let native: SourceView<_> = SourceView::Native(Arc::clone(source));
        assert_eq!(native.original_native_face(0), Some(0));

        let windows = [
            Bounds::new_raw(1.25, 1.25, 2.75, 2.75),
            Bounds::new_raw(6.25, 1.25, 7.75, 2.75),
            Bounds::new_raw(-3.0, -3.0, -2.0, -2.0),
        ];
        let expected = [left, right, 0];
        let selection = source.conversion_selection();
        let banks = DerivedBankView::build(Arc::clone(source), |owner| {
            let mut pieces = Vec::new();
            for (bounds, expected) in windows.into_iter().zip(expected) {
                let piece = BankPiece::restrict(owner, bounds, &selection, |_, _| {
                    Ok(BankPieceBindings::default())
                })?;
                assert_eq!(piece.view.original_native_face(0), None);
                assert!(piece.view.face_count() > 1);
                for face in 1..piece.view.face_count() {
                    assert_eq!(piece.view.original_native_face(face as u32), Some(expected));
                    assert!(!piece.view.selected_face(face as u32));
                }
                pieces.push(piece);
            }
            Ok(BankAssembly::disjoint(pieces))
        })
        .unwrap();
        let assert_banks = |banks: &DerivedBankView<_>| {
            assert_eq!(banks.original_native_face(0), None);
            for (part, expected) in banks.pieces.iter().zip(expected) {
                for face in 1..part.piece.view.face_count() {
                    let face = (face as u32).wrapping_add(part.offset.face);
                    assert_eq!(banks.original_native_face(face), Some(expected));
                }
            }
            assert!(std::ptr::eq(banks.source_catalog(), original.catalog()));
        };
        assert_banks(&banks);
        // Reattachment of source-only replacement data preserves original
        // ancestry, while every current bank face remains invocation-local.
        let owner = Arc::clone(&banks.source);
        let rebuilt = banks.into_drawing().with_source(owner);
        assert_banks(&rebuilt);
        let current: SourceView<_> = SourceView::Banked(rebuilt);
        let envelopes = current.current_bank_envelopes().unwrap().unwrap();
        assert_eq!(envelopes.len(), windows.len());
        for (envelope, expected) in envelopes.into_iter().zip(windows) {
            let SourceEnvelope::Coordinates(actual) = envelope else {
                panic!("the current straight restriction has a complete finite guard cover");
            };
            assert_eq!(
                [actual.minx(), actual.miny(), actual.maxx(), actual.maxy()],
                [
                    expected.minx(),
                    expected.miny(),
                    expected.maxx(),
                    expected.maxy()
                ],
                "retain each current hole/exterior guard, not the old original polygon cover",
            );
        }

        // A second restriction must compose through its immediate parent's
        // namespace rather than returning that parent's local bounded face.
        let nested_index = usize::from(left == 1);
        let first = WindowSource::build_windows(
            Arc::clone(source),
            &windows[nested_index..=nested_index],
            &selection,
        )
        .unwrap();
        let first = Arc::new(first);
        let inset = if nested_index == 0 {
            Bounds::new_raw(1.5, 1.5, 2.5, 2.5)
        } else {
            Bounds::new_raw(6.5, 1.5, 7.5, 2.5)
        };
        let nested =
            WindowSource::build_windows(Arc::clone(&first), &[inset], first.selection()).unwrap();
        assert_eq!(nested.original_native_face(0), None);
        assert!(nested.face_count() > 1);
        for face in 1..nested.face_count() {
            assert_eq!(
                nested.original_native_face(face as u32),
                Some(expected[nested_index])
            );
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn native_ray_and_root_angular_stations_normalize_without_fraction_copying() {
        use super::super::source_location::OriginalGeometryLocation;
        use crate::geometry::{ExpansionBudget, OriginalSource, TopologyDomain};

        let shape = crate::io::parse_wkt("LINESTRING(0 0,30 0)").unwrap();
        let original = OriginalSource::build_rows(
            TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84()),
            &[shape],
            &mut ExpansionBudget::new("to_space", "mixed original geometry control"),
        )
        .unwrap();
        let OriginalSource::Spherical(source) = &original else {
            panic!("the original equatorial arc retains its native sphere construction");
        };
        let span = (0..source.span_count())
            .find(|&span| {
                source
                    .source_intervals((span as u32).wrapping_mul(2))
                    .unwrap()
                    .iter()
                    .any(|(root, _)| *root == RootId::from_index(0))
            })
            .expect("the original arc owns a native ray carrier");
        let third = ExactRational::one()
            .try_quotient(&ExactRational::from_f64(3.0))
            .unwrap();
        let ray = OriginalGeometryLocation::NativeSpan {
            span,
            parameter: third.clone(),
        };
        let angular = OriginalGeometryLocation::Root {
            root: RootId::from_index(0),
            parameter: third,
        };
        let view: SourceView<_> = SourceView::Native(Arc::clone(source));
        let ray_point = view.original_geometry(&ray).unwrap();
        let angular_point = view.original_geometry(&angular).unwrap();
        assert!((angular_point[0].round().unwrap() - 10.0).abs() < 1e-12);
        assert!(
            (ray_point[0].round().unwrap() - angular_point[0].round().unwrap()).abs() > 0.01,
            "normalized ray weights are not angular original-root progress",
        );
        assert!(ray_point[1].is_zero());
        assert!(angular_point[1].is_zero());
        let preparation =
            super::super::source_location::OriginalGeometryPreparation::new(&view, &original);
        super::super::source_location::PROJECTION_WORK.set(ProjectionWork::default());
        for sampling in [
            SpanSampling::Native,
            SpanSampling::Original(RootId::from_index(0)),
        ] {
            for (location, expected) in [(&ray, &ray_point), (&angular, &angular_point)] {
                let meridian =
                    super::super::source_placement::root_location(&preparation, location).unwrap();
                let super::super::source_placement::PlacementProjection::Placed(parameter) =
                    super::super::source_placement::place(
                        &view,
                        (span as u32) * 2,
                        sampling,
                        location,
                        meridian.as_ref(),
                    )
                    .unwrap()
                else {
                    panic!("the ordinary source location normalizes")
                };
                let actual = view
                    .parameter_sampler(span, sampling, &parameter)
                    .sample_exact_xy()
                    .unwrap();
                for axis in 0..2 {
                    assert!(
                        (actual[axis].round().unwrap() - expected[axis].round().unwrap()).abs()
                            < 1e-12
                    );
                }
            }
        }
        assert_eq!(
            super::super::source_location::PROJECTION_WORK
                .get()
                .root_preparations,
            1,
            "the same current domain prepares its actual spherical Root contributors once"
        );
        let work = super::super::source_location::PROJECTION_WORK.get();
        assert_eq!(work.selections, 1);
        assert_eq!(work.ancestries, 1);
        assert!(
            work.candidates > 0,
            "spherical Root preparation must exercise actual native uses"
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn native_pole_field_uses_keep_each_original_literal_and_projected_provenance() {
        use crate::geometry::ordinates::{RequestProvenance, SourceParameterUncertainty};
        use crate::geometry::{ExpansionBudget, TopologyDomain};

        let shape = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION Z(\
             LINESTRING(0 80 11,0 90 12),\
             LINESTRING(90 90 23,90 80 24),\
             POINT(45 90 35))",
        )
        .unwrap();
        let CanonicalRegion::Spherical(source) = CanonicalRegion::build_rows(
            TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84()),
            &[shape],
            &mut ExpansionBudget::new("to_space", "native field source control"),
        )
        .unwrap() else {
            panic!("the control retains one actual native spherical source");
        };
        let view: SourceView<_> = SourceView::Native(source);
        assert_eq!(view.source_catalog().edge_count(), 2);
        let first = RootId::from_index(0);
        let second = RootId::from_index(1);
        let point = RootId::from_index(2);
        let nodes = (0..view.node_count())
            .map(|node| node as u32)
            .collect::<Vec<_>>();
        let rows = view.request_nodes(&nodes, CoordinateAxes::XYZ).unwrap();
        let (node, requests) = nodes
            .into_iter()
            .zip(rows)
            .find(|(node, _)| {
                view.original_endpoints(*node, first).unwrap()[1]
                    && view.original_endpoints(*node, second).unwrap()[0]
            })
            .expect("both meridian originals share one native pole");
        let mut locations = Vec::new();
        view.visit_node_field_sources(node, &requests.requests, |request, position| {
            locations.push((request.root(), request.parameter().clone(), position));
            Ok(())
        })
        .unwrap();
        for (root, parameter, longitude) in [
            (first, ExactRational::one(), 0.0),
            (second, ExactRational::zero(), 90.0),
            (point, ExactRational::zero(), 45.0),
        ] {
            assert!(
                locations.iter().any(|(actual_root, actual_parameter, xy)| {
                    *actual_root == root
                        && *actual_parameter == parameter
                        && xy.to_xy() == Point::new_raw_xy(longitude, 90.0).to_xy()
                }),
                "root {root:?} retains its own original longitude at the shared pole",
            );
        }
        assert_eq!(
            view.retained_endpoint_source(node, second, false)
                .unwrap()
                .map(Point::to_xy),
            Some(Point::new_raw_xy(90.0, 90.0).to_xy()),
        );
        assert!(
            view.retained_endpoint_source(node, first, false)
                .unwrap()
                .is_none(),
            "the opposite endpoint at latitude 80 is not eligible at this node",
        );
        let native = view.site_sampler(node).sample_exact_xy().unwrap();
        let (root, parameter, original_longitude) = if native[0].is_zero() {
            (second, ExactRational::zero(), 90.0)
        } else {
            (first, ExactRational::one(), 0.0)
        };
        assert_ne!(native[0], ExactRational::from_f64(original_longitude));
        let projected = RootRequest::projected_with_work(
            root,
            parameter,
            SourceParameterUncertainty::Unqualified,
            &mut crate::work::Unmetered,
        )
        .unwrap();
        assert_eq!(
            projected.provenance(),
            RequestProvenance::Projected(SourceParameterUncertainty::Unqualified),
        );
        let mut projected_locations = Vec::new();
        view.visit_node_field_sources(node, &[projected], |_, position| {
            projected_locations.push(position);
            Ok(())
        })
        .unwrap();
        assert_eq!(
            projected_locations,
            [Point::new_raw_xy(
                native[0].round().unwrap(),
                native[1].round().unwrap()
            )],
            "numerical zero/one keeps the issued sample, not a stored-endpoint receipt",
        );
    }

    #[test]
    fn shared_point_fields_retain_each_original_executable_zero_spelling() {
        use crate::geometry::{ExpansionBudget, OriginalSource};

        let original = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[crate::io::parse_wkt("MULTIPOINT Z((-0 0 11),(0 -0 29))").unwrap()],
            &mut ExpansionBudget::for_input("field inputs", "original records"),
        )
        .unwrap();
        let OriginalSource::Planar(source) = original else {
            unreachable!()
        };
        let nodes = (0..source.node_count())
            .map(|node| u32::try_from(node).unwrap())
            .collect::<Vec<_>>();
        let rows = source.request_nodes(&nodes, CoordinateAxes::XYZ).unwrap();
        let (node, row) = nodes
            .into_iter()
            .zip(rows)
            .find(|(_, row)| row.requests.len() == 2)
            .expect("coincident stored points share geometry and retain both original records");
        let mut seen = 0;
        source
            .visit_node_field_sources(node, &row.requests, |request, point| {
                let expected = if request.root() == RootId::try_from(0_usize).unwrap() {
                    [-0.0_f64, 0.0_f64]
                } else {
                    [0.0_f64, -0.0_f64]
                };
                assert_eq!(
                    [point.x.to_bits(), point.y.to_bits()],
                    expected.map(f64::to_bits)
                );
                seen += 1;
                Ok(())
            })
            .unwrap();
        assert_eq!(seen, 2);
    }

    #[test]
    fn sewn_bank_samples_retain_actual_sides_and_native_longitude_sheets() {
        use crate::geometry::{ExpansionBudget, TopologyDomain};

        let frame = crate::geographic::GeographicFrame::crs84();
        let input = crate::io::parse_wkt("LINESTRING Z(-1 0 11,1 0 23)").unwrap();
        let CanonicalRegion::Chart(original) = CanonicalRegion::build_rows(
            TopologyDomain::Chart(frame),
            &[input],
            &mut ExpansionBudget::for_input("angular node bounds", "original records"),
        )
        .unwrap() else {
            panic!("a literal Chart line retains its exact native source");
        };
        let original = Arc::new(SelectedChartCut::open_complete_chart(original).unwrap());
        for missing_second in [false, true] {
            let bank = DerivedBankView::build(Arc::clone(&original), |source| {
                let mut pieces = Vec::new();
                let mut contacts = Vec::new();
                for (piece, (bounds, longitude)) in [
                    (Bounds::new_raw(-1.0, -1.0, 0.0, 1.0), 0.0),
                    (Bounds::new_raw(0.0, -1.0, 1.0, 1.0), 360.0),
                ]
                .into_iter()
                .enumerate()
                {
                    let part = BankPiece::restrict(
                        source,
                        bounds,
                        &original.row_selection(0)?,
                        |_, view| {
                            let node = (0..view.node_count())
                                .find(|&node| {
                                    view.source_exact_site(node as u32).unwrap()
                                        == [ExactRational::zero(), ExactRational::zero()]
                                })
                                .unwrap() as u32;
                            contacts.push(BankNode { piece, node });
                            let position = [longitude, 0.0].map(ExactRational::from_f64);
                            Ok(BankPieceBindings {
                                sites: BTreeMap::from([(
                                    node,
                                    BankSite::Guard(GuardSiteSample::at(
                                        position.clone(),
                                        (!(missing_second && piece == 1)).then(|| {
                                            SourcePositionBounds {
                                                lower: position.clone(),
                                                upper: position,
                                            }
                                        }),
                                    )),
                                )]),
                                approach_spans: BTreeSet::new(),
                            })
                        },
                    )?;
                    pieces.push(part);
                }
                // The producer names the genuine common cut. Its two native
                // longitude sheets differ by exactly the frame's full period.
                Ok(BankAssembly {
                    pieces,
                    nodes: vec![[contacts[0], contacts[1]]],
                    spans: Vec::new(),
                    collapsed: Vec::new(),
                })
            })
            .unwrap();
            let node = (0..bank.node_count())
                .find(|&node| bank.node_origins(node as u32).len() == 2)
                .unwrap() as u32;
            let counts = (bank.node_count(), bank.span_count());
            let mut observations = Vec::new();
            let mut bounds_by_use = Vec::new();
            assert!(
                bank.site_sampler(node)
                    .visit_geometry_uses(&mut |leaf| {
                        observations.push((
                            leaf.geometry_use_identity().observation_key(),
                            leaf.sample_exact_xy().unwrap(),
                        ));
                        bounds_by_use.push((
                            leaf.geometry_use_identity().observation_key(),
                            source_position_bounds(leaf).unwrap(),
                        ));
                        std::ops::ControlFlow::Continue(())
                    })
                    .unwrap()
                    .is_continue()
            );
            assert_eq!(observations.len(), 2);
            assert_ne!(observations[0].0, observations[1].0);
            assert_eq!(bounds_by_use.len(), observations.len());
            for ((identity, bounds), (observed_identity, position)) in
                bounds_by_use.iter().zip(&observations)
            {
                assert_eq!(identity, observed_identity, "canonical observation order");
                if missing_second && position[0] == ExactRational::from_f64(360.0) {
                    assert!(
                        bounds.is_none(),
                        "an unbounded leaf remains explicitly present"
                    );
                    continue;
                }
                let bounds = bounds
                    .as_ref()
                    .expect("this actual leaf supplies positioning");
                for axis in 0..2 {
                    assert!(bounds.lower[axis].try_cmp(&position[axis]).unwrap().is_le());
                    assert!(bounds.upper[axis].try_cmp(&position[axis]).unwrap().is_ge());
                    assert!(
                        bounds.upper[axis]
                            .try_subtract(&bounds.lower[axis])
                            .unwrap()
                            .round()
                            .unwrap()
                            < 1e-6,
                        "a local anchor cover must not inherit the other 360-degree sheet",
                    );
                }
            }
            let sampler = bank.site_sampler(node);
            let stop = super::super::sampling::try_visit_geometry_uses(&sampler, |leaf| {
                Ok(std::ops::ControlFlow::Break(
                    leaf.geometry_use_identity().observation_key(),
                ))
            });
            assert_eq!(
                stop.unwrap(),
                std::ops::ControlFlow::Break(observations[0].0)
            );

            let mut visited = Vec::new();
            let failure = super::super::sampling::try_for_each_geometry_use(&sampler, |leaf| {
                visited.push(leaf.geometry_use_identity().observation_key());
                Err(crate::geometry::GeometryErrorKind::message(
                    "leaf callback failed",
                ))
            });
            assert!(
                failure
                    .unwrap_err()
                    .to_string()
                    .contains("leaf callback failed")
            );
            assert_eq!(visited, [observations[0].0]);
            assert_eq!((bank.node_count(), bank.span_count()), counts);
        }
    }

    fn opposite_original_banks() -> (
        super::super::PlanarSource,
        DerivedBankView<super::super::PlanarSource>,
    ) {
        let space = Space::planar(Frame::None);
        let transform = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let input = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION Z(\
             LINESTRING(-1 0 10,1 0 30),\
             LINESTRING(1 0 101,-1 0 301))",
        )
        .unwrap();
        let retained = transform.retain_source(&input).unwrap();
        let CanonicalRegion::Planar(original) = retained.original().unwrap() else {
            panic!("the original Cartesian source is frozen once");
        };
        let original = Arc::clone(original);
        let selection = original.row_selection(0).unwrap();
        let view = DerivedBankView::build(Arc::clone(&original), |source| {
            let mut parts = Vec::new();
            for (bounds, approach) in [
                (Bounds::new_raw(-1.0, -1.0, 0.0, 1.0), 0.375),
                (Bounds::new_raw(0.0, -1.0, 1.0, 1.0), 0.625),
            ] {
                parts.push(BankPiece::restrict(
                    source,
                    bounds,
                    &selection,
                    |original, piece| {
                        let mut bindings = BTreeMap::new();
                        let nodes = original.span_nodes(0);
                        let dart = u32::from(original.source_site(nodes[0])?.x > 0.0);
                        let parameter = ExactRational::from_f64(approach);
                        for node in 0..piece.node_count() {
                            let point = piece.source_site(node as u32)?;
                            if point.x != 0.0 || point.y != 0.0 {
                                continue;
                            }
                            let binding =
                                BankSiteBinding::on_planar_carrier(original, SourceBankSample {
                                    dart,
                                    cut: ExactRational::from_f64(0.5),
                                    parameter: parameter.clone(),
                                    bracket: [parameter.clone(), ExactRational::from_f64(0.5)],
                                })?
                                .expect(
                                    "the actual approach and bracket lie on the straight original",
                                );
                            bindings.insert(node as u32, binding.into());
                        }
                        Ok(BankPieceBindings {
                            sites: bindings,
                            approach_spans: BTreeSet::new(),
                        })
                    },
                )?);
            }
            Ok(BankAssembly::disjoint(parts))
        })
        .unwrap();
        (original, view)
    }

    #[test]
    fn numerical_span_parameters_do_not_borrow_a_one_sided_bank_event() {
        use super::super::source_location::SourceSampleParameter;

        let (_, banked) = opposite_original_banks();
        let view: SourceView<_> = SourceView::Banked(banked);
        let (span, end) = (0..view.span_count())
            .find_map(|span| {
                let nodes = view.span_nodes(span);
                let points = nodes.map(|node| view.source_exact_site(node).unwrap());
                let end = points
                    .iter()
                    .position(|point| point[0].is_zero() && point[1].is_zero())?;
                points[end ^ 1][0]
                    .try_cmp(&ExactRational::zero())
                    .unwrap()
                    .is_lt()
                    .then_some((span, end != 0))
            })
            .expect("the left original interval ends at its logical cut");
        let event = SourceSampleParameter::Event {
            end,
            parameter: ExactRational::from_f64(0.5),
        };
        let numerical = SourceSampleParameter::Parameter(ExactRational::from_f64(0.5));
        let sampling = SpanSampling::Original(RootId::from_index(0));
        let event = view.parameter_sampler(span, sampling, &event);
        let numerical = view.parameter_sampler(span, sampling, &numerical);
        assert_eq!(
            event.sample_exact_xy().unwrap(),
            [-0.25, 0.0].map(ExactRational::from_f64),
        );
        assert_eq!(
            numerical.sample_exact_xy().unwrap(),
            [0.0, 0.0].map(ExactRational::from_f64),
            "the same numerical label does not execute the genuine event recipe",
        );
        assert!(event.positioning().is_one_sided());
        assert!(!numerical.positioning().is_one_sided());
        let SourcePositioning::OneSided(positioning) = event.positioning() else {
            unreachable!("the actual bank event retains its directed uncertainty");
        };
        let bounds = positioning.source_bounds().unwrap().unwrap();
        assert_eq!(bounds.lower, [-0.25, 0.0].map(ExactRational::from_f64));
        assert_eq!(bounds.upper, [0.0, 0.0].map(ExactRational::from_f64));
    }

    #[test]
    fn banked_source_keeps_coincident_cut_nodes_and_original_field_approaches_distinct() {
        let (original, view) = opposite_original_banks();
        assert!(std::ptr::eq(
            original.source_catalog(),
            view.source_catalog(),
        ));
        let layout = view.selected_layout();
        assert_eq!(layout.lines.len(), 2);
        let row_layouts = view.recipient_layouts().unwrap();
        assert_eq!(row_layouts[0].lines.len(), 2);
        assert_eq!(row_layouts[1].lines.len(), 2);
        let mut approaches = Vec::new();
        for node in 0..view.node_count() {
            let sampler = view.site_sampler(node as u32);
            if !sampler.positioning().is_one_sided() {
                continue;
            }
            assert_eq!(view.source_site(node as u32).unwrap().x, 0.0);
            approaches.push(sampler.sample_xy().unwrap().x);
            let request = view
                .request_nodes(&[node as u32], CoordinateAxes::XYZ)
                .unwrap()
                .pop()
                .unwrap();
            assert_eq!(request.requests.len(), 2);
            let xy = view
                .request_nodes(&[node as u32], CoordinateAxes::XY)
                .unwrap()
                .pop()
                .unwrap();
            assert_eq!(
                xy.requests
                    .iter()
                    .map(|request| (request.root(), request.parameter()))
                    .collect::<Vec<_>>(),
                request
                    .requests
                    .iter()
                    .map(|request| (request.root(), request.parameter()))
                    .collect::<Vec<_>>(),
                "XY curves retain original traversal and bank ownership",
            );
            for root in &request.requests {
                assert_eq!(
                    view.original_endpoints(node as u32, root.root()).unwrap(),
                    [false; 2]
                );
                let mut original =
                    crate::geometry::SourceCurve::<crate::crs::GeodesicMetric>::from_root(
                        view.source_catalog().source_root(root.root()).unwrap(),
                        None,
                    )
                    .unwrap();
                let parameter = root.parameter().round().unwrap();
                let source_x = sampler.sample_xy().unwrap().x;
                assert_eq!(
                    original.sample_xy(parameter).unwrap().x,
                    source_x,
                    "EACH original field uses the geometric approach's actual side",
                );
                let expected = match view.source_catalog().source_row(root.root()) {
                    0 => {
                        if source_x < 0.0 {
                            17.5
                        } else {
                            22.5
                        }
                    },
                    1 => {
                        if source_x < 0.0 {
                            226.0
                        } else {
                            176.0
                        }
                    },
                    _ => unreachable!("two original recipients"),
                };
                assert_eq!(
                    original.sample_ordinates(parameter).unwrap().0.0,
                    Some(expected),
                );
            }
        }
        approaches.sort_unstable_by(f64::total_cmp);
        assert_eq!(approaches, [-0.25, 0.25]);
    }

    #[test]
    fn a_bound_node_keeps_approach_slot_identity_when_a_carrier_event_selects_the_second_use() {
        use super::super::source_location::SourceSampleParameter;
        let space = Space::planar(Frame::None);
        let transform = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let input = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION Z(LINESTRING(0 0 11,1 0 13),LINESTRING(0 0 21,0 1 25))",
        )
        .unwrap();
        let retained = transform.retain_source(&input).unwrap();
        let CanonicalRegion::Planar(original) = retained.original().unwrap() else {
            unreachable!()
        };
        let view = DerivedBankView::build(Arc::clone(original), |source| {
            let piece = BankPiece::restrict(
                source,
                Bounds::new_raw(-0.5, -0.5, 1.0, 1.0),
                &original.conversion_selection(),
                |native, window| {
                    let approach = |end: Point| -> Result<BankSiteBinding> {
                        let span = (0..native.span_count())
                            .find(|&span| {
                                let points = native
                                    .span_nodes(span)
                                    .map(|node| native.source_site(node).unwrap());
                                points.contains(&Point::new_raw_xy(0.0, 0.0))
                                    && points.contains(&end)
                            })
                            .unwrap();
                        let dart = (span as u32).wrapping_mul(2)
                            ^ u32::from(
                                native.source_site(native.span_endpoint(span, false))?
                                    != Point::new_raw_xy(0.0, 0.0),
                            );
                        Ok(
                            BankSiteBinding::on_planar_carrier(native, SourceBankSample {
                                dart,
                                cut: ExactRational::zero(),
                                parameter: ExactRational::from_f64(0.25),
                                bracket: [ExactRational::zero(), ExactRational::from_f64(0.25)],
                            })?
                            .unwrap(),
                        )
                    };
                    let mut binding = approach(Point::new_raw_xy(1.0, 0.0))?;
                    binding.include_original_uses(approach(Point::new_raw_xy(0.0, 1.0))?);
                    let node = (0..window.node_count())
                        .find(|&node| {
                            window.source_site(node as u32).unwrap() == Point::new_raw_xy(0.0, 0.0)
                        })
                        .unwrap() as u32;
                    Ok(BankPieceBindings {
                        sites: BTreeMap::from([(node, BankSite::Carrier(binding))]),
                        approach_spans: BTreeSet::new(),
                    })
                },
            )?;
            Ok(BankAssembly::disjoint(vec![piece]))
        })
        .unwrap();
        let node = (0..view.node_count())
            .find(|&node| view.source_site(node as u32).unwrap() == Point::new_raw_xy(0.0, 0.0))
            .unwrap() as u32;
        let mut observed = Vec::new();
        let mut executions = 0;
        transform
            .coordinates
            .with_request(|held| {
                assert!(
                    view.site_sampler(node)
                        .visit_geometry_uses(&mut |leaf| {
                            executions += 1;
                            observed.push((
                                leaf.geometry_use_identity().observation_key(),
                                held.map_sample_xy(leaf.sample_xy().unwrap()).unwrap(),
                            ));
                            std::ops::ControlFlow::Continue(())
                        })?
                        .is_continue()
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(observed.len(), 2);
        assert_ne!(
            observed[0].0, observed[1].0,
            "one input node still has two actual approaches"
        );
        assert_eq!(observed[0].1, Point::new_raw_xy(0.25, 0.0));
        assert_eq!(observed[1].1, Point::new_raw_xy(0.0, 0.25));
        let span = (0..view.span_count())
            .find(|&span| {
                let points = view
                    .span_nodes(span)
                    .map(|node| view.source_site(node).unwrap());
                points.contains(&Point::new_raw_xy(0.0, 0.0))
                    && points.contains(&Point::new_raw_xy(0.0, 1.0))
            })
            .unwrap();
        let end = view.span_endpoint(span, true) == node;
        let event = SourceSampleParameter::Event {
            end,
            parameter: if end {
                ExactRational::one()
            } else {
                ExactRational::zero()
            },
        };
        let sampler = view.parameter_sampler(span, SpanSampling::Native, &event);
        assert_eq!(sampler.sample_xy().unwrap(), Point::new_raw_xy(0.0, 0.25));
        let mut visits = 0;
        assert!(
            sampler
                .visit_geometry_uses(&mut |leaf| {
                    visits += 1;
                    let identity = leaf.geometry_use_identity();
                    assert_ne!(identity.observation_key(), observed[0].0);
                    let (_, point) = observed
                        .iter()
                        .find(|(key, _)| *key == identity.observation_key())
                        .unwrap();
                    assert_eq!(*point, Point::new_raw_xy(0.0, 0.25));
                    assert!(identity.carrier_key().is_some());
                    assert!(leaf.positioning().is_one_sided());
                    std::ops::ControlFlow::Continue(())
                })
                .unwrap()
                .is_continue()
        );
        assert_eq!(visits, 1);
        let numeric = SourceSampleParameter::Parameter(if end {
            ExactRational::one()
        } else {
            ExactRational::zero()
        });
        let numerical = view.parameter_sampler(span, SpanSampling::Native, &numeric);
        assert_eq!(numerical.sample_xy().unwrap(), Point::new_raw_xy(0.0, 0.0));
        assert!(
            numerical
                .visit_geometry_uses(&mut |leaf| {
                    assert!(
                        observed
                            .iter()
                            .all(|(key, _)| *key != leaf.geometry_use_identity().observation_key()),
                        "a numerical endpoint label does not become a genuine endpoint observation"
                    );
                    std::ops::ControlFlow::Continue(())
                })
                .unwrap()
                .is_continue()
        );
        assert_eq!(
            executions, 2,
            "a genuine node alias needs no repeated target execution"
        );
    }

    #[test]
    fn shared_bank_refinement_narrows_each_carrier_in_its_own_clock() {
        let original = OriginalSource::build_rows(
            crate::geometry::TopologyDomain::Cartesian,
            &[crate::io::parse_wkt(
                "GEOMETRYCOLLECTION ZM(\
                 LINESTRING(-1 0 11 101,1 0 23 205),\
                 LINESTRING(0 -1 31 307,0 1 47 409))",
            )
            .unwrap()],
            &mut crate::geometry::ExpansionBudget::for_input("bank refinement", "original"),
        )
        .unwrap();
        let OriginalSource::Planar(source) = original else {
            unreachable!()
        };
        let zero = [ExactRational::zero(), ExactRational::zero()];
        let mut binding = None::<BankSiteBinding>;
        for (end, distance) in [
            ([1.0, 0.0], ExactRational::from_f64(0.5)),
            ([0.0, 1.0], ExactRational::from_f64(0.25)),
        ] {
            let end = end.map(ExactRational::from_f64);
            let span = (0..source.span_count())
                .find(|&span| {
                    let ends = source
                        .span_nodes(span)
                        .map(|node| source.source_exact_site(node).unwrap());
                    ends.contains(&zero) && ends.contains(&end)
                })
                .unwrap();
            let dart = (span as u32).wrapping_mul(2);
            let starts_at_cut = source
                .sample_native_fraction(dart, &ExactRational::zero())
                .unwrap()
                == zero;
            let (cut, parameter) = if starts_at_cut {
                (ExactRational::zero(), distance)
            } else {
                (
                    ExactRational::one(),
                    ExactRational::one().try_subtract(&distance).unwrap(),
                )
            };
            let bracket = if starts_at_cut {
                [cut.clone(), parameter.clone()]
            } else {
                [parameter.clone(), cut.clone()]
            };
            let next = BankSiteBinding::on_planar_carrier(source.as_ref(), SourceBankSample {
                dart,
                cut,
                parameter,
                bracket,
            })
            .unwrap()
            .unwrap();
            if let Some(binding) = &mut binding {
                binding.include_original_uses(next);
            } else {
                binding = Some(next);
            }
        }
        let mut site = BankSite::Carrier(binding.unwrap());
        assert!(site.narrow_approaches(source.as_ref(), &zero).unwrap());
        let BankSite::Carrier(binding) = site else {
            unreachable!()
        };
        let positions = std::iter::once(&binding.sample)
            .chain(&binding.other_samples)
            .map(|sample| {
                source
                    .sample_native_fraction(sample.dart, &sample.parameter)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        assert_eq!(positions, [
            [0.25, 0.0].map(ExactRational::from_f64),
            [0.0, 0.125].map(ExactRational::from_f64),
        ]);
        let mut requests = binding
            .fields
            .iter()
            .flat_map(|field| &field.requests)
            .map(|request| (request.root(), request.parameter().clone()))
            .collect::<Vec<_>>();
        requests.sort_unstable_by_key(|&(root, _)| root);
        assert_eq!(
            requests,
            [
                (RootId::from_index(0), ExactRational::from_f64(0.625)),
                (RootId::from_index(1), ExactRational::from_f64(0.5625)),
            ],
            "each projected field remains at its own actual newly narrowed source location"
        );
    }

    #[test]
    fn a_sewn_geometry_node_keeps_each_original_source_location_and_uncertainty() {
        use super::super::source_location::SourceSampleParameter;

        let (_, split) = opposite_original_banks();
        let DerivedBankView { source, pieces, .. } = split;
        let pieces = pieces
            .into_iter()
            .map(|part| part.piece)
            .collect::<Vec<_>>();
        let contacts = pieces
            .iter()
            .enumerate()
            .map(|(piece, part)| BankNode {
                piece,
                node: (0..part.view.node_count())
                    .find(|&node| {
                        let point = part.view.source_exact_site(node as u32).unwrap();
                        point[0].is_zero() && point[1].is_zero()
                    })
                    .expect("the admitted source limit has a logical cut site")
                    as u32,
            })
            .collect::<Vec<_>>();
        let view = DerivedBankView::build_shared(source, |_| {
            Ok(BankAssembly {
                pieces,
                nodes: vec![[contacts[0], contacts[1]]],
                spans: Vec::new(),
                collapsed: Vec::new(),
            })
        })
        .unwrap();
        let layout = view.selected_layout();
        assert_eq!(layout.lines.len(), 1, "the named C0 point joins geometry");
        assert_eq!(
            view.geometry_piece_indices(&layout),
            vec![0, 1],
            "both actual source pieces contribute to the sewn geometry"
        );
        let node = (0..view.node_count())
            .find(|&node| view.node_origins(node as u32).len() == 2)
            .unwrap() as u32;
        let mut point_selection = CellSelection {
            faces: vec![false; view.face_count()],
            spans: vec![false; view.span_count()],
            nodes: vec![false; view.node_count()],
        };
        point_selection.set_node(node as usize, true);
        let point_layout = selected_layout(&view, &point_selection);
        assert_eq!(point_layout.points, vec![node]);
        assert_eq!(
            view.geometry_piece_indices(&point_layout),
            vec![0, 1],
            "a selected shared point commissions both original source uses"
        );
        // Initial live-node observation uses its representative-first order.
        // A later source Event reuses this genuine node port without execution.
        let space = Space::planar(Frame::None);
        let identity = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let mut observed = Vec::new();
        let mut executions = 0;
        identity
            .coordinates
            .with_request(|held| {
                assert!(
                    view.site_sampler(node)
                        .visit_geometry_uses(&mut |leaf| {
                            executions += 1;
                            observed.push((
                                leaf.geometry_use_identity().observation_key(),
                                held.map_sample_xy(leaf.sample_xy().unwrap()).unwrap(),
                            ));
                            std::ops::ControlFlow::Continue(())
                        })?
                        .is_continue()
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(observed.len(), 2);
        assert_ne!(observed[0].0, observed[1].0);
        let mut changed_representatives = 0;
        let mut approached = 0;
        for &dart in layout.lines[0].darts() {
            let ends = view.dart_nodes(dart);
            for end in [false, true] {
                if ends[usize::from(end)] != node {
                    continue;
                }
                let other = view.source_exact_site(ends[usize::from(!end)]).unwrap();
                let span = (dart / 2) as usize;
                let forward_end = view.span_endpoint(span, true) == node;
                let root = RootId::from_index(0);
                let parameter = view
                    .span_endpoint_parameter((span as u32).wrapping_mul(2), forward_end, root)
                    .unwrap()
                    .unwrap();
                let parameter = SourceSampleParameter::Event {
                    end: forward_end,
                    parameter,
                };
                let sampler =
                    view.parameter_sampler(span, SpanSampling::Original(root), &parameter);
                let expected_x = if other[0].try_cmp(&ExactRational::zero()).unwrap().is_lt() {
                    -0.25
                } else {
                    0.25
                };
                assert_eq!(
                    sampler.sample_exact_xy().unwrap(),
                    [expected_x, 0.0].map(ExactRational::from_f64),
                    "the event uses this span's approach, not another incident span's recipe",
                );
                let mut event_identity = None;
                assert!(
                    sampler
                        .visit_geometry_uses(&mut |leaf| {
                            let identity = leaf.geometry_use_identity();
                            let (_, point) = observed
                                .iter()
                                .find(|(key, _)| *key == identity.observation_key())
                                .expect(
                                    "this genuine endpoint already has its own node observation",
                                );
                            assert_eq!(point.x, expected_x);
                            assert!(leaf.positioning().is_one_sided());
                            let bounds = source_position_bounds(leaf).unwrap().unwrap();
                            assert_eq!(bounds.lower[0].round().unwrap(), expected_x.min(0.0));
                            assert_eq!(bounds.upper[0].round().unwrap(), expected_x.max(0.0));
                            if identity.observation_key() != observed[0].0 {
                                assert_ne!(
                                    point.x, observed[0].1.x,
                                    "ordinal zero would attach the wrong real observation"
                                );
                                changed_representatives += 1;
                            }
                            event_identity = Some(identity);
                            std::ops::ControlFlow::Continue(())
                        })
                        .unwrap()
                        .is_continue()
                );
                let event_identity = event_identity.unwrap();
                assert!(event_identity.carrier_key().is_some());
                let other_end = SourceSampleParameter::Event {
                    end: !forward_end,
                    parameter: if forward_end {
                        ExactRational::zero()
                    } else {
                        ExactRational::one()
                    },
                };
                assert!(view.parameter_sampler(span, SpanSampling::Native, &other_end)
                    .visit_geometry_uses(&mut |leaf| {
                        let other = leaf.geometry_use_identity();
                        assert_ne!(other.observation_key(), event_identity.observation_key());
                        assert_eq!(
                            other.carrier_key(),
                            event_identity.carrier_key(),
                            "interval matching follows the carrier across distinct endpoint nodes"
                        );
                        std::ops::ControlFlow::Continue(())
                    })
                    .unwrap().is_continue());
                let interior = SourceSampleParameter::Parameter(ExactRational::from_f64(0.5));
                assert!(
                    view.parameter_sampler(span, SpanSampling::Native, &interior)
                        .visit_geometry_uses(&mut |leaf| {
                            let interior = leaf.geometry_use_identity();
                            assert_ne!(
                                interior.observation_key(),
                                event_identity.observation_key()
                            );
                            assert_eq!(interior.carrier_key(), event_identity.carrier_key());
                            std::ops::ControlFlow::Continue(())
                        })
                        .unwrap()
                        .is_continue()
                );
                let SourcePositioning::OneSided(positioning) = sampler.positioning() else {
                    panic!("the same event keeps all shared-node positioning obligations");
                };
                let bounds = positioning.source_bounds().unwrap().unwrap();
                assert_eq!(bounds.lower, [-0.25, 0.0].map(ExactRational::from_f64));
                assert_eq!(bounds.upper, [0.25, 0.0].map(ExactRational::from_f64));
                for root in [RootId::from_index(0), RootId::from_index(1)] {
                    let actual = view
                        .span_endpoint_parameter(dart, end, root)
                        .unwrap()
                        .expect("the banked source names its own span use");
                    assert_eq!(
                        actual,
                        ExactRational::from_f64(0.5),
                        "the logical cut retains its geometry clock independently of either field approach",
                    );
                    assert_eq!(
                        view.span_endpoint_parameter(dart ^ 1, !end, root).unwrap(),
                        Some(actual),
                        "reversing traversal does not borrow the other span's request",
                    );
                }
                if other[0].try_cmp(&ExactRational::zero()).unwrap().is_lt() {
                    let root = RootId::from_index(0);
                    let first = view
                        .span_endpoint_parameter(dart, false, root)
                        .unwrap()
                        .unwrap();
                    let last = view
                        .span_endpoint_parameter(dart, true, root)
                        .unwrap()
                        .unwrap();
                    let cover = view
                        .source_interval_coordinate_cover(dart, SpanSampling::Original(root), [
                            &SourceSampleParameter::endpoint(false, first),
                            &SourceSampleParameter::endpoint(true, last),
                        ])
                        .unwrap()
                        .unwrap();
                    assert!(
                        cover.maxx() >= 0.25,
                        "a true sewn endpoint retains EVERY incident source-position enclosure",
                    );
                    let lower = ExactRational::zero();
                    let upper = ExactRational::from_f64(0.25);
                    let interior = view
                        .source_exact_interval_coordinate_cover(
                            dart,
                            SpanSampling::Original(root),
                            [&lower, &upper],
                        )
                        .unwrap()
                        .unwrap();
                    assert!(
                        interior.maxx() < 0.0,
                        "source descent away from that endpoint must not retain its uncertainty",
                    );
                }
                approached += 1;
            }
        }
        assert_eq!(approached, 2);
        assert_eq!(
            changed_representatives, 1,
            "the later actual Event selects the other node-origin leaf"
        );
        assert_eq!(
            executions, 2,
            "endpoint aliases reuse observations without target replay"
        );
        let sampler = view.site_sampler(node);
        let representative = sampler.sample_exact_xy().unwrap();
        let mut leaves = Vec::new();
        assert!(
            sampler
                .visit_geometry_uses(&mut |leaf| {
                    leaves.push(leaf.sample_exact_xy().unwrap());
                    assert!(leaf.positioning().is_one_sided());
                    std::ops::ControlFlow::Continue(())
                })
                .unwrap()
                .is_continue()
        );
        assert_eq!(leaves.len(), 2);
        assert_eq!(
            leaves[0], representative,
            "the observed representative is always first"
        );
        let mut locations = leaves
            .into_iter()
            .map(|point| point[0].round().unwrap())
            .collect::<Vec<_>>();
        locations.sort_unstable_by(f64::total_cmp);
        assert_eq!(locations, [-0.25, 0.25]);
        {
            use super::super::geometry_uses;
            use crate::geometry::space_conversion::cartesian::{
                CartesianEvaluation, WorldPosition,
            };

            enum MapperFailure {
                Source,
                Stopped,
            }
            impl From<crate::error::Error> for MapperFailure {
                fn from(_: crate::error::Error) -> Self {
                    Self::Source
                }
            }

            let first = WorldPosition::new(representative.clone(), CartesianEvaluation::Affine);
            let mut observed = Vec::new();
            let point = geometry_uses::collect(&sampler, first, |leaf| {
                let xy = leaf.sample_exact_xy()?;
                observed.push(xy.clone());
                Ok::<_, crate::error::Error>(WorldPosition::new(xy, CartesianEvaluation::Affine))
            })
            .unwrap();
            assert_eq!(
                observed.len(),
                1,
                "the already observed representative is not replayed"
            );
            assert_ne!(
                observed[0], representative,
                "the other authentic input must actually execute"
            );
            assert_eq!(point.construction_constraints().count(), 2);
            assert!(!point.all_geometry_uses_at(&representative));
            assert!(
                !point.has_complete_affine_geometry(),
                "two individually affine observations at distinct points are not one pinned site"
            );

            let first = WorldPosition::new(representative.clone(), CartesianEvaluation::Affine);
            let result = geometry_uses::collect(&sampler, first, |_| {
                Err::<WorldPosition, _>(MapperFailure::Stopped)
            });
            assert!(
                matches!(result, Err(MapperFailure::Stopped)),
                "generic mapper feedback must not become a source error"
            );

            let native = crate::geometry::Point::new_raw_xy(
                representative[0].round().unwrap(),
                representative[1].round().unwrap(),
            );
            let point = geometry_uses::collect(
                &sampler,
                native,
                |_| -> crate::error::Result<crate::geometry::Point> {
                    panic!("ordinary Point mapping commissions no other geometry use");
                },
            )
            .unwrap();
            assert_eq!(point, native);
        }
        let mut stopped = 0;
        assert!(
            sampler
                .visit_geometry_uses(&mut |_| {
                    stopped += 1;
                    std::ops::ControlFlow::Break(())
                })
                .unwrap()
                .is_break()
        );
        assert_eq!(
            stopped, 1,
            "a mapper error stops before commissioning another use"
        );
        let SourcePositioning::OneSided(positioning) = sampler.positioning() else {
            panic!("sharing geometry does not erase source-positioning obligations");
        };
        let bounds = positioning.source_bounds().unwrap().unwrap();
        assert!(
            !bounds.lower[0]
                .try_cmp(&ExactRational::from_f64(-0.25))
                .unwrap()
                .is_gt()
        );
        assert!(
            !bounds.upper[0]
                .try_cmp(&ExactRational::from_f64(0.25))
                .unwrap()
                .is_lt()
        );
        let row = view
            .request_nodes(&[node], CoordinateAxes::XYZ)
            .unwrap()
            .pop()
            .unwrap();
        let mut locations = BTreeMap::<RootId, Vec<f64>>::new();
        view.visit_node_field_sources(node, &row.requests, |request, position| {
            let curve = crate::geometry::SourceCurve::<crate::crs::GeodesicMetric>::from_root(
                view.source_catalog().source_root(request.root()).unwrap(),
                None,
            )?;
            let point = curve.sample_xy(request.parameter().round()?)?;
            assert_eq!(point.x, position.x);
            assert!(matches!(
                request.provenance(),
                RequestProvenance::Projected(_),
            ));
            locations
                .entry(request.root())
                .or_default()
                .push(position.x);
            Ok(())
        })
        .unwrap();
        assert_eq!(locations.len(), 2);
        for (root, mut uses) in locations {
            uses.sort_unstable_by(f64::total_cmp);
            assert_eq!(
                uses,
                [-0.25, 0.25],
                "each original keeps both actual source uses, not the common geometry input",
            );
            assert!(
                view.retained_endpoint_source(node, root, false)
                    .unwrap()
                    .is_none()
            );
            assert!(
                view.retained_endpoint_source(node, root, true)
                    .unwrap()
                    .is_none()
            );
        }
        drop(sampler);
        let source: SourceView<_> = SourceView::Banked(view);
        let cover = super::super::admission::seed_positioning_cover(&source, node)
            .unwrap()
            .expect("both actual one-sided uses have complete positioning covers");
        assert!(cover.minx() <= -0.25);
        assert!(cover.maxx() >= 0.25);
    }

    #[test]
    fn derived_face_guard_does_not_duplicate_the_coincident_original_curve() {
        let space = Space::planar(Frame::None);
        let transform = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let input = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION ZM(\
             POLYGON((-1 -1 10 0,0 -1 20 1,0 1 30 2,-1 1 40 3,-1 -1 10 0)),\
             LINESTRING(0 -1 101 1001,0 0 151 1501,0 1 201 2001))",
        )
        .unwrap();
        let retained = transform.retain_source(&input).unwrap();
        let CanonicalRegion::Planar(original) = retained.original().unwrap() else {
            panic!("one Cartesian source retains the polygon and independent curve");
        };
        let selection = original.row_selection(0).unwrap();
        let view = DerivedBankView::build(Arc::clone(original), |source| {
            let left = BankPiece::restrict(
                source,
                Bounds::new_raw(-1.0, -1.0, 0.0, 1.0),
                &selection,
                |original, piece| {
                    let mut result = BankPieceBindings::default();
                    let mut interior = Vec::new();
                    for node in 0..piece.node_count() {
                        let point = piece.source_exact_site(node as u32)?;
                        if !point[0].is_zero() {
                            continue;
                        }
                        let native = (0..original.node_count())
                            .find(|&node| original.source_exact_site(node as u32).unwrap() == point)
                            .expect("the guard ends are genuine original polygon vertices");
                        let dart = original.incident_darts(native as u32).find(|&dart| {
                            let other = original.dart_endpoint(dart, true);
                            original.source_site(other).unwrap().x < 0.0
                        });
                        let Some(dart) = dart else {
                            interior.push(node as u32);
                            continue;
                        };
                        let parameter = ExactRational::from_f64(0.125);
                        result.sites.insert(
                            node as u32,
                            BankSiteBinding::on_planar_carrier(original, SourceBankSample {
                                dart,
                                cut: ExactRational::zero(),
                                parameter: parameter.clone(),
                                bracket: [parameter, ExactRational::zero()],
                            })?
                            .expect("the approach belongs to the authentic incident original")
                            .into(),
                        );
                    }
                    let mut anchors = result.sites.keys().copied().collect::<Vec<_>>();
                    anchors.sort_unstable_by(|&a, &b| {
                        piece
                            .source_site(a)
                            .unwrap()
                            .y
                            .total_cmp(&piece.source_site(b).unwrap().y)
                    });
                    assert_eq!(anchors.len(), 2);
                    for node in interior {
                        let guard = {
                            let first = result.sites[&anchors[0]].sampler(original);
                            let last = result.sites[&anchors[1]].sampler(original);
                            GuardSiteSample::between(&first, &last, &ExactRational::from_f64(0.5))?
                        };
                        result.sites.insert(node, BankSite::Guard(guard));
                    }
                    for span in 0..piece.span_count() {
                        let ends = piece.span_nodes(span);
                        if ends
                            .iter()
                            .all(|&node| piece.source_exact_site(node).unwrap()[0].is_zero())
                        {
                            result.approach_spans.insert(span);
                        }
                    }
                    Ok(result)
                },
            )?;
            let right = BankPiece::restrict(
                source,
                Bounds::new_raw(0.0, -1.0, 1.0, 1.0),
                &selection,
                |_, _| Ok(BankPieceBindings::default()),
            )?;
            Ok(BankAssembly::disjoint(vec![left, right]))
        })
        .unwrap();
        let layouts = view.recipient_layouts().unwrap();
        let [left, right] = layouts.as_slice() else {
            panic!("one retained layout per recipient was expected");
        };
        assert!(matches!(&left.areal, ArealLayout::Boundaries(walks) if walks.len() == 1));
        assert_eq!(left.lines.len(), 1);
        assert!(left.points.is_empty());
        assert!(matches!(right.areal, ArealLayout::Empty));
        assert_eq!(right.lines.len(), 1);
        assert!(right.points.is_empty());
        let union = view.selected_layout();
        assert!(matches!(&union.areal, ArealLayout::Boundaries(walks) if walks.len() == 1));
        assert_eq!(union.lines.len(), 1);
        let mut guards = 0;
        for span in 0..view.span_count() {
            let dart = (span as u32).wrapping_mul(2);
            if view.source_ranges(dart).unwrap().is_empty()
                && view
                    .span_nodes(span)
                    .iter()
                    .all(|&node| view.site_sampler(node).positioning().is_one_sided())
            {
                guards += 1;
                let point = view
                    .sample_native_fraction(dart, &ExactRational::from_f64(0.5))
                    .unwrap();
                assert!(point[0].try_cmp(&ExactRational::zero()).unwrap().is_lt());
                assert!(
                    view.request_span_point(dart, &point, CoordinateAxes::XYZM)
                        .unwrap()
                        .requests
                        .is_empty(),
                    "a derived guard has no invented original Z/M contributor",
                );
            }
        }
        assert_eq!(guards, 2);
        for (row, layout) in [left, right].into_iter().enumerate() {
            let projected = selected_layout(&view, &view.row_selection(row).unwrap());
            assert_eq!(projected.lines.len(), layout.lines.len());
            assert_eq!(projected.points, layout.points);
        }
    }

    #[test]
    fn sewn_independent_field_span_covers_both_native_uses() {
        use super::super::admission::field_span_covers;
        use super::super::field_interest::PolygonFieldSpan;
        use crate::geometry::{ExpansionBudget, OriginalSource, TopologyDomain};

        let input = crate::io::parse_wkt(
            "POLYGON Z((-4 -2 1,-3 -2 2,-3 2 3,-4 2 4,-4 -2 1),\
             (0 2 5,1 2 6,1 4 7,0 4 8,0 2 5))",
        )
        .unwrap();
        let OriginalSource::Planar(original) = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[input],
            &mut ExpansionBudget::new("to_space", "sewn field span"),
        )
        .unwrap() else {
            unreachable!()
        };
        let selection = original.conversion_selection();
        let view = DerivedBankView::build(Arc::clone(&original), |source| {
            let pieces = [
                Bounds::new_raw(-1.0, 2.0, 0.0, 4.0),
                Bounds::new_raw(0.0, 2.0, 1.0, 4.0),
            ]
            .into_iter()
            .map(|bounds| {
                BankPiece::restrict(source, bounds, &selection, |_, _| {
                    Ok(BankPieceBindings::default())
                })
            })
            .collect::<Result<Vec<_>>>()?;
            let sides = pieces
                .iter()
                .enumerate()
                .map(|(piece, part)| {
                    let span = (0..part.view.span_count())
                        .find(|&span| {
                            part.view
                                .span_nodes(span)
                                .into_iter()
                                .all(|node| part.view.source_exact_site(node).unwrap()[0].is_zero())
                        })
                        .expect("each restriction retains the original field side");
                    let dart = (span as u32).wrapping_mul(2);
                    BankDart {
                        piece,
                        dart: if part.view.left_face(dart) == 0 {
                            dart
                        } else {
                            dart ^ 1
                        },
                    }
                })
                .collect::<Vec<_>>();
            Ok(BankAssembly {
                pieces,
                nodes: Vec::new(),
                spans: vec![[sides[0], sides[1]]],
                collapsed: Vec::new(),
            })
        })
        .unwrap();
        let span = (0..view.span_count())
            .find(|&span| {
                view.span_nodes(span)
                    .into_iter()
                    .all(|node| view.source_exact_site(node).unwrap()[0].is_zero())
                    && view
                        .source_intervals((span as u32).wrapping_mul(2))
                        .unwrap()
                        .iter()
                        .any(|(root, _)| view.source_catalog().source_polygon(*root) == Some(0))
            })
            .expect("the sewn side retains its original polygon field carrier");
        let source: SourceView<_> = SourceView::Banked(view);
        let middle = super::super::source_location::SourceSampleParameter::Parameter(
            ExactRational::from_f64(0.5),
        );
        let sampler = source.parameter_sampler(span, SpanSampling::Native, &middle);
        let mut uses = 0;
        assert!(
            sampler
                .visit_geometry_uses(&mut |_| {
                    uses += 1;
                    std::ops::ControlFlow::Continue(())
                })
                .unwrap()
                .is_continue()
        );
        assert_eq!(uses, 2, "both sewn source uses remain independent");
        let covers = field_span_covers(&source, PolygonFieldSpan { polygon: 0, span })
            .unwrap()
            .expect("both sewn source uses and original field endpoints are covered");
        for y in [2.0, 3.0, 4.0] {
            assert!(covers.iter().any(|bounds| {
                bounds.minx() <= 0.0
                    && bounds.maxx() >= 0.0
                    && bounds.miny() <= y
                    && bounds.maxy() >= y
            }));
        }
    }

    #[test]
    fn continuous_bank_interface_preserves_sides_fans_and_hosts_through_restriction() {
        let space = Space::planar(Frame::None);
        let transform = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let input = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION(\
             POLYGON((-1 -1,1 -1,1 1,-1 1,-1 -1)),\
             LINESTRING(0 -1,0 1),POINT(-0.5 0))",
        )
        .unwrap();
        let retained = transform.retain_source(&input).unwrap();
        let CanonicalRegion::Planar(original) = retained.original().unwrap() else {
            panic!("the original Cartesian area is frozen once");
        };
        let selection = original.row_selection(0).unwrap();
        let view = DerivedBankView::build(Arc::clone(original), |source| {
            let pieces = [
                Bounds::new_raw(-1.0, -1.0, 0.0, 1.0),
                Bounds::new_raw(0.0, -1.0, 1.0, 1.0),
            ]
            .into_iter()
            .map(|bounds| {
                BankPiece::restrict(source, bounds, &selection, |_, _| {
                    Ok(BankPieceBindings::default())
                })
            })
            .collect::<Result<Vec<_>>>()?;
            let mut sides = Vec::new();
            for (piece, part) in pieces.iter().enumerate() {
                let side = (0..part.view.span_count())
                    .find_map(|span| {
                        let nodes = part.view.span_nodes(span);
                        if !nodes
                            .into_iter()
                            .all(|node| part.view.source_exact_site(node).unwrap()[0].is_zero())
                        {
                            return None;
                        }
                        let dart = (span as u32).wrapping_mul(2);
                        Some(BankDart {
                            piece,
                            dart: if part.view.left_face(dart) == 0 {
                                dart
                            } else {
                                dart ^ 1
                            },
                        })
                    })
                    .expect("each aligned piece has its named x=0 boundary");
                sides.push(side);
            }
            // Coordinate identity establishes continuity of this named source
            // interface; mapped-coordinate equality supplies no authority.
            Ok(BankAssembly {
                pieces,
                nodes: Vec::new(),
                spans: vec![[sides[0], sides[1]]],
                collapsed: Vec::new(),
            })
        })
        .unwrap();
        let ArealLayout::Boundaries(walks) = view.selected_layout().areal else {
            panic!("the sewn source retains its finite areal boundary");
        };
        assert_eq!(walks.len(), 1);
        let rows = view.recipient_layouts().unwrap();
        assert!(matches!(&rows[0].areal, ArealLayout::Boundaries(walks) if walks.len() == 1));
        let scoped = selected_layout(&view, &view.row_selection(0).unwrap());
        assert!(matches!(scoped.areal, ArealLayout::Boundaries(walks) if walks.len() == 1));
        let internal = (0..view.span_count())
            .filter(|&span| {
                view.span_nodes(span)
                    .into_iter()
                    .all(|node| view.source_exact_site(node).unwrap()[0].is_zero())
            })
            .collect::<Vec<_>>();
        assert_eq!(internal.len(), 1);
        let dart = (internal[0] as u32).wrapping_mul(2);
        let parameter = super::super::source_location::SourceSampleParameter::Parameter(
            ExactRational::one()
                .try_quotient(&ExactRational::from_f64(3.0))
                .unwrap(),
        );
        let sampler = view.parameter_sampler(internal[0], SpanSampling::Native, &parameter);
        let representative = sampler.sample_exact_xy().unwrap();
        let mut coincident_leaves = 0;
        let mut identities = Vec::new();
        assert!(
            sampler
                .visit_geometry_uses(&mut |leaf| {
                    coincident_leaves += 1;
                    identities.push(leaf.geometry_use_identity());
                    assert_eq!(leaf.sample_exact_xy().unwrap(), representative);
                    std::ops::ControlFlow::Continue(())
                })
                .unwrap()
                .is_continue()
        );
        assert_eq!(
            coincident_leaves, 2,
            "coincident XY does not identify two source-use leaves"
        );
        assert_ne!(
            identities[0].observation_key(),
            identities[1].observation_key()
        );
        assert_ne!(identities[0].carrier_key(), identities[1].carrier_key());
        drop(sampler);
        assert!(
            !view.is_axis_guard(dart) && !view.is_axis_guard(dart ^ 1),
            "sewing two actual originals onto closure cannot waive their field or work obligations",
        );
        assert_ne!(view.left_face(dart), 0);
        assert_ne!(view.left_face(dart ^ 1), 0);
        assert_ne!(view.left_face(dart), view.left_face(dart ^ 1));
        let carrier = (0..original.span_count())
            .find(|&span| {
                original
                    .span_nodes(span)
                    .into_iter()
                    .all(|node| original.source_exact_site(node).unwrap()[0].is_zero())
            })
            .expect("the internal original line has its own native carrier");
        let mut carriers = Vec::new();
        view.visit_original_carriers(dart, |original| {
            carriers.push(original);
            Ok(())
        })
        .unwrap();
        assert_eq!(
            carriers,
            [carrier, carrier],
            "the named original carrier retains both independent sewn uses",
        );
        let partial = view
            .restrict_windows(&[Bounds::new_raw(-0.75, -0.5, 0.75, 0.5)])
            .unwrap();
        assert!(
            matches!(partial.selected_layout().areal,ArealLayout::Boundaries(walks) if walks.len()==1)
        );
        assert!(
            matches!(&partial.recipient_layouts().unwrap()[0].areal,ArealLayout::Boundaries(walks) if walks.len()==1)
        );
        let internal = (0..partial.span_count())
            .filter(|&span| {
                partial
                    .span_nodes(span)
                    .into_iter()
                    .all(|node| partial.source_exact_site(node).unwrap()[0].is_zero())
            })
            .collect::<Vec<_>>();
        assert_eq!(internal.len(), 1);
        let span = internal[0];
        assert_eq!(partial.cells.span_uses(span).len(), 2);
        let dart = (span as u32).wrapping_mul(2);
        assert!(
            !partial.is_axis_guard(dart) && !partial.is_axis_guard(dart ^ 1),
            "nested restriction retains the all-use original/guard distinction",
        );
        let mut original_uses = 0;
        let complete = partial
            .visit_original_native_intervals(dart, |interval| {
                assert_eq!(interval.span(), carrier);
                let mut limits = interval
                    .directed()
                    .map(|parameter| parameter.round().unwrap());
                limits.sort_unstable_by(f64::total_cmp);
                assert_eq!(limits, [0.25, 0.75]);
                original_uses += 1;
                Ok(())
            })
            .unwrap();
        assert!(matches!(
            complete,
            super::super::source_location::OriginalSampleProjection::Complete
        ));
        assert_eq!(
            original_uses, 2,
            "both real partial original uses retain exact ancestry"
        );
        assert_ne!(partial.left_face(dart), 0);
        assert_ne!(partial.left_face(dart ^ 1), 0);
        assert_ne!(partial.left_face(dart), partial.left_face(dart ^ 1));
        let increasing = |points: [Point; 2]| points[0].y < points[1].y;
        let current_points = partial
            .span_nodes(span)
            .map(|node| partial.source_site(node).unwrap());
        let original_points = original
            .span_nodes(carrier)
            .map(|node| original.source_site(node).unwrap());
        let reversed = increasing(current_points) != increasing(original_points);
        let original_dart = (carrier as u32).wrapping_mul(2) ^ u32::from(reversed);
        for side in 0..2 {
            assert_eq!(
                partial.original_native_face(partial.left_face(dart ^ side)),
                Some(original.left_face(original_dart ^ side)),
                "each side keeps its own actual original face, including an internal selected wall",
            );
        }
        for span in 0..partial.span_count() {
            for dart in [
                (span as u32).wrapping_mul(2),
                (span as u32).wrapping_mul(2) ^ 1,
            ] {
                let next = partial.successor(dart);
                assert_eq!(partial.left_face(next), partial.left_face(dart));
                assert_eq!(
                    partial.span_endpoint(span, dart & 1 == 0),
                    partial.span_endpoint((next / 2) as usize, next & 1 != 0)
                );
            }
        }
        let (node, host) = partial
            .isolated_hosts()
            .find(|&(node, _)| partial.source_site(node).unwrap() == Point::new_raw_xy(-0.5, 0.0))
            .expect("the unchanged isolated point retains its actual sewn host");
        assert_ne!(host, 0);
        assert!(partial.face_selected(host));
        assert!(partial.incident_darts(node).next().is_none());
    }

    #[test]
    fn banked_source_reuses_cut_closure_and_native_face_fans_for_areal_parts() {
        let space = Space::planar(Frame::None);
        let transform = SpaceShapeTransform::new(
            &space,
            space.clone(),
            TransformOptions::default(),
            None,
            false,
        )
        .unwrap();
        let input = crate::io::parse_wkt("POLYGON((-1 -1,1 -1,1 1,-1 1,-1 -1))").unwrap();
        let retained = transform.retain_source(&input).unwrap();
        let CanonicalRegion::Planar(original) = retained.original().unwrap() else {
            panic!("the original Cartesian area is frozen once");
        };
        let selection = original.row_selection(0).unwrap();
        let view = DerivedBankView::build(Arc::clone(original), |source| {
            [
                Bounds::new_raw(-1.0, -1.0, 0.0, 1.0),
                Bounds::new_raw(0.0, -1.0, 1.0, 1.0),
            ]
            .into_iter()
            .map(|bounds| {
                BankPiece::restrict(source, bounds, &selection, |_, _| {
                    Ok(BankPieceBindings::default())
                })
            })
            .collect::<Result<Vec<_>>>()
            .map(BankAssembly::disjoint)
        })
        .unwrap();
        let layout = view.selected_layout();
        let ArealLayout::Boundaries(rings) = layout.areal else {
            panic!("each selected bank has its own closed native boundary");
        };
        assert_eq!(rings.len(), 2);
        assert_ne!(rings[0].0, rings[1].0);
        for (_, ring) in rings {
            let nodes = ring.nodes(&view).collect::<Vec<_>>();
            assert_eq!(nodes.first(), nodes.last());
            for &[from, to] in ring.darts().array_windows::<2>() {
                assert_eq!(view.successor(from), to);
            }
        }
        let rows = view.recipient_layouts().unwrap();
        assert!(matches!(&rows[0].areal, ArealLayout::Boundaries(rings) if rings.len() == 2));
    }
}
