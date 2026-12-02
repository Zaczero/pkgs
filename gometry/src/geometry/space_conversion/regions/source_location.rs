//! Original geometry recipes and source-owned placement in a current source view.
//!
//! The source-view correspondence issues every surviving use of an immutable
//! original location. The mapper supplies its chosen sampler and owns execution;
//! neither an address nor a projected parameter is an original-field request.

use super::sampling::{SourcePositioning, SourceSiteSampler};
use super::{RefinementProgress, RegionSource, SpanSampling};
use crate::error::Result;
use crate::geometry::graph::{CellSelection, CellTopology as _, try_forward_dart};
use crate::geometry::ordinates::{RootCatalog as _, RootId};
use crate::geometry::{ExactRational, OriginalSource, Point, same_topological_coordinate};

mod domain;
mod insertion;
mod intents;
mod interval;
mod observations;
mod points;
mod preparation;
mod readback;
pub(super) use domain::{
    CurrentSphericalCurve, NativeProjectionCandidate, OriginalCartesianRootDomain,
    OriginalNativeDomain, OriginalSphericalRootDomain, SurvivingNativeSpan, SurvivingNativeUse,
    SurvivingRootUse,
};
#[cfg(test)]
pub(super) use domain::{PROJECTION_WORK, ProjectionWork};
pub(super) use intents::{OriginalGeometryIntents, insert_site_geometry};
pub(super) use interval::{original_image_interval_uses, original_interval_uses};
#[cfg(test)]
pub(super) use observations::original_observations;
pub(super) use observations::{OriginalGeometryObservations, OriginalGeometryReadback};
pub(super) use preparation::insert_source_geometry;
pub(super) use readback::original_samples;

/// Admission after source geometry changes in an actual position representation.
pub(super) enum SourceCutAdmission {
    /// The same source/operation admits the updated image.
    Admitted(RefinementProgress),
    /// Complete current-use, placement or genuine-node enrollment remains open.
    NeedsProjection(RefinementProgress),
    /// Native common construction remains owed after the geometry change.
    NeedsConstruction(RefinementProgress),
}

impl SourceCutAdmission {
    /// Include actual ports added by re-admission and optional position refinement.
    pub(super) fn with_geometry_ports(mut self, ports: usize) -> Self {
        let progress = match &mut self {
            Self::Admitted(progress)
            | Self::NeedsProjection(progress)
            | Self::NeedsConstruction(progress) => progress,
        };
        progress.geometry_changed |= ports != 0;
        progress.primitive_steps = progress.primitive_steps.max(ports);
        self
    }
}

/// Geometry in the immutable original supplied to the source-view projection.
///
/// Span IDs name that original native construction. Root IDs name its sole
/// catalog; their fractions are never reinterpreted as current native fractions.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(in crate::geometry::space_conversion) enum OriginalGeometryLocation {
    /// A primitive of the immutable construction, including computational cuts.
    /// Native geometry correspondence alone grants no original coordinate record.
    NativeSpan {
        span: usize,
        parameter: ExactRational,
    },
    Root {
        root: RootId,
        parameter: ExactRational,
    },
    /// An interior wall contact of an original coordinate circle, not a native ray fraction.
    CoordinateCircleWall {
        span: usize,
        coordinates: Box<[ExactRational; 2]>,
    },
}

/// One candidate bucket within a known immutable original construction.
/// Membership in the bucket implies neither a station match nor a live use.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) enum OriginalGeometryCarrier {
    NativeSpan(usize),
    Root(RootId),
    CoordinateCircleWall(usize),
}

impl OriginalGeometryLocation {
    /// Original native span on which the location was issued, independently of
    /// its clock. This identifies a carrier, not a parameter or a field donor.
    pub(super) const fn native_span(&self) -> Option<usize> {
        match self {
            Self::NativeSpan { span, .. } | Self::CoordinateCircleWall { span, .. } => Some(*span),
            Self::Root { .. } => None,
        }
    }

    pub(super) const fn carrier(&self) -> OriginalGeometryCarrier {
        match self {
            Self::NativeSpan { span, .. } => OriginalGeometryCarrier::NativeSpan(*span),
            Self::Root { root, .. } => OriginalGeometryCarrier::Root(*root),
            Self::CoordinateCircleWall { span, .. } => {
                OriginalGeometryCarrier::CoordinateCircleWall(*span)
            },
        }
    }
}

/// A location in the enclosing span's declared sampler.
///
/// Original locations are numerically reparameterized before entering this
/// representation. A generated zero or one does not acquire endpoint records.
/// Original intent and recipient fields belong to their separate image bindings.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(in crate::geometry::space_conversion) enum SourceSampleParameter {
    Event {
        end: bool,
        parameter: ExactRational,
    },
    Parameter(ExactRational),
    /// A source-proved coordinate-circle contact with a separate native nominee.
    AxisContact(AxisContactRecipe),
}

/// Source coordinates to execute and the current carrier's working ordinate.
/// Neither the working ordinate nor a mapped output identifies this contact.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(in crate::geometry::space_conversion) struct AxisContactRecipe {
    span: usize,
    parameter: ExactRational,
    coordinates: Box<[ExactRational; 2]>,
}

impl AxisContactRecipe {
    /// Original angular contact input, not its local execution fraction.
    pub(super) fn coordinates(&self) -> &[ExactRational; 2] {
        &self.coordinates
    }
}

impl SourceSampleParameter {
    /// Whether this issued recipe names the exact original axis contact.
    pub(super) fn is_axis_contact(&self, span: usize, coordinates: &[ExactRational; 2]) -> bool {
        matches!(self, Self::AxisContact(recipe)
            if recipe.span == span && recipe.coordinates.as_ref() == coordinates)
    }

    pub(super) const fn numerical(parameter: ExactRational) -> Self {
        Self::Parameter(parameter)
    }

    pub(super) const fn endpoint(end: bool, parameter: ExactRational) -> Self {
        Self::Event { end, parameter }
    }

    /// Source-placement certificate for an exact contact on an unchanged native span.
    pub(super) fn axis_contact(
        span: usize,
        parameter: ExactRational,
        coordinates: [ExactRational; 2],
    ) -> Self {
        Self::AxisContact(AxisContactRecipe {
            span,
            parameter,
            coordinates: Box::new(coordinates),
        })
    }

    /// Reverse traversal without changing the original coordinate-circle contact.
    pub(super) fn reversed(&self, parameter: ExactRational) -> Self {
        match self {
            Self::Event { end, .. } => Self::endpoint(!end, parameter),
            Self::Parameter(_) => Self::numerical(parameter),
            Self::AxisContact(contact) => Self::axis_contact(
                contact.span,
                parameter,
                contact.coordinates.as_ref().clone(),
            ),
        }
    }

    /// Parameter in this span and sampler, not an interchangeable root fraction.
    pub(super) const fn parameter(&self) -> &ExactRational {
        match self {
            Self::Event { parameter, .. } | Self::Parameter(parameter) => parameter,
            Self::AxisContact(contact) => &contact.parameter,
        }
    }

    /// Genuine endpoint, independently of numerical equality with its value.
    pub(super) const fn event(&self) -> Option<bool> {
        match self {
            Self::Event { end, .. } => Some(*end),
            Self::Parameter(_) | Self::AxisContact(_) => None,
        }
    }

    /// Order in the span's traversal, preserving event identity at equal values.
    ///
    /// Start/end events bracket numerical uses at their exact value even when
    /// the original sampler's directed parameterization runs backwards.
    pub(super) fn compare_in_traversal(
        &self,
        other: &Self,
        forward: bool,
    ) -> Result<std::cmp::Ordering> {
        let order = self.parameter().try_cmp(other.parameter())?;
        if !order.is_eq() {
            return Ok(if forward { order } else { order.reverse() });
        }
        if self == other {
            return Ok(std::cmp::Ordering::Equal);
        }
        let rank = |value: &Self| match value.event() {
            Some(false) => 0,
            None => 1,
            Some(true) => 2,
        };
        let order = rank(self).cmp(&rank(other));
        if !order.is_eq() {
            return Ok(order);
        }
        Ok(std::cmp::Ordering::Equal)
    }

    /// Interpolate within this declared sampler. Only an exact outer fraction
    /// retains an existing recipe; an interior sample never creates endpoint credit.
    pub(super) fn between(&self, other: &Self, fraction: f64) -> Result<Self> {
        if same_topological_coordinate(fraction, 0.0) {
            return Ok(self.clone());
        }
        if same_topological_coordinate(fraction, 1.0) {
            return Ok(other.clone());
        }
        Ok(Self::numerical(
            self.parameter().try_add(
                &other
                    .parameter()
                    .try_subtract(self.parameter())?
                    .try_product(&ExactRational::from_f64(fraction))?,
            )?,
        ))
    }
}

/// A sampler recipe borrowed from one unchanged source, original and image.
pub(super) struct ExistingAxisContact<'a, C> {
    source: &'a C,
    original: &'a OriginalSource,
    parameter: &'a SourceSampleParameter,
}

impl<C> ExistingAxisContact<'_, C> {
    /// Lend the recipe only to the exact source and original which issued it.
    pub(super) fn matching(
        &self,
        source: &C,
        original: &OriginalSource,
        span: usize,
        coordinates: &[ExactRational; 2],
    ) -> Option<&SourceSampleParameter> {
        (std::ptr::eq(self.source, source)
            && std::ptr::eq(self.original, original)
            && self.parameter.is_axis_contact(span, coordinates))
        .then_some(self.parameter)
    }
}

/// Deterministic immutable-address order, without geometric equivalence.
pub(super) fn compare_original(
    a: &OriginalGeometryLocation,
    b: &OriginalGeometryLocation,
) -> Result<std::cmp::Ordering> {
    let order = a.carrier().cmp(&b.carrier());
    if !order.is_eq() {
        return Ok(order);
    }
    match (a, b) {
        (
            OriginalGeometryLocation::NativeSpan { parameter: a, .. }
            | OriginalGeometryLocation::Root { parameter: a, .. },
            OriginalGeometryLocation::NativeSpan { parameter: b, .. }
            | OriginalGeometryLocation::Root { parameter: b, .. },
        ) => a.try_cmp(b),
        (
            OriginalGeometryLocation::CoordinateCircleWall { coordinates: a, .. },
            OriginalGeometryLocation::CoordinateCircleWall { coordinates: b, .. },
        ) => {
            let [ax, ay] = a.as_ref();
            let [bx, by] = b.as_ref();
            let longitude = ax.try_cmp(bx)?;
            if longitude.is_eq() {
                ay.try_cmp(by)
            } else {
                Ok(longitude)
            }
        },
        _ => unreachable!("equal carriers must have the same address family"),
    }
}

/// Order and deduplicate immutable intent, leaving independent sampler uses alone.
pub(super) fn order_original_addresses(
    addresses: &mut Vec<OriginalGeometryLocation>,
) -> Result<()> {
    use crate::geometry::segments::ordering::{try_dedup_by, try_sort_by};

    try_sort_by(addresses, compare_original)?;
    try_dedup_by(addresses, |a, b| Ok(compare_original(a, b)?.is_eq()))
}

/// Find a source-parameter partition with a fallible monotone predicate.
pub(super) fn partition_parameters<T>(
    parameters: &[T],
    mut before: impl FnMut(&T) -> Result<bool>,
) -> Result<usize> {
    let (mut low, mut high) = (0_usize, parameters.len());
    while low < high {
        let middle = low.wrapping_add(high.wrapping_sub(low) / 2);
        #[expect(
            clippy::indexing_slicing,
            reason = "the binary search midpoint lies within the remaining parameter partition"
        )]
        let parameter = &parameters[middle];
        if before(parameter)? {
            low = middle.wrapping_add(1);
        } else {
            high = middle;
        }
    }
    Ok(low)
}

/// One current source use issued by its canonical original correspondence.
///
/// Values are consumed on the same view, never persisted across restriction,
/// sewing or replacement. The explicit sampler prevents original-root and native
/// fractions from being confused. No target coordinates or reader receipt occur.
pub(super) enum ProjectedSourceLocation {
    /// A genuine existing current-view node, without a fabricated span fraction.
    Node { node: u32 },
    /// A directed current span use with separately issued placement and event.
    Span {
        span: usize,
        sampling: SpanSampling,
        /// Current-family placement and genuine event semantics. The caller
        /// retains the independent original intent and recipient field bindings.
        parameter: SourceSampleParameter,
    },
}

impl ProjectedSourceLocation {
    /// Genuine nodes include owner-issued directed span endpoints.
    ///
    /// This uses incidence and Event identity, never a parameter label or XY.
    pub(super) fn current_node(&self, source: &impl RegionSource) -> Option<u32> {
        match self {
            Self::Node { node, .. } => Some(*node),
            Self::Span {
                span, parameter, ..
            } => parameter
                .event()
                .map(|end| source.span_endpoint(*span, end)),
        }
    }
}

/// Immutable-original sample intent recovered from a current image.
///
/// Unresolved roots nominate missing correspondence/aliases; they do not
/// invent an original fraction or a geometry-to-field inverse certificate.
#[derive(Default)]
pub(super) struct OriginalSampleSet {
    pub(super) locations: Vec<OriginalGeometryLocation>,
    pub(super) unresolved_roots: Vec<RootId>,
    /// Immutable intent awaiting complete current binding or original-use export.
    pub(super) unresolved_locations: Vec<OriginalGeometryLocation>,
}

impl OriginalSampleSet {
    /// Original intent is set-valued; field/use multiplicity remains elsewhere.
    fn normalize(&mut self) -> Result<()> {
        for locations in [&mut self.locations, &mut self.unresolved_locations] {
            order_original_addresses(locations)?;
        }
        self.unresolved_roots.sort_unstable();
        self.unresolved_roots.dedup();
        Ok(())
    }
}

/// Completeness of immutable-original correspondence in either direction.
#[derive(Clone, Copy)]
pub(in crate::geometry::space_conversion) enum OriginalSampleProjection {
    Complete,
    Unresolved,
}

/// Require the same immutable original authority before transporting its IDs.
pub(super) fn same_authority(source: &impl RegionSource, original: &OriginalSource) -> Result<()> {
    if std::ptr::eq(source.source_catalog(), original.catalog()) {
        Ok(())
    } else {
        Err(crate::geometry::GeometryErrorKind::message(
            "an original geometry address belongs to another source construction",
        ))
    }
}

/// Whether both views lend the same native row arena, not merely a catalogue.
///
/// Derived cuts/windows do not lend their parent's row directory as their own.
pub(super) fn same_native_drawing(source: &impl RegionSource, original: &OriginalSource) -> bool {
    let rows = match original {
        OriginalSource::Planar(source) => source.native_row_support(),
        OriginalSource::Chart(source) => source.native_row_support(),
        OriginalSource::Spherical(source) => source.native_row_support(),
    };
    source
        .native_row_support()
        .zip(rows)
        .is_some_and(|(current, original)| std::ptr::eq(current, original))
}

/// Canonical original-to-current geometry projection owned by the source view.
///
/// Every surviving actual original use is visited, including distinct sewn/bank
/// uses. Coordinate equality cannot merge uses or recover this correspondence.
/// Derived proof guards do not become original contributors.
pub(super) trait OriginalGeometryProjection: RegionSource {
    /// Export every immutable original use of a genuine current node.
    ///
    /// Zero-span sources cannot use a fabricated span event for reverse
    /// correspondence. Derived owners retain their original node/edge ancestry;
    /// field requests and XY equality cannot supply this geometry identity.
    fn visit_node_originals<V>(
        &self,
        original: &OriginalSource,
        node: u32,
        visit: V,
    ) -> Result<OriginalSampleProjection>
    where
        V: FnMut(OriginalGeometryLocation) -> Result<()>;

    /// Recover every actual original use of this current evaluation recipe.
    ///
    /// This is source-view metadata transport, not a coordinate or field inverse.
    /// Native fractions must return their immutable native-span ancestry when
    /// available, never be relabelled as Root fractions. Restriction/sewing
    /// composition remains with this same owner. Explicit original intent can
    /// always be retained; an unprovided alias/parameter correspondence stays open.
    fn visit_sample_originals<V>(
        &self,
        original: &OriginalSource,
        span: usize,
        sampling: SpanSampling,
        parameter: &SourceSampleParameter,
        visit: V,
    ) -> Result<OriginalSampleProjection>
    where
        V: FnMut(OriginalGeometryLocation) -> Result<()>;

    /// Export complete original ancestry of one directed current interval.
    ///
    /// Endpoint recipes retain their Event and positioning semantics, but only
    /// this interval's actual contributing uses are paired. Whole-node aliases
    /// belong to point readback, not interval membership. Independent sewn uses
    /// are visited separately; any unresolved sibling keeps completion open.
    fn visit_interval_originals<V>(
        &self,
        original: &OriginalSource,
        span: usize,
        sampling: SpanSampling,
        limits: [&SourceSampleParameter; 2],
        visit: V,
    ) -> Result<OriginalSampleProjection>
    where
        V: FnMut([OriginalGeometryLocation; 2]) -> Result<()>;

    /// Project geometry into the existing image's sampler, without executing it.
    ///
    /// `sampling(span)` returns the mapper's current sampler. None means the span
    /// is not materialized; issue Native so the mapper can initialize that same
    /// view. A root/end-specific event retains its authentic recipe. The mapper
    /// stores `address` verbatim as evaluation intent; a returned nomination
    /// cannot replace it or enter the exactly ordered source sequence.
    /// Complete with no destinations establishes exclusion from this view;
    /// Unresolved preserves missing uses even when some destinations were found.
    #[cfg(test)]
    fn visit_original_geometry<S, V>(
        &self,
        original: &OriginalSource,
        address: &OriginalGeometryLocation,
        sampling: S,
        visit: V,
    ) -> Result<OriginalSampleProjection>
    where
        Self: Sized,
        S: FnMut(usize) -> Option<SpanSampling>,
        V: FnMut(ProjectedSourceLocation) -> Result<()>,
    {
        let preparation = OriginalGeometryPreparation::single_query(self, original);
        self.visit_original_geometry_prepared(&preparation, address, sampling, visit)
    }

    /// Project with same-current preparation borrowed from the owning projection phase.
    ///
    /// Closed masks and native ancestry are requested independently. The scalar
    /// unchanged-native path requests neither. Sampler, bank, endpoint and
    /// geometry-clock admission remain with correspondence.
    fn visit_original_geometry_prepared<S, V>(
        &self,
        preparation: &OriginalGeometryPreparation<'_, Self>,
        address: &OriginalGeometryLocation,
        sampling: S,
        visit: V,
    ) -> Result<OriginalSampleProjection>
    where
        Self: Sized,
        S: FnMut(usize) -> Option<SpanSampling>,
        V: FnMut(ProjectedSourceLocation) -> Result<()>,
    {
        self.visit_original_geometry_prepared_with_hint(preparation, address, sampling, None, visit)
    }

    /// Project with an existing same-image sampler recipe, when available.
    ///
    /// The source must independently establish whether the recipe belongs to
    /// this unchanged sampler and address; it never substitutes for membership.
    fn visit_original_geometry_prepared_with_hint<S, V>(
        &self,
        preparation: &OriginalGeometryPreparation<'_, Self>,
        address: &OriginalGeometryLocation,
        sampling: S,
        hint: Option<ExistingAxisContact<'_, Self>>,
        visit: V,
    ) -> Result<OriginalSampleProjection>
    where
        Self: Sized,
        S: FnMut(usize) -> Option<SpanSampling>,
        V: FnMut(ProjectedSourceLocation) -> Result<()>;
}

/// Source-bound preparation shared by one immutable geometry-projection phase.
///
/// A closed selection does not imply that native ancestry has been collected.
/// Mask-only correspondence and unchanged-native queries avoid unrelated native
/// interval work. Original Root normalization may request that deeper directory.
pub(super) struct OriginalGeometryPreparation<'source, C> {
    source: &'source C,
    original: &'source OriginalSource,
    selection: std::cell::OnceCell<PreparedGeometrySelection>,
    native: std::cell::OnceCell<OriginalNativeDomain<'source>>,
    /// Original Chart contributor names, without fractions or geometry-clock authority.
    chart_roots: std::cell::OnceCell<std::collections::BTreeMap<RootId, Vec<usize>>>,
    /// Point-locus occurrences, without demanding unrelated interval ancestry.
    point_loci: std::cell::OnceCell<Option<points::PointLocusFacts>>,
    /// Only a reusable projection phase amortizes whole-source lookup preparation.
    reuse_lookups: bool,
}

/// Cache nonemptiness beside the immutable mask, avoiding repeated linear absence checks.
struct PreparedGeometrySelection {
    cells: CellSelection,
    nonempty: bool,
}

impl<'source, C: OriginalGeometryProjection> OriginalGeometryPreparation<'source, C> {
    /// Bind one current source to its immutable original without preparing either mask or ancestry.
    pub(super) const fn new(source: &'source C, original: &'source OriginalSource) -> Self {
        Self {
            source,
            original,
            selection: std::cell::OnceCell::new(),
            native: std::cell::OnceCell::new(),
            chart_roots: std::cell::OnceCell::new(),
            point_loci: std::cell::OnceCell::new(),
            reuse_lookups: true,
        }
    }

    /// A one-off projection keeps the ordinary walk instead of building a lookup directory.
    #[cfg(test)]
    fn single_query(source: &'source C, original: &'source OriginalSource) -> Self {
        Self {
            reuse_lookups: false,
            ..Self::new(source, original)
        }
    }

    /// Same-current owner whose masks and native IDs this phase may lend.
    pub(super) const fn source(&self) -> &'source C {
        self.source
    }

    /// Immutable original whose geometry intent the phase interprets.
    pub(super) const fn original(&self) -> &'source OriginalSource {
        self.original
    }

    /// Borrow closed geometric liveness, or established emptiness, without native ancestry.
    pub(super) fn selection(&self) -> Result<Option<&CellSelection>> {
        let selection = self.closed_selection()?;
        Ok(selection.nonempty.then_some(&selection.cells))
    }

    fn closed_selection(&self) -> Result<&PreparedGeometrySelection> {
        self.selection.get_or_try_init(|| {
            same_authority(self.source, self.original)?;
            #[cfg(test)]
            ProjectionWork::record(|work| &mut work.selections);
            let cells = self.source.closed_geometry_selection()?;
            let nonempty = cells.nodes.iter().any(|&selected| selected)
                || cells.spans.iter().any(|&selected| selected)
                || cells.faces.iter().any(|&selected| selected);
            Ok(PreparedGeometrySelection { cells, nonempty })
        })
    }

    /// Collect same-current native uses only when the requested geometry law needs them.
    pub(super) fn native_domain(&self) -> Result<&OriginalNativeDomain<'source>> {
        self.native.get_or_try_init(|| {
            OriginalNativeDomain::collect_selected(
                self.source,
                self.original,
                &self.closed_selection()?.cells,
            )
        })
    }

    /// Lend native lookup candidates only when this phase can reuse their preparation.
    ///
    /// Root normalization independently requests native ancestry when its
    /// geometry law requires it, including for a single query.
    pub(super) fn native_lookup_domain(&self) -> Result<Option<&OriginalNativeDomain<'source>>> {
        if self.reuse_lookups {
            self.native_domain().map(Some)
        } else {
            Ok(None)
        }
    }

    /// Reuse genuine point occurrences through this phase's closed selection.
    ///
    /// Isolated original points require no native interval ancestry. Points on
    /// original carriers compose their occurrences with the same native domain.
    /// Unresolved Cartesian nodes retain the ordinary matcher's Root nominees.
    /// Incomplete angular occurrence correspondence retains the ordinary walk;
    /// missing interval clocks retain their carrier-name candidates.
    /// Constant edges lend the same point-locus candidate family for every
    /// parameter. Their distinct original clocks still pass through the ordinary
    /// correspondence matcher and never borrow genuine Point clock equivalence.
    pub(super) fn point_locus_cells(
        &self,
        root: RootId,
    ) -> Result<Option<(Vec<usize>, Vec<usize>)>> {
        if !self.reuse_lookups || !points::supports_root(self.original.catalog().source_root(root))?
        {
            return Ok(None);
        }
        let facts = self.point_loci.get_or_try_init(|| {
            points::collect(self.source, self.original, &self.closed_selection()?.cells)
        })?;
        facts
            .as_ref()
            .map(|facts| facts.cells(self, root))
            .transpose()
    }

    /// Lend original Chart contributor nominations without preparing current native ancestry.
    ///
    /// One-off queries retain their ordinary walk. A reusable phase indexes only
    /// immutable contributor names; actual input, replay and clock checks remain
    /// with original-geometry correspondence and Chart-circle normalization.
    pub(super) fn chart_root_spans(&self, root: RootId) -> Result<Option<&[usize]>> {
        let OriginalSource::Chart(original) = self.original else {
            return Ok(None);
        };
        if !self.reuse_lookups {
            return Ok(None);
        }
        let roots = self.chart_roots.get_or_try_init(|| -> Result<_> {
            let mut roots = std::collections::BTreeMap::<RootId, Vec<usize>>::new();
            for span in 0..original.span_count() {
                #[cfg(test)]
                ProjectionWork::record(|work| &mut work.chart_candidates);
                let dart = u32::try_from(span)
                    .map_err(|_| crate::error::ResourceError::SizeOverflow)?
                    .checked_mul(2)
                    .ok_or(crate::error::ResourceError::SizeOverflow)?;
                for (root, _) in original.source_intervals(dart)? {
                    let spans = roots.entry(root).or_default();
                    if spans.last() != Some(&span) {
                        spans.push(span);
                    }
                }
            }
            Ok(roots)
        })?;
        Ok(Some(roots.get(&root).map_or(&[], Vec::as_slice)))
    }
}

/// Stack-only native parameter evaluation, without a target operation.
struct NativeParameterSampler<'source, C: ?Sized> {
    source: &'source C,
    span: usize,
    sampling: SpanSampling,
    parameter: &'source SourceSampleParameter,
}

impl<C: RegionSource + ?Sized> SourceSiteSampler for NativeParameterSampler<'_, C> {
    fn sample_xy(&self) -> Result<Point> {
        let [x, y] = self.sample_exact_xy()?;
        Ok(Point::new_raw_xy(x.round()?, y.round()?))
    }

    fn sample_exact_xy(&self) -> Result<[ExactRational; 2]> {
        if let SourceSampleParameter::AxisContact(contact) = self.parameter {
            if self.span != contact.span || !matches!(self.sampling, SpanSampling::Native) {
                return Err(crate::geometry::GeometryErrorKind::message(
                    "axis contact requires its certified native span",
                ));
            }
            return Ok(contact.coordinates.as_ref().clone());
        }
        let dart = try_forward_dart(self.span)?;
        let parameter = self.parameter.parameter();
        let root = match self.sampling {
            SpanSampling::Original(root) => Some(root),
            SpanSampling::Native | SpanSampling::Guard => None,
        };
        super::sample_original_fraction(self.source, dart, root, parameter)
    }
}

/// One evaluator which retains either a genuine event or a numerical sampler.
///
/// Both variants lend their own positioning evidence; an event recipe is not
/// reconstructed by rounding a numerical parameter onto an endpoint label.
enum ParameterSampler<Event, Numerical> {
    Event(Event),
    Numerical(Numerical),
}

impl<Event: SourceSiteSampler, Numerical: SourceSiteSampler> SourceSiteSampler
    for ParameterSampler<Event, Numerical>
{
    fn geometry_use_identity(&self) -> super::sampling::GeometryUseIdentity {
        match self {
            Self::Event(sampler) => sampler.geometry_use_identity(),
            Self::Numerical(sampler) => sampler.geometry_use_identity(),
        }
    }

    fn visit_geometry_uses(
        &self,
        visit: &mut dyn FnMut(&dyn SourceSiteSampler) -> std::ops::ControlFlow<()>,
    ) -> Result<std::ops::ControlFlow<()>> {
        match self {
            Self::Event(sampler) => sampler.visit_geometry_uses(visit),
            Self::Numerical(sampler) => sampler.visit_geometry_uses(visit),
        }
    }

    fn sample_xy(&self) -> Result<Point> {
        match self {
            Self::Event(sampler) => sampler.sample_xy(),
            Self::Numerical(sampler) => sampler.sample_xy(),
        }
    }

    fn sample_exact_xy(&self) -> Result<[ExactRational; 2]> {
        match self {
            Self::Event(sampler) => sampler.sample_exact_xy(),
            Self::Numerical(sampler) => sampler.sample_exact_xy(),
        }
    }

    fn positioning(&self) -> SourcePositioning<'_> {
        match self {
            Self::Event(sampler) => sampler.positioning(),
            Self::Numerical(sampler) => sampler.positioning(),
        }
    }
}

/// Ordinary current-view sampling, retaining its existing genuine site recipes.
///
/// Derived/sewn sources override the RegionSource method with their canonical
/// per-use evaluator and all-use positioning facts. The ordinary path owns no
/// extra per-node state or allocation.
pub(super) fn parameter_sampler<'source, C: RegionSource + ?Sized>(
    source: &'source C,
    span: usize,
    sampling: SpanSampling,
    parameter: &'source SourceSampleParameter,
) -> impl SourceSiteSampler + 'source {
    parameter.event().map_or_else(
        || {
            ParameterSampler::Numerical(NativeParameterSampler {
                source,
                span,
                sampling,
                parameter,
            })
        },
        |end| ParameterSampler::Event(source.site_sampler(source.span_endpoint(span, end))),
    )
}

#[cfg(test)]
#[expect(
    clippy::panic_in_result_fn,
    reason = "assertions in test-only helpers report failed checks while Result propagates setup errors"
)]
mod tests {
    use super::super::{MappedRegion, RegionImage, SourceView};
    use super::*;
    use crate::crs::GeodesicMetric;
    use crate::geographic::GeographicFrame;
    use crate::geometry::space::DirectedRegionAdmission;
    use crate::geometry::space_conversion::ConversionPrecision;
    use crate::geometry::topology::SelectedChartCut;
    use crate::geometry::{CoordinateAxes, ExpansionBudget, SourceArcContext, TopologyDomain};

    #[test]
    fn exact_stations_do_not_merge_when_their_native_labels_coincide() {
        let third = ExactRational::one()
            .try_quotient(&ExactRational::from_f64(3.0))
            .unwrap();
        let later = third
            .try_add(&ExactRational::from_f64(2.0_f64.powi(-60)))
            .unwrap();
        assert_eq!(third.round().unwrap(), later.round().unwrap());
        let event = SourceSampleParameter::endpoint(true, third.clone());
        let numerical = SourceSampleParameter::numerical(later);
        assert!(
            event
                .compare_in_traversal(&numerical, true)
                .unwrap()
                .is_lt()
        );
        assert!(
            event
                .compare_in_traversal(&numerical, false)
                .unwrap()
                .is_gt()
        );
        assert_eq!(event.event(), Some(true));
        assert_eq!(numerical.event(), None);
        let same_value = SourceSampleParameter::numerical(third);
        assert_ne!(
            event.compare_in_traversal(&same_value, true).unwrap(),
            std::cmp::Ordering::Equal
        );
    }

    #[test]
    fn numerical_station_does_not_acquire_endpoint_records() {
        let start = SourceSampleParameter::endpoint(false, ExactRational::zero());
        let station = start
            .between(
                &SourceSampleParameter::endpoint(true, ExactRational::one()),
                0.5,
            )
            .unwrap();
        assert_eq!(station.event(), None);
        assert_eq!(station.parameter(), &ExactRational::from_f64(0.5));
    }

    /// Attach a real node destination without another port, request or charge.
    fn inspect_existing_node<C: OriginalGeometryProjection>(
        source: &C,
        original: &OriginalSource,
        address: &OriginalGeometryLocation,
    ) -> Result<RegionImage> {
        let mut destinations = Vec::new();
        let status = source.visit_original_geometry(
            original,
            address,
            |_| None,
            |destination| {
                destinations.push(destination);
                Ok(())
            },
        )?;
        assert!(matches!(status, OriginalSampleProjection::Complete));
        assert!(!destinations.is_empty());
        assert!(
            destinations
                .iter()
                .all(|destination| matches!(destination, ProjectedSourceLocation::Node { .. })),
            "a residual point must not acquire a fabricated source span"
        );
        let context = SourceArcContext::<GeodesicMetric>::cartesian();
        let precision = ConversionPrecision::Metric {
            tolerance: 0.01,
            metric: crate::crs::ResolvedMetric::COORDINATE,
        };
        let mut budget = ExpansionBudget::new("source geometry", "generated records");
        let mut mapped = MappedRegion::native_source_chart(
            source,
            GeographicFrame::crs84(),
            CoordinateAxes::XY,
            &context,
            &precision,
            &mut budget,
        )?;
        let points = mapped.image.points().to_vec();
        let request_counts = mapped
            .image
            .request_rows()
            .iter()
            .map(|row| row.requests.len())
            .collect::<Vec<_>>();
        let before = mapped.budget.used();
        let progress = mapped.insert_original_geometry(original, std::slice::from_ref(address))?;
        assert!(
            progress.advanced(),
            "the new immutable node binding is logical progress"
        );
        assert!(!progress.geometry_changed());
        assert!(!mapped.has_pending_original_geometry());
        let samples = original_samples(
            mapped.complex,
            mapped.image.span_images(),
            &mapped.image.original_intents,
            original,
        )?;
        assert!(samples.locations.contains(address));
        assert!(samples.unresolved_locations.is_empty());
        let repeat = mapped.insert_original_geometry(original, std::slice::from_ref(address))?;
        assert!(!repeat.advanced(), "the same node intent is idempotent");
        assert_eq!(
            mapped.image.points(),
            points,
            "attaching intent does not execute or replace a coordinate"
        );
        assert_eq!(
            mapped
                .image
                .request_rows()
                .iter()
                .map(|row| row.requests.len())
                .collect::<Vec<_>>(),
            request_counts,
            "geometry intent supplies no extra original field request"
        );
        assert_eq!(mapped.budget.used(), before);
        let image = mapped.suspend();
        let observations = original_observations(source, &image, original, address)?;
        assert!(matches!(
            observations.correspondence,
            OriginalSampleProjection::Complete
        ));
        assert!(
            !observations.ports.is_empty(),
            "the genuine node has an existing observed port"
        );
        for (port, position) in observations.ports {
            assert_eq!(position, &points[port]);
        }
        Ok(image)
    }

    #[test]
    fn an_original_isolated_root_point_keeps_its_existing_port_and_intent() {
        let mut work = ExpansionBudget::for_input("source geometry", "original");
        let original = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[crate::io::parse_wkt("POINT ZM(1 2 11 23)").unwrap()],
            &mut work,
        )
        .unwrap();
        let OriginalSource::Planar(source) = &original else {
            panic!("the original point uses its Cartesian native owner");
        };
        let view = SourceView::Native(std::sync::Arc::clone(source));
        inspect_existing_node(&view, &original, &OriginalGeometryLocation::Root {
            root: RootId::try_from(0_usize).unwrap(),
            parameter: ExactRational::zero(),
        })
        .unwrap();
    }

    #[test]
    fn exact_native_and_root_recipes_share_one_interior_station_without_losing_either() {
        let mut work = ExpansionBudget::for_input("source aliases", "original");
        let original = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[crate::io::parse_wkt("LINESTRING ZM(0 0 11 7,3 1 17 9)").unwrap()],
            &mut work,
        )
        .unwrap();
        let OriginalSource::Planar(source) = &original else {
            panic!("the exact straight carrier belongs to its Cartesian source");
        };
        let source = SourceView::Native(std::sync::Arc::clone(source));
        let half = ExactRational::from_f64(0.5);
        let addresses = [
            OriginalGeometryLocation::NativeSpan {
                span: 0,
                parameter: half.clone(),
            },
            OriginalGeometryLocation::Root {
                root: RootId::try_from(0_usize).unwrap(),
                parameter: half,
            },
        ];
        assert_eq!(
            source.original_geometry(&addresses[0]).unwrap(),
            [1.5, 0.5].map(ExactRational::from_f64)
        );
        assert_eq!(
            source.original_geometry(&addresses[0]).unwrap(),
            source.original_geometry(&addresses[1]).unwrap()
        );
        for (reverse, separate_calls) in [(false, false), (true, false), (false, true)] {
            let mut addresses = addresses.clone();
            if reverse {
                addresses.reverse();
            }
            let context = SourceArcContext::<GeodesicMetric>::cartesian();
            let precision = ConversionPrecision::Metric {
                tolerance: 0.01,
                metric: crate::crs::ResolvedMetric::COORDINATE,
            };
            let mut budget = ExpansionBudget::for_input("source aliases", "samples");
            let mut mapped = MappedRegion::native_source_chart(
                &source,
                GeographicFrame::crs84(),
                CoordinateAxes::XYZM,
                &context,
                &precision,
                &mut budget,
            )
            .unwrap();
            let before = mapped.image.points().len();
            let requests = mapped.image.request_rows().len();
            let checkpoint = mapped.image.checkpoint();
            let changed = if separate_calls {
                let first = mapped
                    .insert_original_geometry(&original, &addresses[..1])
                    .unwrap();
                let second = mapped
                    .insert_original_geometry(&original, &addresses[1..])
                    .unwrap();
                assert!(
                    !second.geometry_changed(),
                    "an existing exact station is not executed twice"
                );
                first.geometry_changed() || second.geometry_changed()
            } else {
                mapped
                    .insert_original_geometry(&original, &addresses)
                    .unwrap()
                    .geometry_changed()
            };
            assert!(changed, "the new exact station changes the current image");
            assert_eq!(mapped.image.points().len(), before.wrapping_add(1));
            assert_eq!(
                mapped.image.request_rows().len(),
                requests.wrapping_add(1),
                "attaching the second recipe adds no field request row"
            );
            assert_eq!(
                mapped.image.span(0).unwrap().samples.len(),
                3,
                "the exact incidence owner must not receive a zero-length duplicate chord"
            );
            let samples = original_samples(
                mapped.complex,
                mapped.image.span_images(),
                &mapped.image.original_intents,
                &original,
            )
            .unwrap();
            assert!(
                addresses
                    .iter()
                    .all(|address| samples.locations.contains(address))
            );
            assert!(
                !mapped
                    .insert_original_geometry(&original, &addresses)
                    .unwrap()
                    .advanced()
            );
            mapped.image.restore(checkpoint).unwrap();
            assert!(
                mapped.has_pending_original_geometry(),
                "discarding a bound port keeps its required original intent"
            );
            assert!(
                mapped
                    .image
                    .original_intents
                    .port_addresses(before)
                    .next()
                    .is_none(),
                "an optional rollback cannot retain a discarded port identity"
            );
            mapped
                .insert_original_geometry(&original, &addresses)
                .unwrap();
            assert!(!mapped.has_pending_original_geometry());
            assert_eq!(mapped.image.points().len(), before.wrapping_add(1));
            let image = mapped.suspend();
            let first = original_observations(&source, &image, &original, &addresses[0]).unwrap();
            let second = original_observations(&source, &image, &original, &addresses[1]).unwrap();
            assert!(matches!(
                first.correspondence,
                OriginalSampleProjection::Complete
            ));
            assert!(matches!(
                second.correspondence,
                OriginalSampleProjection::Complete
            ));
            assert_eq!(first.ports.len(), 1);
            assert_eq!(second.ports.len(), 1);
            assert_eq!(
                first.ports[0].0, second.ports[0].0,
                "both immutable recipes resolve to the SAME actual observed port"
            );
        }
    }

    #[test]
    fn a_nondegenerate_original_edge_restricted_to_a_point_keeps_its_node_intent() {
        use super::super::window::WindowSource;
        use crate::geometry::Bounds;
        let mut work = ExpansionBudget::for_input("source geometry", "original");
        let original = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[crate::io::parse_wkt("LINESTRING(0 0,3 3)").unwrap()],
            &mut work,
        )
        .unwrap();
        let OriginalSource::Planar(source) = &original else {
            panic!("the original line uses its Cartesian native owner");
        };
        let restricted = WindowSource::build_windows(
            std::sync::Arc::clone(source),
            &[Bounds::new_raw(1.0, 0.0, 2.0, 1.0)],
            &source.conversion_selection(),
        )
        .unwrap();
        let view = SourceView::Native(restricted);
        inspect_existing_node(&view, &original, &OriginalGeometryLocation::Root {
            root: RootId::try_from(0_usize).unwrap(),
            parameter: ExactRational::one()
                .try_quotient(&ExactRational::from_f64(3.0))
                .unwrap(),
        })
        .unwrap();
    }

    #[test]
    fn a_plain_window_native_span_residual_lends_its_actual_port_but_not_excluded_ends() {
        use super::super::window::WindowSource;
        use crate::geometry::Bounds;

        let mut work = ExpansionBudget::for_input("source geometry", "original");
        let original = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[crate::io::parse_wkt("LINESTRING(0 2,2 0)").unwrap()],
            &mut work,
        )
        .unwrap();
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let restricted = WindowSource::build_windows(
            std::sync::Arc::clone(source),
            &[Bounds::new_raw(0.0, 0.0, 1.0, 1.0)],
            &source.conversion_selection(),
        )
        .unwrap();
        let view = SourceView::Native(restricted);
        let image =
            inspect_existing_node(&view, &original, &OriginalGeometryLocation::NativeSpan {
                span: 0,
                parameter: ExactRational::from_f64(0.5),
            })
            .unwrap();
        let excluded = OriginalGeometryLocation::NativeSpan {
            span: 0,
            parameter: ExactRational::zero(),
        };
        let observations = original_observations(&view, &image, &original, &excluded).unwrap();
        assert!(matches!(
            observations.correspondence,
            OriginalSampleProjection::Complete
        ));
        assert!(
            observations.ports.is_empty(),
            "the original endpoint is genuinely excluded, unlike the retained residual"
        );
    }

    /// Exercise the real image and correspondence, retaining originals on readback.
    fn inspect_original_recipes<C: OriginalGeometryProjection>(
        source: &C,
        original: &OriginalSource,
        addresses: &[OriginalGeometryLocation; 2],
        expected_longitudes: [f64; 2],
        original_policy: bool,
    ) -> Result<[OriginalGeometryLocation; 2]> {
        let context = SourceArcContext::<GeodesicMetric>::cartesian();
        let precision = ConversionPrecision::Metric {
            tolerance: 0.01,
            metric: crate::crs::ResolvedMetric::COORDINATE,
        };
        let mut budget = ExpansionBudget::new("source geometry", "generated records");
        let mut mapped = MappedRegion::native_source_chart(
            source,
            GeographicFrame::crs84(),
            CoordinateAxes::XY,
            &context,
            &precision,
            &mut budget,
        )?;
        let mut uses = Vec::new();
        source.visit_original_geometry(
            original,
            &addresses[0],
            |_| None,
            |location| {
                if let ProjectedSourceLocation::Span { span, .. } = location {
                    uses.push(span);
                }
                Ok(())
            },
        )?;
        assert!(!uses.is_empty(), "the chosen original survives this view");
        if original_policy {
            let root = addresses
                .iter()
                .find_map(|address| match address {
                    OriginalGeometryLocation::Root { root, .. } => Some(*root),
                    OriginalGeometryLocation::NativeSpan { .. }
                    | OriginalGeometryLocation::CoordinateCircleWall { .. } => None,
                })
                .expect("this scenario supplies an original angular recipe");
            for &span in &uses {
                let nodes = source.span_nodes(span);
                let mut parameters = [ExactRational::zero(), ExactRational::zero()];
                for (side, node) in nodes.into_iter().enumerate() {
                    parameters[side] = match source.original_endpoints(node, root)? {
                        [true, false] => ExactRational::zero(),
                        [false, true] => ExactRational::one(),
                        _ => panic!("the initial whole span has both genuine original endpoints"),
                    };
                }
                // Use the existing constructor with actual endpoint provenance;
                // only the initial sampler policy differs, not the source graph.
                let ports = mapped.span_ports(span);
                mapped.image.store_span(
                    span,
                    super::super::SpanImage::new(SpanSampling::Original(root), ports, parameters),
                );
            }
        } else {
            for &span in &uses {
                assert!(matches!(
                    mapped.image.span(span).unwrap().sampling,
                    SpanSampling::Native
                ));
            }
        }
        mapped.insert_original_geometry(original, addresses)?;
        let recovered = original_samples(
            mapped.complex,
            mapped.image.span_images(),
            &mapped.image.original_intents,
            original,
        )?;
        for (address, expected) in addresses.iter().zip(expected_longitudes) {
            assert!(
                recovered.locations.contains(address),
                "readback must retain the exact original recipe variant and fraction"
            );
            let mut found = false;
            for image in mapped.image.span_images().iter().flatten() {
                for sample in &image.samples {
                    let port = sample.port;
                    if mapped
                        .image
                        .original_intents
                        .port_addresses(port)
                        .any(|bound| bound == address)
                    {
                        let point = *mapped.image.point(port);
                        // This is evaluation roundoff in degrees, not permission
                        // to merge source geometry or promote a placement hint.
                        let angular_evaluation_allowance_degrees = 1e-12;
                        assert!(
                            (point.x - expected).abs() < angular_evaluation_allowance_degrees,
                            "original recipe longitude {} != {expected}",
                            point.x
                        );
                        found = true;
                    }
                }
                let placed = addresses.each_ref().map(|address| {
                    image.samples.iter().find(|sample| {
                        mapped
                            .image
                            .original_intents
                            .port_addresses(sample.port)
                            .any(|bound| bound == address)
                    })
                });
                if let [Some(a), Some(b)] = placed {
                    assert_ne!(
                        a.parameter.parameter(),
                        b.parameter.parameter(),
                        "different points cannot have the same exact sampler placement"
                    );
                }
            }
            assert!(
                found,
                "the existing image must evaluate each retained intent"
            );
        }
        let before = mapped.image.points().len();
        mapped.insert_original_geometry(original, addresses)?;
        assert_eq!(
            mapped.image.points().len(),
            before,
            "repeated original intent is idempotent"
        );
        Ok(addresses.clone())
    }

    #[test]
    fn chart_circle_root_station_and_junction_keep_native_atom_ancestry() {
        let frame = GeographicFrame::crs84();
        let original = OriginalSource::build_rows(
            TopologyDomain::Chart(frame),
            &[
                crate::io::parse_wkt("LINESTRING ZM(0 0 11 101,30 0 41 131)").unwrap(),
                crate::io::parse_wkt("POINT ZM(15 0 26 116)").unwrap(),
            ],
            &mut ExpansionBudget::new("Chart circle", "original"),
        )
        .unwrap();
        let OriginalSource::Chart(source) = &original else {
            unreachable!()
        };
        let view = SourceView::Native(std::sync::Arc::new(
            SelectedChartCut::open_complete_chart(std::sync::Arc::clone(source)).unwrap(),
        ));
        let root = RootId::from_index(0);
        let span_count = (0..view.span_count())
            .filter(|span| {
                view.source_ranges((*span as u32).wrapping_mul(2))
                    .unwrap()
                    .iter()
                    .any(|(candidate, _)| *candidate == root)
            })
            .count();
        assert!(
            span_count > 1,
            "the actual intermediate input nodes the original equator"
        );
        let context = SourceArcContext::<GeodesicMetric>::cartesian();
        let precision = ConversionPrecision::Metric {
            tolerance: 0.01,
            metric: crate::crs::ResolvedMetric::COORDINATE,
        };
        let mut budget = ExpansionBudget::new("Chart circle", "recordless image");
        let mut mapped = MappedRegion::<_, _>::native_source_chart(
            &view,
            frame,
            CoordinateAxes::XYZM,
            &context,
            &precision,
            &mut budget,
        )
        .unwrap();
        let address = OriginalGeometryLocation::Root {
            root,
            parameter: ExactRational::from_f64(0.25),
        };
        let progress = mapped
            .insert_original_geometry(&original, std::slice::from_ref(&address))
            .unwrap();
        assert!(progress.advanced() && progress.geometry_changed());
        assert!(
            !mapped.has_pending_original_geometry(),
            "another native atom of the same Root must not create inverse debt"
        );
        let observed = original_observations(&view, &mapped.image, &original, &address).unwrap();
        assert!(matches!(
            observed.correspondence,
            OriginalSampleProjection::Complete
        ));
        assert!(!observed.ports.is_empty());
        for (_, point) in observed.ports {
            assert_eq!([point.x, point.y], [7.5, 0.0]);
        }
        let junction = OriginalGeometryLocation::Root {
            root,
            parameter: ExactRational::from_f64(0.5),
        };
        let before = mapped.image.points().len();
        let progress = mapped
            .insert_original_geometry(&original, std::slice::from_ref(&junction))
            .unwrap();
        assert!(progress.advanced());
        assert!(!progress.geometry_changed());
        assert_eq!(
            mapped.image.points().len(),
            before,
            "an original native junction reuses its genuine current node"
        );
        let observed = original_observations(&view, &mapped.image, &original, &junction).unwrap();
        assert!(matches!(
            observed.correspondence,
            OriginalSampleProjection::Complete
        ));
        assert!(!observed.ports.is_empty());
        for (port, point) in observed.ports {
            assert_eq!([point.x, point.y], [15.0, 0.0]);
            let node = mapped.image.live[mapped.image.field_row(port)];
            assert_eq!(
                view.original_endpoints(node, root).unwrap(),
                [false, false],
                "a native atom junction gains no original endpoint record"
            );
        }
    }

    #[test]
    fn a_native_chart_line_alone_does_not_supply_a_root_inverse() {
        let frame = GeographicFrame::crs84();
        let original = OriginalSource::build_rows(
            TopologyDomain::Chart(frame),
            &[crate::io::parse_wkt("LINESTRING(1 0,2 30)").unwrap()],
            &mut ExpansionBudget::new("Chart inverse", "original"),
        )
        .unwrap();
        let OriginalSource::Chart(source) = &original else {
            unreachable!()
        };
        let view = SourceView::Native(std::sync::Arc::new(
            SelectedChartCut::open_complete_chart(std::sync::Arc::clone(source)).unwrap(),
        ));
        let context = SourceArcContext::<GeodesicMetric>::cartesian();
        let precision = ConversionPrecision::Metric {
            tolerance: 0.01,
            metric: crate::crs::ResolvedMetric::COORDINATE,
        };
        let mut budget = ExpansionBudget::new("Chart inverse", "recordless image");
        let mut mapped = MappedRegion::<_, _>::native_source_chart(
            &view,
            frame,
            CoordinateAxes::XY,
            &context,
            &precision,
            &mut budget,
        )
        .unwrap();
        let before = mapped.image.points().len();
        let progress = mapped
            .insert_original_geometry(&original, &[OriginalGeometryLocation::Root {
                root: RootId::from_index(0),
                parameter: ExactRational::from_f64(0.25),
            }])
            .unwrap();
        assert!(!progress.geometry_changed());
        assert_eq!(mapped.image.points().len(), before);
        assert!(mapped.has_pending_original_geometry());
    }

    #[test]
    fn retained_chart_circle_inserts_root_and_native_clocks_without_scalar_floor_credit() {
        use crate::geometry::ordinates::RequestProvenance;

        let frame = GeographicFrame::crs84();
        let input = crate::io::parse_wkt(
            "POLYGON ZM((1 0 11 101,2 0 13 103,2 30 17 107,1 30 19 109,1 0 11 101))",
        )
        .unwrap();
        let input = DirectedRegionAdmission::default().admit(&input).unwrap();
        let original = OriginalSource::build_rows(
            TopologyDomain::Chart(frame),
            &[input],
            &mut ExpansionBudget::new("retained stations", "original"),
        )
        .unwrap();
        let OriginalSource::Chart(source) = &original else {
            unreachable!()
        };
        let view = SourceView::Native(std::sync::Arc::new(
            SelectedChartCut::open_complete_chart(std::sync::Arc::clone(source)).unwrap(),
        ));
        let root = RootId::from_index(3);
        let span = (0..view.span_count())
            .find(|&span| {
                view.source_ranges((span as u32).wrapping_mul(2))
                    .unwrap()
                    .iter()
                    .any(|(candidate, _)| *candidate == root)
            })
            .unwrap();
        let quarter = ExactRational::from_f64(0.25);
        let ends = view
            .span_nodes(span)
            .map(|node| view.source_site(node).unwrap().y);
        let [first, last] = ends;
        let same = crate::geometry::same_topological_coordinate;
        let native_fraction = if same(first, 0.0) && same(last, 30.0) {
            quarter.clone()
        } else {
            assert_eq!(ends, [30.0, 0.0]);
            ExactRational::from_f64(0.75)
        };
        let mut native = None;
        let correspondence = view
            .visit_original_native_intervals((span as u32).wrapping_mul(2), |interval| {
                assert!(
                    native.is_none(),
                    "this fixture has one immutable native carrier"
                );
                native = Some(OriginalGeometryLocation::NativeSpan {
                    span: interval.span(),
                    parameter: interval.at(&native_fraction)?,
                });
                Ok(())
            })
            .unwrap();
        assert!(matches!(correspondence, OriginalSampleProjection::Complete));
        let addresses = [
            OriginalGeometryLocation::Root {
                root,
                parameter: quarter,
            },
            native.unwrap(),
        ];
        let context = SourceArcContext::<GeodesicMetric>::cartesian();
        let precision = ConversionPrecision::Metric {
            tolerance: 0.01,
            metric: crate::crs::ResolvedMetric::COORDINATE,
        };
        let mut budget = ExpansionBudget::new("retained stations", "recordless image");
        let mut mapped = MappedRegion::<_, _>::native_source_chart(
            &view,
            frame,
            CoordinateAxes::XYZM,
            &context,
            &precision,
            &mut budget,
        )
        .unwrap();
        let progress = mapped
            .insert_original_geometry(&original, &addresses)
            .unwrap();
        assert!(progress.advanced() && progress.geometry_changed());
        assert!(!mapped.has_pending_original_geometry());
        let image = mapped.image.span(span).unwrap();
        assert!(matches!(image.sampling, super::super::SpanSampling::Native));
        let mut ports = Vec::new();
        for (address, latitude) in addresses.iter().zip([22.5, 7.5]) {
            let sample = image
                .samples
                .iter()
                .find(|sample| {
                    mapped
                        .image
                        .original_intents
                        .port_addresses(sample.port)
                        .any(|bound| bound == address)
                })
                .expect("each independent clock retains its own current station");
            assert!(sample.parameter.event().is_none());
            let point = view
                .parameter_sampler(span, image.sampling, &sample.parameter)
                .sample_xy()
                .unwrap();
            assert_eq!([point.x, point.y], [1.0, latitude]);
            let actual = *mapped.image.point(sample.port);
            assert_eq!([actual.x, actual.y], [1.0, latitude]);
            let row = mapped.image.port_request_row(sample.port);
            assert_eq!(row.axes, CoordinateAxes::XYZM);
            assert!(!row.requests.is_empty());
            assert!(
                row.requests
                    .iter()
                    .all(|request| { request.provenance() != RequestProvenance::Retained })
            );
            ports.push(sample.port);
        }
        assert_ne!(ports[0], ports[1]);
        let before = mapped.image.points().len();
        let repeated = mapped
            .insert_original_geometry(&original, &addresses)
            .unwrap();
        assert!(!repeated.advanced() && !repeated.geometry_changed());
        assert_eq!(mapped.image.points().len(), before);
        let floor = OriginalGeometryLocation::Root {
            root,
            parameter: ExactRational::from_f64(2.0_f64.powi(-100)),
        };
        let progress = mapped
            .insert_original_geometry(&original, &[floor])
            .unwrap();
        assert!(!progress.geometry_changed());
        assert_eq!(mapped.image.points().len(), before);
        assert!(
            mapped.has_pending_original_geometry(),
            "an interior Root that projects onto the scalar endpoint remains unresolved"
        );
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native spherical source construction"
    )]
    fn spherical_root_latitude_does_not_acquire_an_unrelated_meridian_contact() {
        let frame = GeographicFrame::crs84();
        let original = OriginalSource::build_rows(
            TopologyDomain::Spherical(frame),
            &[
                crate::io::parse_wkt("LINESTRING(1 0,1 30)").unwrap(),
                crate::io::parse_wkt("LINESTRING(0 0,0 7.5,0 30)").unwrap(),
            ],
            &mut ExpansionBudget::new("spherical station", "original"),
        )
        .unwrap();
        let OriginalSource::Spherical(source) = &original else {
            unreachable!()
        };
        let view = SourceView::Native(std::sync::Arc::clone(source));
        let context = SourceArcContext::<GeodesicMetric>::cartesian();
        let precision = ConversionPrecision::Metric {
            tolerance: 0.01,
            metric: crate::crs::ResolvedMetric::COORDINATE,
        };
        let mut budget = ExpansionBudget::new("spherical station", "recordless image");
        let mut mapped = MappedRegion::<_, _>::native_source_chart(
            &view,
            frame,
            CoordinateAxes::XY,
            &context,
            &precision,
            &mut budget,
        )
        .unwrap();
        let address = OriginalGeometryLocation::Root {
            root: RootId::from_index(0),
            parameter: ExactRational::from_f64(0.25),
        };
        let progress = mapped
            .insert_original_geometry(&original, std::slice::from_ref(&address))
            .unwrap();
        assert!(progress.advanced() && progress.geometry_changed());
        assert!(
            !mapped.has_pending_original_geometry(),
            "another meridian's genuine node at this latitude creates no Root debt"
        );
        let observed = original_observations(&view, &mapped.image, &original, &address).unwrap();
        assert!(matches!(
            observed.correspondence,
            OriginalSampleProjection::Complete
        ));
        assert!(!observed.ports.is_empty());
        let angular_evaluation_allowance_degrees = 1e-12;
        for (_, point) in observed.ports {
            assert!((point.x - 1.0).abs() < angular_evaluation_allowance_degrees);
            assert!((point.y - 7.5).abs() < angular_evaluation_allowance_degrees);
        }
        let progress = mapped
            .insert_original_geometry(&original, &[address])
            .unwrap();
        assert!(!progress.advanced() && !progress.geometry_changed());
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native spherical source construction"
    )]
    fn lazy_spherical_insertion_keeps_the_materialized_sampler_clock_and_fields() {
        use super::super::RegionGeometry;
        use crate::geometry::ordinates::RequestProvenance;

        let frame = GeographicFrame::crs84();
        let mut construction = ExpansionBudget::for_input("source clocks", "original records");
        let original = OriginalSource::build_rows(
            TopologyDomain::Spherical(frame),
            &[crate::io::parse_wkt("LINESTRING ZM(0 0 11 7,0 30 41 37)").unwrap()],
            &mut construction,
        )
        .unwrap();
        let OriginalSource::Spherical(native) = &original else {
            unreachable!("the fixture declares a spherical source");
        };
        let root = RootId::try_from(0_usize).unwrap();
        let span = (0..native.span_count())
            .find(|span| {
                native
                    .source_ranges((*span as u32).wrapping_mul(2))
                    .unwrap()
                    .iter()
                    .any(|(candidate, _)| *candidate == root)
            })
            .expect("the original meridian has a native carrier");
        let third = ExactRational::one()
            .try_quotient(&ExactRational::from_f64(3.0))
            .unwrap();
        let addresses = [
            OriginalGeometryLocation::NativeSpan {
                span,
                parameter: third.clone(),
            },
            OriginalGeometryLocation::Root {
                root,
                parameter: third,
            },
        ];
        let [a, b] = native
            .span_nodes(span)
            .map(|node| native.source_site(node).unwrap().y.to_radians());
        let native_latitude = (2.0 * a.sin() + b.sin())
            .atan2(2.0 * a.cos() + b.cos())
            .to_degrees();
        assert!((native_latitude - 10.0).abs() > 0.05);
        let view = SourceView::Native(std::sync::Arc::clone(native));
        let live = (0..view.node_count())
            .map(|node| u32::try_from(node).unwrap())
            .collect::<Vec<_>>();
        let requests = view.request_nodes(&live, CoordinateAxes::XYZM).unwrap();
        let context = SourceArcContext::<GeodesicMetric>::cartesian();
        let precision = ConversionPrecision::Metric {
            tolerance: 0.01,
            metric: crate::crs::ResolvedMetric::COORDINATE,
        };
        let mut budget = ExpansionBudget::new("source clocks", "generated records");
        let mut mapped = MappedRegion::start(
            &view,
            None,
            None,
            RegionGeometry::SourceChart(frame),
            &context,
            &precision,
            &mut budget,
            live,
            requests,
            CoordinateAxes::XYZM,
        )
        .unwrap();
        assert!(
            mapped.image.span(span).is_none(),
            "original intent must arrive before this span is materialized",
        );
        mapped
            .insert_original_geometry(&original, &addresses)
            .unwrap();
        let image = mapped.image.span(span).unwrap();
        let mut ports = Vec::new();
        for (address, expected_latitude) in addresses.iter().zip([native_latitude, 10.0]) {
            let sample = image
                .samples
                .iter()
                .find(|sample| {
                    mapped
                        .image
                        .original_intents
                        .port_addresses(sample.port)
                        .any(|bound| bound == address)
                })
                .expect("the inserted immutable address retains its current station");
            let point = *mapped.image.point(sample.port);
            let replay = view
                .parameter_sampler(span, image.sampling, &sample.parameter)
                .sample_xy()
                .unwrap();
            // Degree evaluation roundoff; the two clocks differ by over 0.05°.
            let angular_evaluation_allowance_degrees = 1e-12;
            assert!((point.y - expected_latitude).abs() < angular_evaluation_allowance_degrees);
            assert!((replay.y - expected_latitude).abs() < angular_evaluation_allowance_degrees);
            let row = mapped.image.port_request_row(sample.port);
            assert_eq!(row.axes, CoordinateAxes::XYZM);
            assert!(!row.requests.is_empty());
            assert!(row.requests.iter().all(|request| {
                request.root() == root
                    && matches!(request.provenance(), RequestProvenance::Projected(_))
            }));
            ports.push(sample.port);
        }
        assert_ne!(
            ports[0], ports[1],
            "the native ray-third and original angular-third retain distinct fields",
        );
        let recovered = original_samples(
            &view,
            mapped.image.span_images(),
            &mapped.image.original_intents,
            &original,
        )
        .unwrap();
        assert!(
            addresses
                .iter()
                .all(|address| recovered.locations.contains(address))
        );
        assert!(recovered.unresolved_locations.is_empty());
        assert!(!mapped.has_pending_original_geometry());
    }

    #[rstest::rstest]
    #[case::meridian_forward("LINESTRING ZM(0 -30 11 100,0 30 31 200)", 1, false)]
    #[case::meridian_reverse("LINESTRING ZM(0 30 11 100,0 -30 31 200)", 1, true)]
    #[case::equator_forward("LINESTRING ZM(-30 0 11 100,30 0 31 200)", 0, false)]
    #[case::equator_reverse("LINESTRING ZM(30 -0 11 100,-30 -0 31 200)", 0, true)]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native spherical source construction"
    )]
    fn partial_coordinate_circle_requests_do_not_clamp_into_a_retained_source(
        #[case] wkt: &str,
        #[case] axis: usize,
        #[case] reversed: bool,
    ) {
        let frame = GeographicFrame::crs84();
        let window = |lower, upper| {
            if axis == 1 {
                crate::geometry::Bounds::new_raw(-1.0, lower, 1.0, upper)
            } else {
                crate::geometry::Bounds::new_raw(lower, -1.0, upper, 1.0)
            }
        };
        let mut construction = ExpansionBudget::for_input("source geometry", "original meridian");
        let original = OriginalSource::build_rows(
            TopologyDomain::Spherical(frame),
            &[crate::io::parse_wkt(wkt).unwrap()],
            &mut construction,
        )
        .unwrap();
        let OriginalSource::Spherical(source) = &original else {
            unreachable!("the source model is explicitly spherical");
        };
        let context = SourceArcContext::<GeodesicMetric>::cartesian();
        let precision = ConversionPrecision::Metric {
            tolerance: 0.01,
            metric: crate::crs::ResolvedMetric::COORDINATE,
        };
        let restricted = std::sync::Arc::new(
            super::super::spherical_window::SphericalWindowSource::build(
                std::sync::Arc::clone(source),
                &[window(-20.0, 20.0)],
                CoordinateAxes::XYZM,
                &context,
                &precision,
                &mut construction,
            )
            .unwrap(),
        );
        let view = SourceView::Native(restricted);
        let root = RootId::try_from(0_usize).unwrap();
        for sampling in [SpanSampling::Native, SpanSampling::Original(root)] {
            for (numerator, denominator, present) in [
                (1, 12, false),
                (11, 12, false),
                (1, 6, true),
                (5, 6, true),
                (1, 3, true),
                (2, 3, true),
            ] {
                let address = OriginalGeometryLocation::Root {
                    root,
                    parameter: ExactRational::from_f64(f64::from(numerator))
                        .try_quotient(&ExactRational::from_f64(f64::from(denominator)))
                        .unwrap(),
                };
                let mut destinations = Vec::new();
                let state = view
                    .visit_original_geometry(
                        &original,
                        &address,
                        |_| Some(sampling),
                        |location| {
                            destinations.push(location);
                            Ok(())
                        },
                    )
                    .unwrap();
                assert!(matches!(state, OriginalSampleProjection::Complete));
                assert_eq!(
                    !destinations.is_empty(),
                    present,
                    "the partial root at {numerator}/{denominator} retains its actual current domain"
                );
                if denominator == 6 {
                    assert!(
                        destinations.iter().all(|location| matches!(
                            location,
                             ProjectedSourceLocation::Span { parameter, .. } if parameter.event().is_none()
                        )),
                        "a retained boundary fraction is not an original endpoint record"
                    );
                    if matches!(sampling, SpanSampling::Original(_)) {
                        let expected = if (numerator == 1) == reversed {
                            20.0
                        } else {
                            -20.0
                        };
                        for location in &destinations {
                            let ProjectedSourceLocation::Span {
                                span,
                                sampling,
                                parameter,
                                ..
                            } = location
                            else {
                                unreachable!()
                            };
                            let point = view
                                .parameter_sampler(*span, *sampling, parameter)
                                .sample_exact_xy()
                                .unwrap();
                            assert_eq!(point[axis], ExactRational::from_f64(expected));
                        }
                    }
                }
            }
        }
        let keeps_original_end = reversed;
        let retained_end = SourceView::Native(std::sync::Arc::new(
            super::super::spherical_window::SphericalWindowSource::build(
                std::sync::Arc::clone(source),
                &[window(-30.0, 20.0)],
                CoordinateAxes::XYZM,
                &context,
                &precision,
                &mut construction,
            )
            .unwrap(),
        ));
        for sampling in [SpanSampling::Native, SpanSampling::Original(root)] {
            for end in [false, true] {
                let address = OriginalGeometryLocation::Root {
                    root,
                    parameter: if end {
                        ExactRational::one()
                    } else {
                        ExactRational::zero()
                    },
                };
                let mut destinations = Vec::new();
                let state = retained_end
                    .visit_original_geometry(
                        &original,
                        &address,
                        |_| Some(sampling),
                        |location| {
                            destinations.push(location);
                            Ok(())
                        },
                    )
                    .unwrap();
                assert!(matches!(state, OriginalSampleProjection::Complete));
                if end == keeps_original_end {
                    assert!(!destinations.is_empty());
                    for location in destinations {
                        let ProjectedSourceLocation::Node { node, .. } = location else {
                            panic!("a genuinely retained original endpoint keeps its source node");
                        };
                        assert!(
                            retained_end.original_endpoints(node, root).unwrap()[usize::from(end)]
                        );
                        let literal = retained_end
                            .retained_endpoint_source(node, root, end)
                            .unwrap()
                            .expect("a retained original record keeps its own input");
                        assert_eq!(literal.z(), Some(if end { 31.0 } else { 11.0 }));
                        assert_eq!(literal.m(), Some(if end { 200.0 } else { 100.0 }));
                        if axis == 0 && reversed {
                            assert_eq!(
                                literal.y.to_bits(),
                                (-0.0_f64).to_bits(),
                                "geometric equator identity does not rewrite literal field input"
                            );
                        }
                    }
                } else {
                    assert!(destinations.is_empty());
                }
            }
        }
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri cannot execute native spherical source construction"
    )]
    fn spherical_original_recipes_survive_sampler_choice_restriction_and_replacement() {
        let frame = GeographicFrame::crs84();
        let shape = crate::io::parse_wkt("LINESTRING(0 0,30 0)").unwrap();
        let mut construction = ExpansionBudget::for_input("source geometry", "original records");
        let original = OriginalSource::build_rows(
            TopologyDomain::Spherical(frame),
            &[shape],
            &mut construction,
        )
        .unwrap();
        let OriginalSource::Spherical(source) = &original else {
            unreachable!("the source model is explicitly spherical");
        };
        let root = RootId::try_from(0_usize).unwrap();
        let span = (0..source.span_count())
            .find(|span| {
                source
                    .source_ranges((*span as u32).wrapping_mul(2))
                    .unwrap()
                    .iter()
                    .any(|(candidate, _)| *candidate == root)
            })
            .expect("the original angular arc has a native carrier");
        let third = ExactRational::one()
            .try_quotient(&ExactRational::from_f64(3.0))
            .unwrap();
        let addresses = [
            OriginalGeometryLocation::NativeSpan {
                span,
                parameter: third.clone(),
            },
            OriginalGeometryLocation::Root {
                root,
                parameter: third,
            },
        ];
        let [start, end] = source
            .span_nodes(span)
            .map(|node| source.source_site(node).unwrap());
        let (start_sin, start_cos) = start.x.to_radians().sin_cos();
        let (end_sin, end_cos) = end.x.to_radians().sin_cos();
        // Independent ray-blend longitude for weights2:1. The root's angular
        // fraction is ten degrees, regardless of the native carrier direction.
        let native_longitude = (2.0 * start_sin + end_sin)
            .atan2(2.0 * start_cos + end_cos)
            .to_degrees();
        assert!((native_longitude - 10.0).abs() > 0.05);
        let context = SourceArcContext::<GeodesicMetric>::cartesian();
        let precision = ConversionPrecision::Metric {
            tolerance: 0.01,
            metric: crate::crs::ResolvedMetric::COORDINATE,
        };
        let restricted = std::sync::Arc::new(
            super::super::spherical_window::SphericalWindowSource::build(
                std::sync::Arc::clone(source),
                &[crate::geometry::Bounds::new_raw(2.0, -1.0, 28.0, 1.0)],
                CoordinateAxes::XY,
                &context,
                &precision,
                &mut construction,
            )
            .unwrap(),
        );
        for (original_policy, reverse) in
            [(false, false), (false, true), (true, false), (true, true)]
        {
            let (intent, expected) = if reverse {
                ([addresses[1].clone(), addresses[0].clone()], [
                    10.0,
                    native_longitude,
                ])
            } else {
                (addresses.clone(), [native_longitude, 10.0])
            };
            let view = SourceView::Native(std::sync::Arc::clone(source));
            let recovered =
                inspect_original_recipes(&view, &original, &intent, expected, original_policy)
                    .unwrap();
            let view = SourceView::Native(std::sync::Arc::clone(&restricted));
            let recovered =
                inspect_original_recipes(&view, &original, &recovered, expected, false).unwrap();
            // Fresh whole view replaces the restricted one; no old span ID,
            // placement hint or target coordinate is carried into this image.
            let view = SourceView::Native(std::sync::Arc::clone(source));
            inspect_original_recipes(&view, &original, &recovered, expected, original_policy)
                .unwrap();
        }
    }
}
