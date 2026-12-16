//! Source-linked operation obligations before literal target admission.
//!
//! An unresolved operation retains its original complete support cover. Consumers
//! discharge it in their actual coordinate representation; neither a source face
//! germ nor a sampled target drawing supplies missing domain or side facts.

use std::collections::BTreeSet;
use std::sync::Arc;

use super::super::RequestedImage;
use super::{
    ConversionPrecision, FieldDemand, GeodesicMetric, MappedGeographicReference, PlanarSource,
    RegionAccounts, RegionMapping, RegionReference, RegionSource, RegionSourceSeed, RegionalSite,
    RetainedSphericalSource, SelectedChartComplex, SelectedChartCut, SelectedRegionSource,
    SourceArcContext, SourceView, SpaceCoordinateRequest, TargetAdmission,
};
use crate::error::{Error, Result};
use crate::geometry::graph::{
    ArealLayout, CellSelection, CellTopology as _, SourceCell, selected_layout, try_forward_dart,
};
use crate::geometry::{Bounds, CoordinateAxes, OriginalSource, SourceEnvelope, TopologyDomain};

mod corridors;
mod full_spherical;
mod grid;
mod interior;
mod observed;
mod selection;
mod windows;

/// Admission requested by an unmapped source, before any target table exists.
pub(super) enum RequestedAdmission {
    /// Geometry is admitted; activated independent field demand remains separate.
    Known(TargetAdmission),
    /// Every retained geometry and field-eligibility XY sampler is admitted.
    ///
    /// Original Z records still execute independently through the held resolver.
    Complete(TargetAdmission),
    /// Domain, continuity and image-side facts still need actual-map admission.
    Deferred(SourceObligations),
}

/// A completed source admission or owned source-only replacement instructions.
pub(super) enum SourceAdmission {
    Admitted(TargetAdmission),
    Replace {
        replacement: super::source_view::SourceReplacement,
        admission: RequestedAdmission,
    },
    /// Rebuild current-bank source obligations after a strict input restriction.
    Reinspect {
        replacement: super::source_view::SourceReplacement,
    },
}

/// The current source and its selected geometry, target reference, and independent field demand.
pub(super) struct RegionAdmissionInput<'a, C> {
    /// Current original or strictly restricted native source view.
    pub(super) source: &'a SourceView<C>,
    /// Selected geometry in the current source's native cell namespace.
    pub(super) layout: &'a super::SelectedLayout,
    /// Target orientation and occupied-face facts for this same selection.
    pub(super) reference: &'a RegionReference,
    /// Independent original field obligations, if the consumer requests them.
    pub(super) fields: Option<&'a super::field_interest::PolygonFieldInterest>,
}

/// The only admission step that can spend generation credit is building a
/// native restriction. Keep that loan with the constructor, not the controller.
type PrepareWindows<'a, C> =
    dyn FnMut(&C, &[Bounds]) -> Result<Option<super::source_view::SourceRestrictionDrawing>> + 'a;

/// Discharge source obligations before the mapper executes the selected live sites.
///
/// The representation-specific geometry is a sampling capability, not an eager
/// image table. The source controller can inspect authentic directed approaches
/// and replace the requested support before an undefined off-window vertex could
/// be executed. Initial mapping starts only for the admitted source.
pub(super) fn admit_requested<C, G, Accounts>(
    requested: RequestedAdmission,
    input: RegionAdmissionInput<'_, C>,
    coordinates: &SpaceCoordinateRequest<'_>,
    requested_image: &RequestedImage,
    geometry: G,
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    precision: &ConversionPrecision,
    budget: &mut Accounts,
) -> Result<SourceAdmission>
where
    C: RegionSource,
    G: RegionMapping<Error = Error>,
    Accounts: RegionAccounts,
{
    let RegionAdmissionInput {
        source,
        layout,
        reference,
        fields,
    } = input;
    if let RequestedImage::Bounded(windows) = requested_image
        && windows.is_empty()
    {
        let admission = empty_image_admission(coordinates.target_domain());
        if source.node_count() == 0
            && source.span_count() == 0
            && matches!(layout.areal, ArealLayout::Empty)
        {
            return Ok(SourceAdmission::Admitted(empty_current_admission(
                coordinates.target_domain(),
                reference,
            )));
        }
        // An explicitly empty request excludes geometry AND field interest.
        // Retain the original authority/catalog, but retire every old live site
        // before any native execution, even when the original is foreign Full.
        let empty = super::source_view::DerivedBankView::build(source.native_source(), |_| {
            Ok(super::source_view::BankAssembly::disjoint(Vec::new()))
        })?;
        return Ok(SourceAdmission::Replace {
            replacement: super::source_view::SourceReplacement::Drawing(empty.into_drawing()),
            admission: RequestedAdmission::Complete(admission),
        });
    }
    if matches!(requested_image, RequestedImage::Whole)
        && layout.points.is_empty()
        && layout.lines.is_empty()
        && matches!(&layout.areal, ArealLayout::Empty)
        && fields.is_none_or(super::field_interest::PolygonFieldInterest::is_empty)
    {
        let admission = empty_image_admission(coordinates.target_domain());
        if source.node_count() == 0 && source.span_count() == 0 {
            return Ok(SourceAdmission::Admitted(empty_current_admission(
                coordinates.target_domain(),
                reference,
            )));
        }
        // Actual selected emptiness includes both geometry and field demand.
        // Retire any unselected source/reference before target execution.
        let empty = super::source_view::DerivedBankView::build(source.native_source(), |_| {
            Ok(super::source_view::BankAssembly::disjoint(Vec::new()))
        })?;
        return Ok(SourceAdmission::Replace {
            replacement: super::source_view::SourceReplacement::Drawing(empty.into_drawing()),
            admission: RequestedAdmission::Complete(admission),
        });
    }
    let obligations = match requested {
        RequestedAdmission::Complete(admission) => return Ok(SourceAdmission::Admitted(admission)),
        RequestedAdmission::Known(geometry) => {
            if matches!(requested_image, RequestedImage::Whole)
                && !native_field_grid_pending(source, coordinates, fields)?
                && match fields {
                    Some(fields) => fields_defined(source, coordinates, fields)?,
                    None => true,
                }
            {
                return Ok(SourceAdmission::Admitted(geometry));
            }
            SourceObligations::Fields { geometry }
        },
        RequestedAdmission::Deferred(obligations) => obligations,
    };
    obligations.admit(
        input,
        coordinates,
        requested_image,
        &geometry,
        precision,
        &mut |native, windows| {
            native.prepare_source_windows(windows, CoordinateAxes::XY, context, precision, budget)
        },
    )
}

/// Give original field linework's grid partition actor its first preparation pass.
///
/// A domain-only field loan can cover a defined jump; it does not replace the
/// existing actor's source cut/bank construction. Already-derived sources retain
/// their issued partitions and proceed through their current-use laws.
fn native_field_grid_pending<C: RegionSource>(
    source: &SourceView<C>,
    coordinates: &SpaceCoordinateRequest<'_>,
    fields: Option<&super::field_interest::PolygonFieldInterest>,
) -> Result<bool> {
    if !matches!(source, SourceView::Native(_))
        || !matches!(source.source_catalog().domain, TopologyDomain::Cartesian)
        || !matches!(coordinates.target_domain(), TopologyDomain::Cartesian)
        || fields.is_none_or(super::field_interest::PolygonFieldInterest::is_empty)
    {
        return Ok(false);
    }
    if let Some(no_grids) = coordinates.no_grid_stages()? {
        no_grids.check()?;
        Ok(false)
    } else {
        Ok(true)
    }
}

/// Execute actual required sites without promoting their successful prefixes.
///
/// This is a source-admission action only for a Whole request: a bounded
/// request must first exclude off-window uses. A terminal error on one of
/// these selected or independently demanded sites remains an ordinary native
/// failure. Successful sites, even all of them, do not establish interior,
/// continuity, side or field-correspondence obligations. `None` geometry
/// preserves an existing geometry admission while field work continues.
fn observe_required_sites<C: RegionSource>(
    source: &SourceView<C>,
    geometry: Option<&super::SelectedLayout>,
    probes: &mut observed::AdmissionProbes<'_, '_>,
    fields: Option<&super::field_interest::PolygonFieldInterest>,
) -> Result<()> {
    if let Some(layout) = geometry {
        probes.observe_required_role(source, Some(layout), fields, DemandRole::Geometry)?;
    }
    probes.observe_required_role(source, geometry, fields, DemandRole::Field)?;
    Ok(())
}

/// Observe one source-issued interior of every selected native span.
///
/// A terminal failure on an authentic Whole-source use is actionable. Success,
/// a source-resolution plateau, or unavailable placement is not a domain proof.
fn observe_required_span_interiors<C: RegionSource>(
    source: &SourceView<C>,
    layout: &super::SelectedLayout,
    probes: &mut observed::AdmissionProbes<'_, '_>,
) -> Result<()> {
    use super::source_location::SourceSampleParameter;
    use super::source_placement::SourceInterior;

    if !matches!(source, SourceView::Native(_)) {
        return Ok(());
    }
    let mut selected = vec![false; source.span_count()];
    for walk in &layout.lines {
        for &dart in walk.darts() {
            *selected
                .get_mut((dart / 2) as usize)
                .expect("selected layout darts belong to the current source") = true;
        }
    }
    if let ArealLayout::Boundaries(walks) = &layout.areal {
        for (_, walk) in walks {
            for &dart in walk.darts() {
                *selected
                    .get_mut((dart / 2) as usize)
                    .expect("selected layout darts belong to the current source") = true;
            }
        }
    }
    for (span, selected) in selected.into_iter().enumerate() {
        if !selected {
            continue;
        }
        let dart = try_forward_dart(span)?;
        if source.proof_only_span(dart) {
            continue;
        }
        let Some(primary) = super::source_span_primary(source, dart)? else {
            continue;
        };
        let (sampling, [first, last]) = super::source_span_sampling(source, dart, Some(primary))?;
        let first = SourceSampleParameter::Event {
            end: false,
            parameter: first,
        };
        let last = SourceSampleParameter::Event {
            end: true,
            parameter: last,
        };
        let SourceInterior::Station(station) = source.source_interval_station(
            dart,
            sampling,
            [&first, &last],
            &crate::geometry::ExactRational::from_f64(0.5),
        )?
        else {
            continue;
        };
        let sampler = source.parameter_sampler(span, sampling, &station);
        super::sampling::try_for_each_geometry_use(&sampler, |leaf| {
            probes.observe_required_interior(source, layout, leaf.sample_xy()?)
        })?;
    }
    Ok(())
}

/// Name an actual current source site usable to observe the held native path.
///
/// Bounded work keeps its role and source node with a failed terminal outcome
/// until requested-image restriction decides whether that use is retained.
fn selected_source_seed<C: RegionSource>(
    source: &SourceView<C>,
    layout: &super::SelectedLayout,
    fields: Option<&super::field_interest::PolygonFieldInterest>,
) -> Result<Option<(DemandRole, u32, crate::geometry::Point)>> {
    use super::sampling::SourceSiteSampler as _;

    let selected = super::domain::selected_seed_node(source, layout)
        .map(|node| (DemandRole::Geometry, node))
        .or_else(|| {
            fields.and_then(|fields| {
                fields
                    .spans
                    .first()
                    .map(|field| (DemandRole::Field, source.span_endpoint(field.span, false)))
                    .or_else(|| {
                        fields
                            .points
                            .first()
                            .map(|field| (DemandRole::Field, field.node))
                    })
            })
        });
    selected
        .map(|(role, node)| Ok((role, node, source.site_sampler(node).sample_xy()?)))
        .transpose()
}

/// Independently qualify extra field geometry without a WORLD point prerequisite.
fn fields_defined<C: RegionSource>(
    source: &SourceView<C>,
    coordinates: &SpaceCoordinateRequest<'_>,
    fields: &super::field_interest::PolygonFieldInterest,
) -> Result<bool> {
    if fields.is_empty() {
        return Ok(true);
    }
    if coordinates.is_coordinate_identity()
        && source.source_catalog().domain == coordinates.target_domain()
    {
        // The unchanged native model already admitted every original carrier,
        // including poles/aliases and unselected linework. Physical identity
        // in that SAME model needs no literal-XY sheet or endpoint-box proof.
        // Original Z records retain their independent execution contract.
        return Ok(true);
    }
    if matches!(
        coordinates.target_domain(),
        TopologyDomain::Chart(_) | TopologyDomain::Spherical(_)
    ) {
        return geographic_fields_defined(source, coordinates, fields);
    }
    if let Some(boxes) = SourceObligations::demand_boxes(&[], source, coordinates, Some(fields))?
        && observed::field_boxes_defined(coordinates, boxes.iter().map(|&bounds| (bounds, None)))?
    {
        return Ok(true);
    }
    let mut nodes = FieldNodeCovers::new(source, fields);
    let members = nodes.members.iter().copied().collect::<Vec<_>>();
    for (node, polygon) in members {
        let Some(covers) = nodes.node(node, polygon)? else {
            return Ok(false);
        };
        if !observed::field_boxes_defined(coordinates, covers.iter().map(|&bounds| (bounds, None)))?
        {
            return Ok(false);
        }
    }
    let spans = fields
        .spans
        .iter()
        .map(|field| field.span)
        .collect::<std::collections::BTreeSet<_>>();
    for span in spans {
        if !field_span_interval_defined(source, coordinates, span)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Qualify independent geographic field inputs in their actual source spellings.
fn geographic_fields_defined<C: RegionSource>(
    source: &SourceView<C>,
    coordinates: &SpaceCoordinateRequest<'_>,
    fields: &super::field_interest::PolygonFieldInterest,
) -> Result<bool> {
    let mut boxes = Vec::new();
    let mut observations = Vec::new();
    let mut nodes = FieldNodeCovers::new(source, fields);
    let members = nodes.members.iter().copied().collect::<Vec<_>>();
    for (node, polygon) in members {
        let Some(covers) = nodes.node(node, polygon)?.map(<[Bounds]>::to_vec) else {
            return Ok(false);
        };
        let Some(inputs) = nodes.node_inputs(node, polygon)? else {
            return Ok(false);
        };
        debug_assert_eq!(
            covers.len(),
            inputs.len(),
            "one cover per authentic field input"
        );
        for (bounds, &point) in covers.into_iter().zip(inputs) {
            boxes.push(bounds);
            observations.push(coordinates.observe_sample(point)?);
        }
    }
    for field in &fields.spans {
        let span = field.span;
        let Some(bounds) = field_span_interval_cover(source, span)? else {
            return Ok(false);
        };
        let Some(inputs) = nodes.node_inputs(source.span_endpoint(span, false), field.polygon)?
        else {
            return Ok(false);
        };
        let Some(&point) = inputs.iter().find(|&&point| point_in_bounds(point, bounds)) else {
            return Ok(false);
        };
        boxes.push(bounds);
        observations.push(coordinates.observe_sample(point)?);
    }
    if boxes.is_empty() {
        return Ok(true);
    }
    observed::field_boxes_defined(
        coordinates,
        boxes.iter().copied().zip(observations.iter().map(Some)),
    )
}

/// Keep the native drawing whenever an exact independent site binds a
/// source face. Even an occupied face is usable: require its precise host,
/// not just an occupied candidate. In particular a complement can include
/// both poles. A face germ alone never establishes this fact.
pub(super) fn select_geographic_sphere<'map, 'request>(
    source: Arc<RetainedSphericalSource>,
    axes: CoordinateAxes,
    coordinates: &'map SpaceCoordinateRequest<'request>,
    field_demand: FieldDemand,
) -> Result<SelectedRegionSource<'map, 'request>> {
    let layout = source.selected_layout();
    if matches!(layout.areal, ArealLayout::Boundaries(_))
        && let Some(proof) = coordinates.coordinate_surface_regularity()?
    {
        if let TopologyDomain::Spherical(frame) = coordinates.target_domain()
            && let Some(map_normal) = proof.normal_map()?
            && let Some((face, source_ray)) = source.open_face_ray()?
        {
            let ray = map_normal(source_ray);
            let mut seed = spherical_seed(source, layout, axes, coordinates, field_demand)?;
            let site = RegionalSite::SourceFace {
                ray,
                hint: frame.point_from_spherical_direction(ray)?,
                rank: seed.reference.cells().canonical_face(face),
            };
            qualify_surface(&mut seed, MappedGeographicReference::Regional {
                site,
                map_reversed: proof.reversed()?,
            })?;
            return Ok(SelectedRegionSource::Spherical(seed));
        }
        // A Chart needs its own angular drawing. For other surface walks
        // without an exact ray image, retain the full computational walls.
        let drawing = super::WindowDrawing::build_windows(Arc::clone(&source), &[])?;
        let selection = drawing.geometry_selection()?;
        let layout = selected_layout(&drawing, &selection);
        let reference = RegionReference::spherical(&drawing, &layout)?;
        let obligations =
            SourceObligations::new(&OriginalSource::Spherical(Arc::clone(&source)), selection)?;
        let mut seed = RegionSourceSeed::deferred(
            drawing,
            layout,
            reference,
            obligations,
            axes,
            coordinates,
            field_demand,
        )?;
        let anchor = MappedGeographicReference::ClosedWall {
            anchor_wall: seed
                .reference
                .anchor_wall()
                .expect("closed source retains its computational anchor"),
            map_reversed: proof.reversed()?,
        };
        if qualify_surface(&mut seed, anchor)? {
            return Ok(SelectedRegionSource::SphericalAtlas(seed));
        }
    }
    spherical_seed(source, layout, axes, coordinates, field_demand)
        .map(SelectedRegionSource::Spherical)
}

/// The physical surface proof never grants numerical domain. Leave unproved
/// use domains with the ordinary source-admission controller.
fn qualify_surface<C: RegionSource>(
    seed: &mut RegionSourceSeed<'_, '_, C>,
    anchor: MappedGeographicReference,
) -> Result<bool> {
    let fields = &seed.recipients.fields;
    if !full_surface_uses_defined(
        &seed.complex,
        &seed.reference,
        seed.coordinates,
        (!fields.is_empty()).then_some(fields),
    )? {
        return Ok(false);
    }
    seed.admission = RequestedAdmission::Complete(match seed.coordinates.target_domain() {
        TopologyDomain::Chart(frame) => TargetAdmission::Chart { frame, anchor },
        TopologyDomain::Spherical(frame) => TargetAdmission::Spherical { frame, anchor },
        TopologyDomain::Cartesian => {
            unreachable!("geographic surface proof requires geographic target")
        },
    });
    Ok(true)
}

/// Qualify every retained source use independently of a whole-surface law.
fn full_surface_uses_defined<C: RegionSource>(
    source: &SourceView<C>,
    reference: &RegionReference,
    coordinates: &SpaceCoordinateRequest<'_>,
    fields: Option<&super::field_interest::PolygonFieldInterest>,
) -> Result<bool> {
    use super::sampling::SourceSiteSampler as _;
    use super::source_location::SourceSampleParameter;

    if !matches!(source, SourceView::Native(_)) {
        return Ok(false);
    }
    if let Some(fields) = fields
        && !fields_defined(source, coordinates, fields)?
    {
        return Ok(false);
    }
    let mut boxes = Vec::new();
    let mut observations = Vec::new();
    for (span, role) in reference.roles().iter().enumerate() {
        if matches!(role, super::ProofSpan::Omitted) {
            continue;
        }
        let dart = try_forward_dart(span)?;
        if source.proof_only_span(dart) {
            // Computational walls have no original evaluation intent. Their
            // geometry belongs to the separately established whole-surface law.
            continue;
        }
        // Pure computational walls have no original clock. Ask for the same
        // native sampler as the mapper; a coincident original keeps its root.
        let primary = super::source_span_primary(source, dart)?;
        let (sampling, [first, last]) = super::source_span_sampling(source, dart, primary)?;
        let first = SourceSampleParameter::endpoint(false, first);
        let last = SourceSampleParameter::endpoint(true, last);
        let Some(bounds) =
            source.source_interval_coordinate_cover(dart, sampling, [&first, &last])?
        else {
            return Ok(false);
        };
        let point = source
            .parameter_sampler(span, sampling, &first)
            .sample_xy()?;
        boxes.push(bounds);
        observations.push(coordinates.observe_sample(point)?);
    }
    for node in 0..source.node_count() {
        let node = u32::try_from(node).map_err(|_| crate::error::ResourceError::SizeOverflow)?;
        if reference.cells().signature.vertex_host(node).is_none() {
            continue;
        }
        let Some(bounds) = seed_positioning_cover(source, node)? else {
            return Ok(false);
        };
        boxes.push(bounds);
        observations.push(coordinates.observe_sample(source.site_sampler(node).sample_xy()?)?);
    }
    // The global bijection supplies continuity, common injectivity and
    // orientation on the physical surface. What remains for each retained
    // sampler, as for independent field inputs, is ordinary execution over
    // its complete literal cover. A single injective longitude chart would
    // incorrectly reject two spellings of the same physical seam.
    observed::field_boxes_defined(
        coordinates,
        boxes.into_iter().zip(observations.iter().map(Some)),
    )
}

/// An empty regional source image has no occupied target pole or exterior.
const fn empty_image_admission(domain: TopologyDomain) -> TargetAdmission {
    match domain {
        TopologyDomain::Cartesian => TargetAdmission::RegionalPlane {
            reverse_native: false,
        },
        TopologyDomain::Chart(frame) => TargetAdmission::Chart {
            frame,
            anchor: MappedGeographicReference::ExcludedPole(crate::geographic::GeodeticPole::North),
        },
        TopologyDomain::Spherical(frame) => TargetAdmission::Spherical {
            frame,
            anchor: MappedGeographicReference::ExcludedPole(crate::geographic::GeodeticPole::North),
        },
    }
}

/// Preserve a current source's actual known-exterior reference for empty output.
const fn empty_current_admission(
    domain: TopologyDomain,
    reference: &RegionReference,
) -> TargetAdmission {
    if matches!(domain, TopologyDomain::Cartesian)
        && reference.cells().signature.exterior_face().is_some()
    {
        TargetAdmission::Plane {
            reverse_native: false,
        }
    } else {
        empty_image_admission(domain)
    }
}

/// Remaining source geometry or independently activated field-eligibility work.
///
/// The enclosing seed lends the same held request and owns the native topology,
/// recipients and samplers. This payload contains source data only: its covers
/// are not target samples, preimages, or transferable admission evidence.
pub(super) enum SourceObligations {
    /// Geometry and independently activated fields need source admission.
    Inspect {
        /// Complete selected original support, in each envelope's frame.
        support: Vec<SourceEnvelope>,
        /// Actual closed support in the unchanged native owner's namespace.
        ///
        /// Bank masks derive from this authority, not publication walks or
        /// another member's surviving area.
        selection: CellSelection,
    },
    /// Preserve admitted geometry while qualifying additional field geometry.
    ///
    /// This creates no occupied support/member survival and is not a second
    /// coordinate map. The same source controller owns its domain and cuts.
    Fields { geometry: TargetAdmission },
}

/// The source authority served by a named current-piece obligation.
///
/// A field piece does not select a face or require another member to survive.
/// Generated guards remain part of their current geometry piece's complete
/// cover; replacing a source retires these invocation-local names.
#[derive(Clone, Copy, PartialEq, Eq)]
enum DemandRole {
    Geometry,
    Field,
}

impl DemandRole {
    const fn label(self) -> &'static str {
        match self {
            Self::Geometry => "geometry",
            Self::Field => "field",
        }
    }
}

/// One current source cover and the role requiring its coordinate facts.
#[derive(Clone, Copy)]
struct DemandPiece {
    role: DemandRole,
    /// Operation-local slot in this role's current cover directory.
    ordinal: usize,
    bounds: Bounds,
}

/// One complete current source piece against one requested target window.
#[derive(Clone, Copy)]
struct CoverTask {
    piece: DemandPiece,
    target_index: usize,
    target: Bounds,
    /// Current source interval that issued this geometry piece, when known.
    angular: Option<usize>,
}

/// Discharged source-cover work. An unavailable cover supplies no such proof.
#[derive(Clone, Copy)]
enum PiecePreimage {
    /// No retained point in this piece can reach the requested window.
    Empty,
    /// All contributing points lie within this source window.
    Window(Bounds),
}

impl PiecePreimage {
    /// Retain only the part of the qualified outer cover inside this piece.
    fn restricted(bounds: Option<Bounds>, piece: Bounds) -> Self {
        bounds
            .and_then(|bounds| intersect_bounds(bounds, piece))
            .map_or(Self::Empty, Self::Window)
    }
}

/// One current source piece against a contiguous run in the target directory.
#[derive(Clone)]
struct CoverRun {
    piece: DemandPiece,
    targets: std::ops::Range<usize>,
    /// Index into this attempt's source interval directory, never a source ID.
    angular: Option<usize>,
}

impl CoverRun {
    const fn single(task: CoverTask) -> Self {
        Self {
            piece: task.piece,
            targets: task.target_index..task.target_index.wrapping_add(1),
            angular: task.angular,
        }
    }
}

/// One complete angular source use and its refinable recipe, when it has one.
struct AngularUse {
    bounds: Bounds,
    interval: Option<AngularInterval>,
}

/// How the initial source-use directory entered this bounded attempt.
#[derive(Clone, Copy)]
enum AngularBasis {
    /// A known aggregate may be refined to these initial source uses.
    Aggregate { bounds: Bounds, initial: usize },
    /// Initial geometry pieces already name the recovered source uses.
    Recovered,
}

/// Initial complete source uses and later refinements in one current view.
struct AngularUses {
    basis: AngularBasis,
    uses: Vec<AngularUse>,
}

/// Operation-local source-use preparation, including an unavailable result.
enum AngularPreparation {
    Unprepared,
    Unavailable,
    Ready(AngularUses),
}

/// Original source recipe limits retained only while this source view is current.
#[derive(Clone)]
struct AngularInterval {
    dart: u32,
    sampling: super::SpanSampling,
    limits: [super::source_location::SourceSampleParameter; 2],
}

/// One current field carrier interval, shared by the named original members.
struct FieldInterval {
    span: usize,
    polygons: Vec<usize>,
    sampling: super::SpanSampling,
    limits: [super::source_location::SourceSampleParameter; 2],
    phase: FieldIntervalPhase,
}

/// Whether this exact field interval has a currently useful source action.
enum FieldIntervalPhase {
    Ready,
    Stalled,
}

/// One actual source split, retaining an unresolved sibling when necessary.
enum FieldIntervalSplit {
    Progress {
        covers: [Option<Bounds>; 2],
        remaining: Option<FieldInterval>,
    },
    Stalled(FieldInterval),
}

/// A required fact not discharged by the actions already executed.
///
/// These retain the actual source role, piece and requested target window.
/// They do not mean disjointness, unsupported input or permission to publish.
enum PendingDemand {
    /// A current selected geometry envelope could not lend a complete cover.
    ///
    /// `None` means the current source has no envelope directory; otherwise the
    /// index names the unresolved entry in that invocation-local directory.
    CurrentGeometryCover(Option<usize>),
    /// An independently demanded current field span lacks a complete cover.
    CurrentFieldSpan { span: usize, polygon: usize },
    /// A source-refined field span whose remaining interval still needs a cover.
    FieldInterval(FieldInterval),
    /// An independently demanded current field point lacks a complete cover.
    CurrentFieldPoint { node: u32, polygon: usize },
    /// An existing banked source needs a source-owned restriction transition.
    CurrentBankRestriction,
    /// Held directional laws remain unavailable after independent work advanced.
    SourceCovers {
        tasks: Vec<CoverRun>,
        remaining: BoundedDemandWork,
    },
    /// Actual source actions have already declined these unchanged tasks.
    StalledSourceCovers {
        tasks: Vec<CoverRun>,
        remaining: BoundedDemandWork,
    },
    /// Successful bounded preimages retained while another obligation is missing.
    RetainedWindows(Vec<Bounds>),
    /// Actual terminal error of an unqualified bounded source seed.
    ///
    /// The current source node and its role must be restricted before deciding
    /// whether this failure belongs to the requested image. It is never an
    /// absence proof or an earlier successful phase promoted to target XY.
    /// AdmissionProbes retains the authentic failed execution for this attempt;
    /// this duty names only the source use whose exclusion remains unresolved.
    FailedSeed { role: DemandRole, node: u32 },
    /// Retained source windows still need a common bank or source restriction.
    WindowBank(Vec<Bounds>),
    /// Whole geometry is admitted on this view while independent fields remain.
    ///
    /// Any source-linked anchor retires with the current view on replacement.
    GeometryQualified(TargetAdmission),
    /// Whole-source geometry and field pieces still need a compatible bank/side.
    WholeBank(Vec<DemandPiece>),
}

impl PendingDemand {
    /// Whole geometry already admitted on the current source view.
    const fn qualified_geometry(&self) -> Option<TargetAdmission> {
        match self {
            Self::GeometryQualified(admission) => Some(*admission),
            Self::CurrentGeometryCover(_)
            | Self::CurrentFieldSpan { .. }
            | Self::FieldInterval(_)
            | Self::CurrentFieldPoint { .. }
            | Self::CurrentBankRestriction
            | Self::SourceCovers { .. }
            | Self::StalledSourceCovers { .. }
            | Self::RetainedWindows(_)
            | Self::FailedSeed { .. }
            | Self::WindowBank(_)
            | Self::WholeBank(_) => None,
        }
    }
}

/// Bounded source-cover work retained across real admission actions.
///
/// Every step consumes one named source-piece/target-window pair, recording
/// either a complete finite-success exclusion/retained window or its missing
/// source-cover fact. Completed work is not discarded when a later piece needs
/// another source or coordinate action. No source/view IDs survive replacement.
struct BoundedDemandWork {
    pieces: Vec<DemandPiece>,
    /// Source-use recipes and their qualified initial aggregate, if prepared.
    angular_uses: AngularPreparation,
    targets: Vec<Bounds>,
    next_piece: usize,
    next_target: usize,
    /// Strictly smaller source pieces awaiting their own held cover query.
    refinements: Vec<CoverRun>,
    /// Unavailable source-cover facts, retained while independent work advances.
    unresolved: Vec<CoverRun>,
    /// Unchanged facts for which current source actions have already declined.
    stalled: Vec<CoverRun>,
    /// Unique complete preimage windows, stored once by their binary64 bounds.
    windows: std::collections::BTreeSet<[u64; 4]>,
}

/// Result of one named bounded source-cover action.
enum CoverStep {
    /// A task was consumed, retaining either its proof or its unresolved fact.
    Advanced,
    /// Every named piece/window pair has been consumed.
    Finished,
}

impl BoundedDemandWork {
    /// Resume the same bounded attempt for newly covered independent field work.
    fn resume_field_work(pending: &mut Vec<PendingDemand>, targets: &[Bounds]) -> Self {
        let stalled = pending
            .iter()
            .position(|demand| matches!(demand, PendingDemand::StalledSourceCovers { .. }));
        let mut work = stalled.map_or_else(
            || Self {
                pieces: Vec::new(),
                angular_uses: AngularPreparation::Unprepared,
                targets: targets.to_vec(),
                next_piece: 0,
                next_target: 0,
                refinements: Vec::new(),
                unresolved: Vec::new(),
                stalled: Vec::new(),
                windows: BTreeSet::new(),
            },
            |index| {
                let PendingDemand::StalledSourceCovers {
                    tasks,
                    mut remaining,
                } = pending.remove(index)
                else {
                    unreachable!("the selected pending action is stalled source covers");
                };
                remaining.stalled.extend(tasks);
                remaining
            },
        );
        while let Some(index) = pending
            .iter()
            .position(|demand| matches!(demand, PendingDemand::RetainedWindows(_)))
        {
            let PendingDemand::RetainedWindows(windows) = pending.remove(index) else {
                unreachable!("the selected pending action is retained windows");
            };
            for window in windows {
                work.retain_preimage(PiecePreimage::Window(window));
            }
        }
        work
    }

    /// Consume exactly one complete current-piece/requested-window obligation.
    #[cfg(test)]
    fn advance(&mut self, coordinates: &SpaceCoordinateRequest<'_>) -> Result<CoverStep> {
        self.advance_with(|task| Self::query_cover(coordinates, task))
    }

    /// Keep each conditional preimage attached to its corresponding actual input.
    fn advance_observed<C: RegionSource>(
        &mut self,
        source: &SourceView<C>,
        layout: &super::SelectedLayout,
        coordinates: &SpaceCoordinateRequest<'_>,
        fields: Option<&super::field_interest::PolygonFieldInterest>,
        obligations: &SourceObligations,
        probes: &mut observed::AdmissionProbes<'_, '_>,
    ) -> Result<CoverStep> {
        self.advance_with(|task| {
            if let Some(result) = Self::query_cover(coordinates, task)? {
                return Ok(Some(result));
            }
            obligations.nominate_piece_inputs(source, layout, fields, task.piece, probes)?;
            probes.piece_preimage(source, layout, fields, task.piece, task.target)
        })
    }

    /// Advance the retained cursor with the available complete preimage owner.
    fn advance_with(
        &mut self,
        mut query: impl FnMut(CoverTask) -> Result<Option<PiecePreimage>>,
    ) -> Result<CoverStep> {
        let task = if let Some(mut run) = self.refinements.pop() {
            let target_index = run.targets.start;
            run.targets.start = run.targets.start.wrapping_add(1);
            let piece = run.piece;
            let angular = run.angular;
            if !run.targets.is_empty() {
                self.refinements.push(run);
            }
            CoverTask {
                piece,
                target_index,
                target: *self
                    .targets
                    .get(target_index)
                    .expect("a refinement retains a target from this bounded request"),
                angular,
            }
        } else {
            let Some(&piece) = self.pieces.get(self.next_piece) else {
                return Ok(CoverStep::Finished);
            };
            let target_index = self.next_target;
            let target = *self
                .targets
                .get(self.next_target)
                .expect("bounded admission has a nonempty requested window list");
            self.next_target = self.next_target.wrapping_add(1);
            if self.next_target == self.targets.len() {
                self.next_target = 0;
                self.next_piece = self.next_piece.wrapping_add(1);
            }
            CoverTask {
                piece,
                target_index,
                target,
                angular: match &self.angular_uses {
                    AngularPreparation::Ready(uses)
                        if matches!(&uses.basis, AngularBasis::Recovered)
                            && matches!(piece.role, DemandRole::Geometry) =>
                    {
                        Some(piece.ordinal)
                    },
                    AngularPreparation::Unprepared
                    | AngularPreparation::Unavailable
                    | AngularPreparation::Ready(_) => None,
                },
            }
        };
        if let Some(window) = query(task)? {
            self.retain_preimage(window);
            return Ok(CoverStep::Advanced);
        }
        // Refine only when the held coordinate owner actually discharges at
        // least one strict child. Two unavailable children would be the same
        // missing fact, not progress or a reason to loop unconditionally.
        let Some(children) = split_cover_task(task) else {
            self.defer(task);
            return Ok(CoverStep::Advanced);
        };
        let [first, last] = children;
        let first_result = query(first)?;
        let last_result = query(last)?;
        if first_result.is_none() && last_result.is_none() {
            self.defer(task);
            return Ok(CoverStep::Advanced);
        }
        for (child, result) in [(first, first_result), (last, last_result)] {
            match result {
                Some(window) => self.retain_preimage(window),
                None => self.refinements.push(CoverRun::single(child)),
            }
        }
        Ok(CoverStep::Advanced)
    }

    /// Retain consecutive missing targets once for the same exact source piece.
    fn defer(&mut self, task: CoverTask) {
        if let Some(last) = self.unresolved.last_mut()
            && same_demand_piece(last.piece, task.piece)
            && last.angular == task.angular
            && last.targets.end == task.target_index
        {
            last.targets.end = last.targets.end.wrapping_add(1);
        } else {
            self.unresolved.push(CoverRun::single(task));
        }
    }

    /// Distinguish an unavailable law from a proved exclusion and a window.
    fn query_cover(
        coordinates: &SpaceCoordinateRequest<'_>,
        task: CoverTask,
    ) -> Result<Option<PiecePreimage>> {
        coordinates
            .coordinate_source_cover(task.piece.bounds, task.target)?
            .map(|cover| {
                Ok(PiecePreimage::restricted(
                    cover.source_bounds()?,
                    task.piece.bounds,
                ))
            })
            .transpose()
    }

    /// Retain one complete preimage without duplicating an identical window.
    fn retain_preimage(&mut self, preimage: PiecePreimage) {
        if let PiecePreimage::Window(window) = preimage {
            self.windows.insert(source_window_key(window));
        }
    }

    /// Whether an existing source rectangle already retains this complete piece.
    fn retains_piece(&self, piece: Bounds) -> bool {
        if self.windows.contains(&source_window_key(piece)) {
            return true;
        }
        let mut windows = self.windows.iter();
        let Some(window) = windows.next() else {
            return false;
        };
        if windows.next().is_some() {
            return false;
        }
        let [minx, miny, maxx, maxy] = (*window).map(f64::from_bits);
        minx <= piece.minx() && miny <= piece.miny() && piece.maxx() <= maxx && piece.maxy() <= maxy
    }

    /// Transfer retained windows back to ordinary source rectangles.
    fn take_windows(&mut self) -> Vec<Bounds> {
        std::mem::take(&mut self.windows)
            .into_iter()
            .map(|bits| {
                let [minx, miny, maxx, maxy] = bits.map(f64::from_bits);
                Bounds::new_raw(minx, miny, maxx, maxy)
            })
            .collect()
    }

    /// Refine a source interval while retaining its directory with this work.
    fn refine_angular_source_use<C: RegionSource>(
        &mut self,
        source: &SourceView<C>,
        coordinates: &SpaceCoordinateRequest<'_>,
        run: &CoverRun,
    ) -> Result<bool> {
        let mut prepared =
            std::mem::replace(&mut self.angular_uses, AngularPreparation::Unavailable);
        let advanced = if let AngularPreparation::Ready(directory) = &mut prepared {
            SourceObligations::refine_angular_run(
                source,
                coordinates,
                run,
                self,
                &mut directory.uses,
            )
        } else {
            Ok(false)
        };
        self.angular_uses = prepared;
        advanced
    }
}

/// Geometric source windows treat both binary64 zero spellings identically.
fn source_window_key(bounds: Bounds) -> [u64; 4] {
    let bits = |value: f64| if value == 0.0 { 0 } else { value.to_bits() };
    [
        bits(bounds.minx()),
        bits(bounds.miny()),
        bits(bounds.maxx()),
        bits(bounds.maxy()),
    ]
}

/// Piece identity includes the original binary64 bound spellings.
fn same_demand_piece(first: DemandPiece, second: DemandPiece) -> bool {
    first.role == second.role
        && first.ordinal == second.ordinal
        && [
            first.bounds.minx().to_bits(),
            first.bounds.miny().to_bits(),
            first.bounds.maxx().to_bits(),
            first.bounds.maxy().to_bits(),
        ] == [
            second.bounds.minx().to_bits(),
            second.bounds.miny().to_bits(),
            second.bounds.maxx().to_bits(),
            second.bounds.maxy().to_bits(),
        ]
}

/// Split a source cover strictly, keeping the same role and target obligation.
///
/// A binary64 midpoint plateau does not prove exclusion or resolve a domain;
/// the unchanged named demand remains for another source or family action.
fn split_cover_task(task: CoverTask) -> Option<[CoverTask; 2]> {
    split_demand_piece(task.piece).map(|children| children.map(|piece| CoverTask { piece, ..task }))
}

/// Split a closed source piece without changing its role or directory identity.
fn split_demand_piece(piece: DemandPiece) -> Option<[DemandPiece; 2]> {
    let bounds = piece.bounds;
    let x = bounds.minx().midpoint(bounds.maxx());
    let y = bounds.miny().midpoint(bounds.maxy());
    let x_splits = bounds.minx() < x && x < bounds.maxx();
    let y_splits = bounds.miny() < y && y < bounds.maxy();
    let split_x =
        x_splits && (!y_splits || bounds.maxx() - bounds.minx() >= bounds.maxy() - bounds.miny());
    let children = if split_x {
        [
            Bounds::new_raw(bounds.minx(), bounds.miny(), x, bounds.maxy()),
            Bounds::new_raw(x, bounds.miny(), bounds.maxx(), bounds.maxy()),
        ]
    } else if y_splits {
        [
            Bounds::new_raw(bounds.minx(), bounds.miny(), bounds.maxx(), y),
            Bounds::new_raw(bounds.minx(), y, bounds.maxx(), bounds.maxy()),
        ]
    } else {
        return None;
    };
    Some(children.map(|bounds| DemandPiece { bounds, ..piece }))
}

/// A concrete phase of the one pre-start source admission loop.
///
/// Bounded work consumes named pieces in place and carries declined evidence
/// into the source/coordinate action that can resolve it.
#[expect(
    clippy::large_enum_variant,
    reason = "one owned cursor is moved between phases and drained in place; boxing adds an allocation to bounded source admission"
)]
enum AdmissionAction {
    Bounded(BoundedDemandWork),
    Fixed,
    Fields,
    Regular,
    Grid,
    RequiredSites,
    Pending,
}

impl SourceObligations {
    /// Borrow the original owner's existing cover algorithm without rebuilding it.
    fn new(source: &OriginalSource, selection: CellSelection) -> Result<Self> {
        Ok(Self::Inspect {
            support: source.support_envelopes()?,
            selection,
        })
    }

    /// Discharge current source demands before beginning a target image.
    ///
    /// Bounded work consumes each current geometry/field cover against each
    /// requested window, retaining both qualified windows and missing facts.
    /// Whole-source no-cut and independent-field actions use the same held
    /// request. Grid partitioning is a concrete alternate source action, while
    /// actual required-site observations can propagate errors only for Whole.
    /// No successful point or unavailable family query discharges a pending
    /// interior, common-bank, source restriction or field obligation.
    fn admit<C: RegionSource>(
        &self,
        RegionAdmissionInput {
            source,
            layout,
            reference,
            fields,
        }: RegionAdmissionInput<'_, C>,
        coordinates: &SpaceCoordinateRequest<'_>,
        requested_image: &RequestedImage,
        geometry: &dyn corridors::GuardProjection,
        precision: &ConversionPrecision,
        prepare_windows: &mut PrepareWindows<'_, C>,
    ) -> Result<SourceAdmission> {
        if matches!(requested_image, RequestedImage::Whole)
            && matches!(source, SourceView::Native(_))
            && coordinates.is_coordinate_identity()
            && matches!(&layout.areal, ArealLayout::Full)
            && reference
                .occupied_faces()
                .is_some_and(|faces| faces.iter().all(|&face| face))
            && source.source_catalog().domain == coordinates.source_domain()
        {
            let source_frame = match coordinates.source_domain() {
                TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => Some(frame),
                TopologyDomain::Cartesian => None,
            };
            let target = match coordinates.target_domain() {
                TopologyDomain::Chart(frame) if source_frame == Some(frame) => {
                    Some(TargetAdmission::Chart {
                        frame,
                        anchor: MappedGeographicReference::Undivided {
                            map_reversed: false,
                        },
                    })
                },
                TopologyDomain::Spherical(frame) if source_frame == Some(frame) => {
                    Some(TargetAdmission::Spherical {
                        frame,
                        anchor: MappedGeographicReference::Undivided {
                            map_reversed: false,
                        },
                    })
                },
                TopologyDomain::Cartesian
                | TopologyDomain::Chart(_)
                | TopologyDomain::Spherical(_) => None,
            };
            if let Some(target) = target
                && (coordinates.source_domain() == coordinates.target_domain() || fields.is_none())
            {
                // This is an actual full source face on the same physical
                // geographic frame, not an inference from a missing boundary.
                return Ok(SourceAdmission::Admitted(match self {
                    Self::Fields { geometry } => *geometry,
                    Self::Inspect { .. } => target,
                }));
            }
        }
        if matches!(requested_image, RequestedImage::Whole)
            && matches!(source, SourceView::Native(_))
            && let TopologyDomain::Spherical(frame) | TopologyDomain::Chart(frame) =
                coordinates.source_domain()
            && matches!(coordinates.target_domain(), TopologyDomain::Cartesian)
            && matches!(&layout.areal, ArealLayout::Full)
        {
            // Each is an actual selected position of Full. Opposite longitudes
            // expose half-space failures; the represented poles expose actual
            // cylindrical exclusions. Successful samples are never a whole-face
            // certificate.
            for (longitude, latitude) in [
                (-135.0, 0.0),
                (-45.0, 0.0),
                (45.0, 0.0),
                (135.0, 0.0),
                (0.0, -90.0),
                (0.0, 90.0),
            ] {
                let point = frame
                    .point_from_geodesic(crate::geometry::Point::new_raw_xy(longitude, latitude))
                    .map_err(|error| {
                        crate::geometry::GeometryErrorKind::message(error.to_string())
                    })?;
                coordinates
                    .observe_source_execution(point)?
                    .into_outcome()?;
            }
        }
        if matches!(requested_image, RequestedImage::Whole)
            && ((matches!(&layout.areal, ArealLayout::Full)
                && reference
                    .occupied_faces()
                    .is_some_and(|faces| faces.iter().all(|&face| face)))
                || (matches!(&layout.areal, ArealLayout::Empty)
                    && reference.is_undivided()
                    && source.unchanged_spherical_source().is_some()
                    && source.source_catalog().domain == coordinates.source_domain()))
            && let Some(proof) = coordinates.coordinate_surface_regularity()?
            && full_surface_uses_defined(source, reference, coordinates, fields)?
        {
            let anchor = MappedGeographicReference::Undivided {
                map_reversed: proof.reversed()?,
            };
            let admission = match coordinates.target_domain() {
                TopologyDomain::Chart(frame) => Some(TargetAdmission::Chart { frame, anchor }),
                TopologyDomain::Spherical(frame) => {
                    Some(TargetAdmission::Spherical { frame, anchor })
                },
                TopologyDomain::Cartesian => None,
            };
            if let Some(admission) = admission {
                // The physical law owns the whole face; retained source uses
                // have separate domain proofs and keep their execution owner.
                return Ok(SourceAdmission::Admitted(match self {
                    Self::Fields { geometry } => *geometry,
                    Self::Inspect { .. } => admission,
                }));
            }
        }
        if let Some(admission) = self.try_bounded_spherical_full(
            source,
            layout,
            reference,
            coordinates,
            requested_image,
            fields,
        )? {
            return Ok(admission);
        }
        let mut pending = Vec::new();
        let mut probes = observed::AdmissionProbes::new(coordinates);
        let mut grid_tried = false;
        let mut next_field_ordinal = 0_usize;
        let mut action = match requested_image {
            RequestedImage::Whole => AdmissionAction::Fixed,
            RequestedImage::Bounded(targets) => {
                let mut pieces = Vec::new();
                if matches!(source, SourceView::Native(_)) {
                    self.append_geometry_demands(source, coordinates, &mut pieces, &mut pending)?;
                    Self::append_field_demands(source, fields, &mut pieces, &mut pending)?;
                } else {
                    // Enumerate only the current bank's actual geometry and
                    // field covers. Restricting the native owner again would
                    // reinsert retired support and invalidate bank/guard IDs.
                    if !layout.points.is_empty()
                        || !layout.lines.is_empty()
                        || !matches!(&layout.areal, ArealLayout::Empty)
                    {
                        self.append_geometry_demands(
                            source,
                            coordinates,
                            &mut pieces,
                            &mut pending,
                        )?;
                    }
                    Self::append_field_demands(source, fields, &mut pieces, &mut pending)?;
                    pending.push(PendingDemand::CurrentBankRestriction);
                }
                let recovered = self.recover_angular_geometry_demands(
                    source,
                    coordinates,
                    &mut pieces,
                    &mut pending,
                )?;
                let angular_uses = recovered.map_or(AngularPreparation::Unprepared, |uses| {
                    AngularPreparation::Ready(AngularUses {
                        basis: AngularBasis::Recovered,
                        uses,
                    })
                });
                Self::refine_missing_field_spans(source, &mut pieces, &mut pending)?;
                next_field_ordinal = pieces
                    .iter()
                    .filter(|piece| matches!(piece.role, DemandRole::Field))
                    .map(|piece| piece.ordinal)
                    .max()
                    .map_or(0, |ordinal| ordinal.wrapping_add(1));
                AdmissionAction::Bounded(BoundedDemandWork {
                    pieces,
                    angular_uses,
                    targets: targets.to_vec(),
                    next_piece: 0,
                    next_target: 0,
                    refinements: Vec::new(),
                    unresolved: Vec::new(),
                    stalled: Vec::new(),
                    windows: BTreeSet::new(),
                })
            },
        };
        'admission: loop {
            action = match action {
                AdmissionAction::Bounded(mut work) => {
                    // Drain one cursor in place; only its finished evidence
                    // can select the next source-admission action.
                    while matches!(
                        work.advance_observed(
                            source,
                            layout,
                            coordinates,
                            fields,
                            self,
                            &mut probes
                        )?,
                        CoverStep::Advanced
                    ) {}
                    if !work.unresolved.is_empty() {
                        let tasks = std::mem::take(&mut work.unresolved);
                        pending.push(PendingDemand::SourceCovers {
                            tasks,
                            remaining: work,
                        });
                        action = if grid_tried {
                            AdmissionAction::Pending
                        } else {
                            AdmissionAction::Grid
                        };
                        continue;
                    }
                    if !work.stalled.is_empty() {
                        let tasks = std::mem::take(&mut work.stalled);
                        pending.push(PendingDemand::StalledSourceCovers {
                            tasks,
                            remaining: work,
                        });
                        action = AdmissionAction::Pending;
                        continue;
                    }
                    let windows = work.take_windows();
                    if matches!(source, SourceView::Banked(_))
                        && windows.is_empty()
                        && pending.iter().all(|demand| {
                            matches!(
                                demand,
                                PendingDemand::CurrentBankRestriction
                                    | PendingDemand::FailedSeed { .. }
                            )
                        })
                    {
                        let empty = super::source_view::DerivedBankView::build(
                            source.native_source(),
                            |_| Ok(super::source_view::BankAssembly::disjoint(Vec::new())),
                        )?;
                        return Ok(SourceAdmission::Replace {
                            replacement: super::source_view::SourceReplacement::Drawing(
                                empty.into_drawing(),
                            ),
                            admission: RequestedAdmission::Complete(empty_image_admission(
                                coordinates.target_domain(),
                            )),
                        });
                    }
                    if pending.iter().all(|demand| {
                        matches!(
                            demand,
                            PendingDemand::CurrentBankRestriction
                                | PendingDemand::FailedSeed { .. }
                        )
                    }) {
                        // Every geometry and field cover has now been
                        // discharged. Only an observed seed outside
                        // every complete retained source window can
                        // lose its provisional error at this point.
                        let mut index = 0;
                        while let Some(demand) = pending.get(index) {
                            let PendingDemand::FailedSeed { role, node, .. } = demand else {
                                index = index.wrapping_add(1);
                                continue;
                            };
                            if source_seed_excluded(
                                source,
                                coordinates,
                                fields,
                                *role,
                                *node,
                                &windows,
                            )? {
                                pending.remove(index);
                            } else {
                                index = index.wrapping_add(1);
                            }
                        }
                    }
                    if pending.is_empty() {
                        if let RequestedImage::Bounded(targets) = requested_image
                            && let Some(admission) = self.try_current_image(
                                source,
                                layout,
                                reference,
                                coordinates,
                                fields,
                                targets,
                                &mut pending,
                                &mut probes,
                            )?
                        {
                            return Ok(admission);
                        }
                        if let Some(admission) =
                            self.finish_bounded_windows(source, coordinates, &windows, fields)?
                        {
                            return Ok(admission);
                        }
                        if let SourceView::Native(native) = source
                            && let Some(drawing) = prepare_windows(native, &windows)?
                        {
                            // Conditional preimages already selected this
                            // source domain. Inspect its actual guards and
                            // independent fields on the replacement rather
                            // than repeating the declined pure cover law.
                            return Ok(SourceAdmission::Reinspect {
                                replacement: super::source_view::SourceReplacement::NativeDrawing(
                                    drawing,
                                ),
                            });
                        }
                        pending.push(PendingDemand::WindowBank(windows));
                    } else if !windows.is_empty() {
                        pending.push(PendingDemand::RetainedWindows(windows));
                    }
                    if grid_tried {
                        AdmissionAction::Pending
                    } else {
                        AdmissionAction::Grid
                    }
                },
                AdmissionAction::Fixed => {
                    if matches!(self, Self::Inspect { .. }) {
                        if let Some(admission) = self.try_fixed(source, coordinates, fields)? {
                            return Ok(SourceAdmission::Admitted(admission));
                        }
                        if fields.is_some()
                            && let Some(admission) = self.try_fixed(source, coordinates, None)?
                        {
                            pending.push(PendingDemand::GeometryQualified(admission));
                        }
                    }
                    AdmissionAction::Fields
                },
                AdmissionAction::Fields
                    if !grid_tried
                        && (matches!(self, Self::Fields { .. })
                            || pending
                                .iter()
                                .any(|demand| demand.qualified_geometry().is_some()))
                        && native_field_grid_pending(source, coordinates, fields)? =>
                {
                    AdmissionAction::Grid
                },
                AdmissionAction::Fields => {
                    if let Some(admission) =
                        self.try_fields_regular(source, layout, coordinates, fields, &mut probes)?
                    {
                        return Ok(SourceAdmission::Admitted(admission));
                    }
                    if let Some(geometry) =
                        pending.iter().find_map(PendingDemand::qualified_geometry)
                        && let Some(admission) = (Self::Fields { geometry }).try_fields_regular(
                            source,
                            layout,
                            coordinates,
                            fields,
                            &mut probes,
                        )?
                    {
                        return Ok(SourceAdmission::Admitted(admission));
                    }
                    let geometry = match self {
                        Self::Fields { geometry } => Some(*geometry),
                        Self::Inspect { .. } => {
                            pending.iter().find_map(PendingDemand::qualified_geometry)
                        },
                    };
                    if let Some(geometry) = geometry
                        && let Some(fields) = fields
                        && fields_defined(source, coordinates, fields)?
                    {
                        return Ok(SourceAdmission::Admitted(geometry));
                    }
                    AdmissionAction::Regular
                },
                AdmissionAction::Regular => {
                    if let Some(admission) =
                        self.try_chart_affine(source, reference, coordinates, fields)?
                    {
                        return Ok(SourceAdmission::Admitted(admission));
                    }
                    if matches!(self, Self::Inspect { .. })
                        && !pending
                            .iter()
                            .any(|demand| demand.qualified_geometry().is_some())
                    {
                        let admission = match self.try_regular(source, layout, coordinates)? {
                            Some(admission) => Some(admission),
                            None => match self.try_regular_source_intervals(
                                source,
                                layout,
                                reference,
                                coordinates,
                            )? {
                                Some(admission) => Some(admission),
                                None => self.try_geographic_source_support(
                                    source,
                                    layout,
                                    reference,
                                    coordinates,
                                )?,
                            },
                        };
                        if let Some(admission) = admission {
                            let field_admitted = match fields {
                                None => true,
                                Some(fields) if fields_defined(source, coordinates, fields)? => {
                                    true
                                },
                                Some(fields) => Self::Fields {
                                    geometry: admission,
                                }
                                .try_fields_regular(
                                    source,
                                    layout,
                                    coordinates,
                                    Some(fields),
                                    &mut probes,
                                )?
                                .is_some(),
                            };
                            if field_admitted {
                                return Ok(SourceAdmission::Admitted(admission));
                            }
                            pending.push(PendingDemand::GeometryQualified(admission));
                        }
                    }
                    AdmissionAction::Grid
                },
                AdmissionAction::Grid => {
                    grid_tried = true;
                    let observe_seed = matches!(requested_image, RequestedImage::Whole)
                        || matches!(source, SourceView::Native(_))
                            && matches!(source.source_catalog().domain, TopologyDomain::Cartesian)
                            && matches!(coordinates.target_domain(), TopologyDomain::Cartesian);
                    let observed_seed = if observe_seed
                        && let Some((role, node, point)) =
                            selected_source_seed(source, layout, fields)?
                    {
                        Some((role, node, point, probes.observe(point)?))
                    } else {
                        None
                    };
                    let mut qualified_geometry =
                        pending.iter().find_map(PendingDemand::qualified_geometry);
                    let field_obligations =
                        qualified_geometry.map(|geometry| Self::Fields { geometry });
                    let grid_obligations = field_obligations.as_ref().unwrap_or(self);
                    let partition_first = (matches!(self, Self::Fields { .. })
                        || qualified_geometry.is_some())
                        && native_field_grid_pending(source, coordinates, fields)?;
                    if partition_first
                        && let Some(admission) = grid_obligations.try_grid(
                            source,
                            coordinates,
                            requested_image,
                            fields,
                            geometry,
                            precision,
                            observed_seed.as_ref().map(|(role, node, point, probe)| {
                                (*role, *node, *point, probes.view(*probe))
                            }),
                        )?
                    {
                        return Ok(admission);
                    }
                    if matches!(requested_image, RequestedImage::Whole)
                        && let Some(admission) = grid_obligations.try_input_products(
                            source,
                            layout,
                            reference,
                            fields,
                            &mut probes,
                        )?
                    {
                        return Ok(SourceAdmission::Admitted(admission));
                    }
                    if matches!(requested_image, RequestedImage::Whole)
                        && let Some((_, _, _, probe)) = observed_seed
                        && probes.successful(probe).is_some()
                    {
                        let field_obligations =
                            qualified_geometry.map(|geometry| Self::Fields { geometry });
                        let obligations = field_obligations.as_ref().unwrap_or(self);
                        if let Some(admission) = obligations.try_observed_regular(
                            source,
                            layout,
                            reference,
                            fields,
                            &mut probes,
                        )? {
                            return Ok(SourceAdmission::Admitted(admission));
                        }
                        if qualified_geometry.is_none()
                            && let Some(admission) = self.try_observed_regular(
                                source,
                                layout,
                                reference,
                                None,
                                &mut probes,
                            )?
                        {
                            qualified_geometry = Some(admission);
                            pending.push(PendingDemand::GeometryQualified(admission));
                        }
                    }
                    if matches!(requested_image, RequestedImage::Whole)
                        && qualified_geometry.is_none()
                        && let Some(admission) = self.try_selected_source_geometry(
                            source,
                            layout,
                            reference,
                            &mut probes,
                        )?
                    {
                        if (Self::Fields {
                            geometry: admission,
                        })
                        .try_observed_regular(source, layout, reference, fields, &mut probes)?
                        .is_some()
                        {
                            return Ok(SourceAdmission::Admitted(admission));
                        }
                        qualified_geometry = Some(admission);
                        pending.push(PendingDemand::GeometryQualified(admission));
                    }
                    if !partition_first {
                        let field_obligations =
                            qualified_geometry.map(|geometry| Self::Fields { geometry });
                        let grid_obligations = field_obligations.as_ref().unwrap_or(self);
                        if let Some(admission) = grid_obligations.try_grid(
                            source,
                            coordinates,
                            requested_image,
                            fields,
                            geometry,
                            precision,
                            observed_seed.as_ref().map(|(role, node, point, probe)| {
                                (*role, *node, *point, probes.view(*probe))
                            }),
                        )? {
                            return Ok(admission);
                        }
                    }
                    let field_obligations =
                        qualified_geometry.map(|geometry| Self::Fields { geometry });
                    if let Some(admission) =
                        field_obligations.as_ref().unwrap_or(self).try_selection(
                            source,
                            coordinates,
                            fields,
                            geometry,
                            precision,
                            &mut probes,
                        )?
                    {
                        return Ok(admission);
                    }
                    if let Some((role, node, _, probe)) = observed_seed
                        && probes.view(probe).failed()
                    {
                        if matches!(requested_image, RequestedImage::Whole) {
                            return Err(probes.into_error(probe));
                        }
                        // Actual failure is not absence, and it is not yet
                        // known to belong to the requested source image.
                        pending.push(PendingDemand::FailedSeed { role, node });
                    }
                    if matches!(requested_image, RequestedImage::Whole) {
                        AdmissionAction::RequiredSites
                    } else {
                        AdmissionAction::Pending
                    }
                },
                AdmissionAction::RequiredSites => {
                    let geometry_required = matches!(self, Self::Inspect { .. })
                        && !pending
                            .iter()
                            .any(|demand| demand.qualified_geometry().is_some());
                    observe_required_sites(
                        source,
                        geometry_required.then_some(layout),
                        &mut probes,
                        fields,
                    )?;
                    if geometry_required {
                        observe_required_span_interiors(source, layout, &mut probes)?;
                    }
                    AdmissionAction::Pending
                },
                AdmissionAction::Pending => {
                    if let Some(index) = pending
                        .iter()
                        .position(|demand| matches!(demand, PendingDemand::SourceCovers { .. }))
                    {
                        let PendingDemand::SourceCovers {
                            tasks,
                            mut remaining,
                        } = pending.remove(index)
                        else {
                            unreachable!("the selected pending action is source covers");
                        };
                        let mut unresolved = Vec::new();
                        let mut progressed = false;
                        for run in tasks {
                            if remaining.retains_piece(run.piece.bounds) {
                                progressed = true;
                                continue;
                            }
                            if matches!(run.piece.role, DemandRole::Geometry)
                                && matches!(source, SourceView::Native(_))
                                && matches!(
                                    coordinates.source_domain(),
                                    TopologyDomain::Spherical(_) | TopologyDomain::Chart(_)
                                )
                            {
                                if matches!(&remaining.angular_uses, AngularPreparation::Unprepared)
                                {
                                    remaining.angular_uses =
                                        self.angular_geometry_uses(source, coordinates)?.map_or(
                                            AngularPreparation::Unavailable,
                                            AngularPreparation::Ready,
                                        );
                                }
                                if let AngularPreparation::Ready(directory) =
                                    &remaining.angular_uses
                                    && let AngularBasis::Aggregate { bounds, initial } =
                                        &directory.basis
                                    && *bounds == run.piece.bounds
                                {
                                    let children = directory
                                        .uses
                                        .iter()
                                        .take(*initial)
                                        .enumerate()
                                        .filter_map(|(index, source_use)| {
                                            intersect_bounds(source_use.bounds, run.piece.bounds)
                                                .map(|bounds| {
                                                    (
                                                        source_use.interval.as_ref().map(|_| index),
                                                        bounds,
                                                    )
                                                })
                                        })
                                        .collect::<Vec<_>>();
                                    if !children.iter().any(|(_, child)| *child == *bounds) {
                                        remaining.refinements.extend(children.into_iter().map(
                                            |(angular, bounds)| CoverRun {
                                                piece: DemandPiece {
                                                    bounds,
                                                    ..run.piece
                                                },
                                                targets: run.targets.clone(),
                                                angular,
                                            },
                                        ));
                                        progressed = true;
                                        continue;
                                    }
                                }
                                if remaining.refine_angular_source_use(source, coordinates, &run)? {
                                    progressed = true;
                                    continue;
                                }
                            }
                            if self.excludes_current_piece(source, fields, run.piece)? {
                                progressed = true;
                                continue;
                            }
                            if let Some(pieces) =
                                self.refine_current_piece(source, fields, run.piece)?
                            {
                                remaining
                                    .refinements
                                    .extend(pieces.into_iter().map(|piece| CoverRun {
                                        piece,
                                        targets: run.targets.clone(),
                                        angular: None,
                                    }));
                                progressed = true;
                                continue;
                            }
                            if let Some(children) =
                                self.refine_by_source_exclusion(source, fields, run.piece)?
                            {
                                remaining
                                    .refinements
                                    .extend(children.into_iter().map(|piece| CoverRun {
                                        piece,
                                        targets: run.targets.clone(),
                                        angular: None,
                                    }));
                                progressed = true;
                                continue;
                            }
                            unresolved.push(run);
                        }
                        if progressed {
                            remaining.stalled.extend(unresolved);
                            action = AdmissionAction::Bounded(remaining);
                            continue;
                        }
                        unresolved.append(&mut remaining.stalled);
                        pending.insert(index, PendingDemand::StalledSourceCovers {
                            tasks: unresolved,
                            remaining,
                        });
                    }
                    if let Some(index) = pending.iter().position(|demand| {
                        matches!(demand, PendingDemand::StalledSourceCovers { .. })
                    }) {
                        let PendingDemand::StalledSourceCovers {
                            mut tasks,
                            remaining,
                        } = pending.remove(index)
                        else {
                            unreachable!("the selected pending action is stalled source covers");
                        };
                        tasks.retain(|run| !remaining.retains_piece(run.piece.bounds));
                        if tasks.is_empty() {
                            action = AdmissionAction::Bounded(remaining);
                            continue;
                        }
                        pending.insert(index, PendingDemand::StalledSourceCovers {
                            tasks,
                            remaining,
                        });
                    }
                    if let RequestedImage::Bounded(targets) = requested_image {
                        while let Some(index) = pending.iter().position(|demand| {
                            matches!(
                                demand,
                                PendingDemand::FieldInterval(FieldInterval {
                                    phase: FieldIntervalPhase::Ready,
                                    ..
                                })
                            )
                        }) {
                            let PendingDemand::FieldInterval(interval) = pending.remove(index)
                            else {
                                unreachable!("the selected field interval is ready");
                            };
                            match Self::split_field_interval(source, interval)? {
                                FieldIntervalSplit::Stalled(mut interval) => {
                                    interval.phase = FieldIntervalPhase::Stalled;
                                    pending.insert(index, PendingDemand::FieldInterval(interval));
                                },
                                FieldIntervalSplit::Progress { covers, remaining } => {
                                    if let Some(interval) = remaining {
                                        pending
                                            .insert(index, PendingDemand::FieldInterval(interval));
                                    }
                                    let mut work =
                                        BoundedDemandWork::resume_field_work(&mut pending, targets);
                                    for bounds in covers.into_iter().flatten() {
                                        let piece = DemandPiece {
                                            role: DemandRole::Field,
                                            ordinal: next_field_ordinal,
                                            bounds,
                                        };
                                        next_field_ordinal = next_field_ordinal.wrapping_add(1);
                                        work.refinements.push(CoverRun {
                                            piece,
                                            targets: 0..targets.len(),
                                            angular: None,
                                        });
                                    }
                                    action = AdmissionAction::Bounded(work);
                                    continue 'admission;
                                },
                            }
                        }
                    }
                    if let Some(windows) = pending.iter().find_map(|demand| match demand {
                        PendingDemand::WindowBank(windows) => Some(windows),
                        PendingDemand::CurrentGeometryCover(_)
                        | PendingDemand::CurrentFieldSpan { .. }
                        | PendingDemand::FieldInterval(_)
                        | PendingDemand::CurrentFieldPoint { .. }
                        | PendingDemand::CurrentBankRestriction
                        | PendingDemand::SourceCovers { .. }
                        | PendingDemand::StalledSourceCovers { .. }
                        | PendingDemand::RetainedWindows(_)
                        | PendingDemand::FailedSeed { .. }
                        | PendingDemand::GeometryQualified(_)
                        | PendingDemand::WholeBank(_) => None,
                    }) && let Some(admission) =
                        self.try_refined_windows(source, coordinates, fields, windows)?
                        && replacement_excludes_failed_seeds(
                            source,
                            coordinates,
                            fields,
                            &admission,
                            &pending,
                        )?
                    {
                        return Ok(admission);
                    }
                    if let RequestedImage::Bounded(targets) = requested_image
                        && let Some(admission) = self.try_current_image(
                            source,
                            layout,
                            reference,
                            coordinates,
                            fields,
                            targets,
                            &mut pending,
                            &mut probes,
                        )?
                    {
                        return Ok(admission);
                    }
                    if pending.iter().all(|demand| {
                        matches!(
                            demand,
                            PendingDemand::CurrentBankRestriction
                                | PendingDemand::RetainedWindows(_)
                        )
                    }) && let Some(windows) = pending.iter().find_map(|demand| match demand {
                        PendingDemand::RetainedWindows(windows) => Some(windows),
                        PendingDemand::CurrentGeometryCover(_)
                        | PendingDemand::CurrentFieldSpan { .. }
                        | PendingDemand::FieldInterval(_)
                        | PendingDemand::CurrentFieldPoint { .. }
                        | PendingDemand::CurrentBankRestriction
                        | PendingDemand::SourceCovers { .. }
                        | PendingDemand::StalledSourceCovers { .. }
                        | PendingDemand::FailedSeed { .. }
                        | PendingDemand::WindowBank(_)
                        | PendingDemand::GeometryQualified(_)
                        | PendingDemand::WholeBank(_) => None,
                    }) && let Some(super::source_view::CurrentInputRestriction::Replace(
                        replacement,
                    )) = source.current_input_restriction(windows)?
                    {
                        return Ok(SourceAdmission::Reinspect {
                            replacement: super::source_view::SourceReplacement::CurrentWindows(
                                replacement,
                            ),
                        });
                    }
                    if let RequestedImage::Bounded(targets) = requested_image
                        && let Some(admission) = self.try_forward_native_windows(
                            RegionAdmissionInput {
                                source,
                                layout,
                                reference,
                                fields,
                            },
                            coordinates,
                            targets,
                            prepare_windows,
                            &mut probes,
                        )?
                    {
                        return Ok(admission);
                    }
                    if matches!(requested_image, RequestedImage::Whole) {
                        let geometry = match self {
                            Self::Fields { geometry } => Some(*geometry),
                            Self::Inspect { .. } => {
                                pending.iter().find_map(PendingDemand::qualified_geometry)
                            },
                        };
                        let mut pieces = Vec::new();
                        if matches!(self, Self::Inspect { .. }) && geometry.is_none() {
                            self.append_geometry_demands(
                                source,
                                coordinates,
                                &mut pieces,
                                &mut pending,
                            )?;
                            drop(self.recover_angular_geometry_demands(
                                source,
                                coordinates,
                                &mut pieces,
                                &mut pending,
                            )?);
                        }
                        Self::append_field_demands(source, fields, &mut pieces, &mut pending)?;
                        Self::refine_missing_field_spans(source, &mut pieces, &mut pending)?;
                        Self::refine_whole_field_intervals(source, &mut pieces, &mut pending)?;
                        if let Some(geometry) = geometry {
                            let fields_pending = pending.iter().any(|demand| {
                                matches!(
                                    demand,
                                    PendingDemand::CurrentFieldSpan { .. }
                                        | PendingDemand::FieldInterval(_)
                                        | PendingDemand::CurrentFieldPoint { .. }
                                )
                            });
                            if !fields_pending
                                && let Some(admission) = (Self::Fields { geometry })
                                    .try_refined_fixed(source, coordinates, fields, &pieces)?
                            {
                                return Ok(SourceAdmission::Admitted(admission));
                            }
                        } else if pending.is_empty()
                            && let Some(admission) =
                                self.try_refined_fixed(source, coordinates, fields, &pieces)?
                        {
                            return Ok(SourceAdmission::Admitted(admission));
                        }
                        if let (Self::Inspect { selection, .. }, SourceView::Native(native)) =
                            (self, source)
                            && matches!(native.source_catalog().domain, TopologyDomain::Cartesian)
                            && matches!(coordinates.source_domain(), TopologyDomain::Cartesian)
                            && selection.faces.iter().any(|selected| *selected)
                        {
                            let search = pieces
                                .iter()
                                .filter(|piece| matches!(piece.role, DemandRole::Geometry))
                                .map(|piece| piece.bounds)
                                .filter(|bounds| {
                                    [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()]
                                        .into_iter()
                                        .all(f64::is_finite)
                                })
                                .reduce(|a, b| {
                                    Bounds::new_raw(
                                        a.minx().min(b.minx()),
                                        a.miny().min(b.miny()),
                                        a.maxx().max(b.maxx()),
                                        a.maxy().max(b.maxy()),
                                    )
                                });
                            if let Some(bounds) = search {
                                interior::observe_selected_interior_in_bounds(
                                    native,
                                    selection,
                                    bounds,
                                    coordinates,
                                )?;
                            }
                        }
                        if pending
                            .iter()
                            .all(|demand| demand.qualified_geometry().is_some())
                            && let Some((_, _, point)) =
                                selected_source_seed(source, layout, fields)?
                        {
                            let probe = probes.observe(point)?;
                            if probes.successful(probe).is_none() {
                                return Err(probes.into_error(probe));
                            }
                            let field_obligations =
                                geometry.map(|geometry| Self::Fields { geometry });
                            let obligations = field_obligations.as_ref().unwrap_or(self);
                            if let Some(admission) = obligations.try_refined_observed(
                                source,
                                layout,
                                reference,
                                fields,
                                &pieces,
                                &mut probes,
                            )? {
                                return Ok(SourceAdmission::Admitted(admission));
                            }
                        }
                        pending.push(PendingDemand::WholeBank(pieces));
                    }
                    return Self::refine_pending_source_demands(
                        source,
                        coordinates,
                        requested_image,
                        fields,
                        prepare_windows,
                        &pending,
                    );
                },
            };
        }
    }

    /// Consume remaining source-owned restrictions after the action loop.
    ///
    /// Complete retained preimages can replace the current selected source even
    /// when their old rectangular common-bank query declined: reinspection owns
    /// the replacement's actual geometry, guards and independent fields. Missing
    /// covers never become permission to discard a sibling or its failed probe.
    fn refine_pending_source_demands<C: RegionSource>(
        source: &SourceView<C>,
        coordinates: &SpaceCoordinateRequest<'_>,
        requested_image: &RequestedImage,
        fields: Option<&super::field_interest::PolygonFieldInterest>,
        prepare_windows: &mut PrepareWindows<'_, C>,
        pending: &[PendingDemand],
    ) -> Result<SourceAdmission> {
        let complete_preimages = matches!(requested_image, RequestedImage::Bounded(_))
            && pending.iter().all(|demand| {
                matches!(
                    demand,
                    PendingDemand::CurrentBankRestriction
                        | PendingDemand::RetainedWindows(_)
                        | PendingDemand::WindowBank(_)
                        | PendingDemand::GeometryQualified(_)
                        | PendingDemand::FailedSeed { .. }
                )
            });
        if complete_preimages {
            let windows = pending
                .iter()
                .filter_map(|demand| match demand {
                    PendingDemand::RetainedWindows(windows)
                    | PendingDemand::WindowBank(windows) => Some(windows.as_slice()),
                    PendingDemand::CurrentGeometryCover(_)
                    | PendingDemand::CurrentFieldSpan { .. }
                    | PendingDemand::FieldInterval(_)
                    | PendingDemand::CurrentFieldPoint { .. }
                    | PendingDemand::CurrentBankRestriction
                    | PendingDemand::SourceCovers { .. }
                    | PendingDemand::StalledSourceCovers { .. }
                    | PendingDemand::FailedSeed { .. }
                    | PendingDemand::GeometryQualified(_)
                    | PendingDemand::WholeBank(_) => None,
                })
                .flatten()
                .copied()
                .map(source_window_key)
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .map(|key| {
                    let [minx, miny, maxx, maxy] = key.map(f64::from_bits);
                    Bounds::new_raw(minx, miny, maxx, maxy)
                })
                .collect::<Vec<_>>();
            // Presence distinguishes a complete empty preimage from no window
            // result at all; only the former can justify an empty replacement.
            let has_windows = pending.iter().any(|demand| {
                matches!(
                    demand,
                    PendingDemand::RetainedWindows(_) | PendingDemand::WindowBank(_)
                )
            });
            let mut excludes_failed = true;
            if has_windows {
                for demand in pending {
                    if let PendingDemand::FailedSeed { role, node, .. } = demand {
                        excludes_failed &= source_seed_excluded(
                            source,
                            coordinates,
                            fields,
                            *role,
                            *node,
                            &windows,
                        )?;
                    }
                }
            }
            if has_windows && excludes_failed {
                let replacement = match source {
                    SourceView::Native(native)
                        if pending
                            .iter()
                            .any(|demand| matches!(demand, PendingDemand::RetainedWindows(_))) =>
                    {
                        prepare_windows(native, &windows)?
                            .map(super::source_view::SourceReplacement::NativeDrawing)
                    },
                    // WindowBank already attempted this same native construction;
                    // only RetainedWindows brings a previously deferred action.
                    SourceView::Native(_) => None,
                    SourceView::Banked(_) => match source.current_input_restriction(&windows)? {
                        Some(super::source_view::CurrentInputRestriction::Replace(replacement)) => {
                            Some(super::source_view::SourceReplacement::CurrentWindows(
                                replacement,
                            ))
                        },
                        Some(super::source_view::CurrentInputRestriction::Unchanged) | None => None,
                    },
                };
                if let Some(replacement) = replacement {
                    return Ok(SourceAdmission::Reinspect { replacement });
                }
            }
        }

        // The loop has already executed strict source children, actual native
        // observations and every implemented whole/common-bank admission action.
        // This private integration-build result identifies the missing owner;
        // it grants no domain, emptiness or final public capability verdict.
        let missing = match pending.first() {
            Some(PendingDemand::CurrentGeometryCover(piece)) => {
                format!("complete current geometry cover for piece {piece:?}")
            },
            Some(PendingDemand::CurrentFieldSpan { span, polygon }) => {
                format!("complete independent field cover for span {span}, polygon {polygon}")
            },
            Some(PendingDemand::FieldInterval(interval)) => {
                format!(
                    "complete refined independent field cover for span {}",
                    interval.span
                )
            },
            Some(PendingDemand::CurrentFieldPoint { node, polygon }) => {
                format!("independent field input cover for node {node}, polygon {polygon}")
            },
            Some(
                PendingDemand::SourceCovers { tasks, .. }
                | PendingDemand::StalledSourceCovers { tasks, .. },
            ) => tasks.first().map_or_else(
                || "completion of the retained directional-preimage cursor".to_owned(),
                |run| {
                    format!(
                        "held directional preimage for {} piece {}, target window {}",
                        run.piece.role.label(),
                        run.piece.ordinal,
                        run.targets.start,
                    )
                },
            ),
            Some(PendingDemand::FailedSeed { role, node, .. }) => {
                format!(
                    "bounded source exclusion of failed {} input at node {node}",
                    role.label()
                )
            },
            Some(PendingDemand::WholeBank(pieces)) => {
                format!(
                    "complete domain/common-bank law for {} current source pieces",
                    pieces.len()
                )
            },
            Some(
                PendingDemand::CurrentBankRestriction
                | PendingDemand::RetainedWindows(_)
                | PendingDemand::WindowBank(_),
            ) => {
                "current selected-support restriction and guard/common-bank continuation".to_owned()
            },
            Some(PendingDemand::GeometryQualified(_)) | None => {
                "complete independent-field or current common-bank admission".to_owned()
            },
        };
        Err(crate::error::ErrorKind::IntegrationIncomplete {
            component: "source admission",
            missing: missing.into_boxed_str(),
        }
        .into())
    }

    /// Enumerate current geometry without losing complete sibling envelopes.
    ///
    /// A bank lends only its current directory. Original envelopes are used
    /// solely for the unchanged native view, never after source replacement.
    fn append_geometry_demands<C: RegionSource>(
        &self,
        source: &SourceView<C>,
        coordinates: &SpaceCoordinateRequest<'_>,
        pieces: &mut Vec<DemandPiece>,
        pending: &mut Vec<PendingDemand>,
    ) -> Result<()> {
        if let Some(boxes) = self.coordinate_boxes(source, coordinates, None)? {
            pieces.extend(
                boxes
                    .into_iter()
                    .enumerate()
                    .map(|(ordinal, bounds)| DemandPiece {
                        role: DemandRole::Geometry,
                        ordinal,
                        bounds,
                    }),
            );
            return Ok(());
        }
        let current = source.current_bank_envelopes()?;
        let envelopes = match (&current, self, source) {
            (Some(envelopes), ..) => envelopes,
            (None, Self::Inspect { support, .. }, SourceView::Native(_)) => support,
            (None, ..) => {
                pending.push(PendingDemand::CurrentGeometryCover(None));
                return Ok(());
            },
        };
        let mut ordinary_spherical = None;
        for (ordinal, envelope) in envelopes.iter().enumerate() {
            if let Some(bounds) =
                Self::envelope_bounds(envelope, source, coordinates, &mut ordinary_spherical)?
            {
                pieces.push(DemandPiece {
                    role: DemandRole::Geometry,
                    ordinal,
                    bounds,
                });
            } else {
                pending.push(PendingDemand::CurrentGeometryCover(Some(ordinal)));
            }
        }
        Ok(())
    }

    /// Enumerate independent field uses without losing known sibling covers.
    ///
    /// Missing covers retain the current source span or point identity. These
    /// names are local to the invocation and are retired by source replacement.
    fn append_field_demands<C: RegionSource>(
        source: &C,
        fields: Option<&super::field_interest::PolygonFieldInterest>,
        pieces: &mut Vec<DemandPiece>,
        pending: &mut Vec<PendingDemand>,
    ) -> Result<()> {
        let Some(fields) = fields else {
            return Ok(());
        };
        let mut nodes = FieldNodeCovers::new(source, fields);
        let mut ordinal = 0_usize;
        let mut span_covers = std::collections::BTreeMap::new();
        let mut seen = std::collections::BTreeSet::new();
        for field in &fields.spans {
            let cover = if let Some(&cover) = span_covers.get(&field.span) {
                cover
            } else {
                let cover = field_span_interval_cover(source, field.span)?;
                if let Some(bounds) = cover {
                    pieces.push(DemandPiece {
                        role: DemandRole::Field,
                        ordinal,
                        bounds,
                    });
                    ordinal = ordinal.wrapping_add(1);
                }
                span_covers.insert(field.span, cover);
                cover
            };
            if cover.is_none() {
                pending.push(PendingDemand::CurrentFieldSpan {
                    span: field.span,
                    polygon: field.polygon,
                });
            }
            for node in source.span_nodes(field.span) {
                if seen.insert((node, field.polygon)) {
                    append_field_node_demand(
                        &mut nodes,
                        node,
                        field.polygon,
                        pieces,
                        pending,
                        &mut ordinal,
                    )?;
                }
            }
        }
        for field in &fields.points {
            if seen.insert((field.node, field.polygon)) {
                append_field_node_demand(
                    &mut nodes,
                    field.node,
                    field.polygon,
                    pieces,
                    pending,
                    &mut ordinal,
                )?;
            }
        }
        Ok(())
    }

    /// Refine one current field recipe only when source coverage advances.
    fn split_field_interval<C: RegionSource>(
        source: &C,
        mut interval: FieldInterval,
    ) -> Result<FieldIntervalSplit> {
        use super::source_placement::{SourceInterior, SourceParameterResolution};

        let dart = try_forward_dart(interval.span)?;
        let SourceInterior::Station(middle) = source.source_interval_station(
            dart,
            interval.sampling,
            [&interval.limits[0], &interval.limits[1]],
            &crate::geometry::ExactRational::from_f64(0.5),
        )?
        else {
            return Ok(FieldIntervalSplit::Stalled(interval));
        };
        let left = [interval.limits[0].clone(), middle.clone()];
        let right = [middle, interval.limits[1].clone()];
        let finite = |bounds: Bounds| {
            [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()]
                .into_iter()
                .all(f64::is_finite)
        };
        let left_cover = source
            .source_interval_coordinate_cover(dart, interval.sampling, [&left[0], &left[1]])?
            .filter(|bounds| finite(*bounds));
        let right_cover = source
            .source_interval_coordinate_cover(dart, interval.sampling, [&right[0], &right[1]])?
            .filter(|bounds| finite(*bounds));
        Ok(match (left_cover, right_cover) {
            (Some(left), Some(right)) => FieldIntervalSplit::Progress {
                covers: [Some(left), (left != right).then_some(right)],
                remaining: None,
            },
            (Some(cover), None) | (None, Some(cover)) => {
                interval.limits = if left_cover.is_some() { right } else { left };
                interval.phase = if matches!(
                    source.source_parameter_resolution(dart, interval.sampling),
                    SourceParameterResolution::NativeScalar
                ) {
                    FieldIntervalPhase::Ready
                } else {
                    FieldIntervalPhase::Stalled
                };
                FieldIntervalSplit::Progress {
                    covers: [Some(cover), None],
                    remaining: Some(interval),
                }
            },
            (None, None) => FieldIntervalSplit::Stalled(interval),
        })
    }

    /// Refine unavailable field spans, retaining any unresolved source sibling.
    ///
    /// A strict station and a complete child cover add source knowledge.
    /// Literal member endpoint inputs remain independent demands.
    fn refine_missing_field_spans<C: RegionSource>(
        source: &C,
        pieces: &mut Vec<DemandPiece>,
        pending: &mut Vec<PendingDemand>,
    ) -> Result<()> {
        use super::source_location::SourceSampleParameter;

        let mut polygons_by_span = std::collections::BTreeMap::<usize, Vec<usize>>::new();
        for demand in pending.iter() {
            if let PendingDemand::CurrentFieldSpan { span, polygon } = *demand {
                polygons_by_span.entry(span).or_default().push(polygon);
            }
        }
        if polygons_by_span.is_empty() {
            return Ok(());
        }
        let mut next = pieces
            .iter()
            .filter(|piece| matches!(piece.role, DemandRole::Field))
            .map(|piece| piece.ordinal)
            .max()
            .map_or(0, |ordinal| ordinal.wrapping_add(1));
        // Refine each group in its first occurrence position. Unrelated demands
        // keep their order without being copied into a second staging table.
        let mut unresolved = Vec::new();
        for demand in std::mem::take(pending) {
            let PendingDemand::CurrentFieldSpan { span, .. } = demand else {
                unresolved.push(demand);
                continue;
            };
            let Some(polygons) = polygons_by_span.remove(&span) else {
                continue;
            };
            let dart = try_forward_dart(span)?;
            if source.proof_only_span(dart) {
                unresolved.extend(
                    polygons
                        .into_iter()
                        .map(|polygon| PendingDemand::CurrentFieldSpan { span, polygon }),
                );
                continue;
            }
            let primary = super::source_span_primary(source, dart)?;
            let (sampling, [first, last]) = super::source_span_sampling(source, dart, primary)?;
            let interval = FieldInterval {
                span,
                polygons,
                sampling,
                limits: [
                    SourceSampleParameter::endpoint(false, first),
                    SourceSampleParameter::endpoint(true, last),
                ],
                phase: FieldIntervalPhase::Ready,
            };
            match Self::split_field_interval(source, interval)? {
                FieldIntervalSplit::Progress { covers, remaining } => {
                    for bounds in covers.into_iter().flatten() {
                        pieces.push(DemandPiece {
                            role: DemandRole::Field,
                            ordinal: next,
                            bounds,
                        });
                        next = next.wrapping_add(1);
                    }
                    if let Some(interval) = remaining {
                        unresolved.push(PendingDemand::FieldInterval(interval));
                    }
                },
                FieldIntervalSplit::Stalled(interval) => {
                    unresolved.extend(
                        interval
                            .polygons
                            .into_iter()
                            .map(|polygon| PendingDemand::CurrentFieldSpan { span, polygon }),
                    );
                },
            }
        }
        *pending = unresolved;
        Ok(())
    }

    /// Complete independently covered Whole-source field intervals where possible.
    fn refine_whole_field_intervals<C: RegionSource>(
        source: &C,
        pieces: &mut Vec<DemandPiece>,
        pending: &mut Vec<PendingDemand>,
    ) -> Result<()> {
        let mut next = pieces
            .iter()
            .filter(|piece| matches!(piece.role, DemandRole::Field))
            .map(|piece| piece.ordinal)
            .max()
            .map_or(0, |ordinal| ordinal.wrapping_add(1));
        let missing_nodes = pending
            .iter()
            .filter_map(|demand| match demand {
                PendingDemand::CurrentFieldPoint { node, polygon } => Some((*node, *polygon)),
                PendingDemand::CurrentGeometryCover(_)
                | PendingDemand::CurrentFieldSpan { .. }
                | PendingDemand::FieldInterval(_)
                | PendingDemand::CurrentBankRestriction
                | PendingDemand::SourceCovers { .. }
                | PendingDemand::StalledSourceCovers { .. }
                | PendingDemand::RetainedWindows(_)
                | PendingDemand::FailedSeed { .. }
                | PendingDemand::WindowBank(_)
                | PendingDemand::GeometryQualified(_)
                | PendingDemand::WholeBank(_) => None,
            })
            .collect::<std::collections::BTreeSet<_>>();
        while let Some(index) = pending.iter().position(|demand| {
            matches!(
                demand,
                PendingDemand::FieldInterval(FieldInterval {
                    phase: FieldIntervalPhase::Ready,
                    ..
                })
            )
        }) {
            let PendingDemand::FieldInterval(mut interval) = pending.remove(index) else {
                unreachable!("the selected field interval is ready");
            };
            if interval.polygons.iter().any(|polygon| {
                source
                    .span_nodes(interval.span)
                    .into_iter()
                    .any(|node| missing_nodes.contains(&(node, *polygon)))
            }) {
                interval.phase = FieldIntervalPhase::Stalled;
                pending.insert(index, PendingDemand::FieldInterval(interval));
                continue;
            }
            match Self::split_field_interval(source, interval)? {
                FieldIntervalSplit::Stalled(mut interval) => {
                    interval.phase = FieldIntervalPhase::Stalled;
                    pending.insert(index, PendingDemand::FieldInterval(interval));
                },
                FieldIntervalSplit::Progress { covers, remaining } => {
                    for bounds in covers.into_iter().flatten() {
                        pieces.push(DemandPiece {
                            role: DemandRole::Field,
                            ordinal: next,
                            bounds,
                        });
                        next = next.wrapping_add(1);
                    }
                    if let Some(interval) = remaining {
                        pending.insert(index, PendingDemand::FieldInterval(interval));
                    }
                },
            }
        }
        Ok(())
    }

    /// Exclude one unavailable cover only from actual current source membership.
    ///
    /// Cartesian native windows lend exact selected cells and independent field
    /// ancestry. A bounding box or an unavailable curved/banked restriction is
    /// not absence; those demands remain for their owning source action.
    fn excludes_current_piece<C: RegionSource>(
        &self,
        source: &SourceView<C>,
        fields: Option<&super::field_interest::PolygonFieldInterest>,
        piece: DemandPiece,
    ) -> Result<bool> {
        let SourceView::Native(native) = source else {
            return Ok(false);
        };
        if !matches!(native.source_catalog().domain, TopologyDomain::Cartesian) {
            return Ok(false);
        }
        let owned_selection;
        let selection = match self {
            Self::Inspect { selection, .. } => selection,
            Self::Fields { .. } => {
                let Some(rows) = native.native_row_support() else {
                    return Ok(false);
                };
                owned_selection = rows.scope(None).selection();
                &owned_selection
            },
        };
        match piece.role {
            DemandRole::Geometry => Ok(!windows::contains_selected_support(
                native,
                selection,
                piece.bounds,
            )?),
            DemandRole::Field => {
                let Some(fields) = fields else {
                    return Ok(true);
                };
                let restricted =
                    super::window::WindowSource::build_windows(native, &[piece.bounds], selection)?;
                Ok(!windows::contains_restricted_fields(
                    native,
                    &restricted,
                    fields,
                ))
            },
        }
    }

    /// Split only when actual current-source membership excludes a strict child.
    ///
    /// Closed child windows cover the parent, including their shared tie. This
    /// applies to selected face interiors and independent fields as well as
    /// linework; an unavailable coordinate law is not itself an exclusion.
    fn refine_by_source_exclusion<C: RegionSource>(
        &self,
        source: &SourceView<C>,
        fields: Option<&super::field_interest::PolygonFieldInterest>,
        piece: DemandPiece,
    ) -> Result<Option<Vec<DemandPiece>>> {
        let Some(children) = split_demand_piece(piece) else {
            return Ok(None);
        };
        let mut retained = Vec::new();
        for child in children {
            if !self.excludes_current_piece(source, fields, child)? {
                retained.push(child);
            }
        }
        Ok((retained.len() < children.len()).then_some(retained))
    }

    /// Refine one unresolved angular use only when source or target work advances.
    ///
    /// The named target is unchanged. Both source children must be complete;
    /// an unavailable target fact for both leaves the original interval intact.
    fn refine_angular_run<C: RegionSource>(
        source: &SourceView<C>,
        coordinates: &SpaceCoordinateRequest<'_>,
        run: &CoverRun,
        remaining: &mut BoundedDemandWork,
        uses: &mut Vec<AngularUse>,
    ) -> Result<bool> {
        use super::source_placement::{SourceInterior, SourceParameterResolution};

        let Some(index) = run.angular else {
            return Ok(false);
        };
        let source_use = uses
            .get(index)
            .expect("an angular work item names a current source use");
        let Some(interval) = source_use.interval.clone() else {
            return Ok(false);
        };
        if !matches!(
            source.source_parameter_resolution(interval.dart, interval.sampling),
            SourceParameterResolution::NativeScalar
        ) {
            return Ok(false);
        }
        let SourceInterior::Station(middle) = source.source_interval_station(
            interval.dart,
            interval.sampling,
            [&interval.limits[0], &interval.limits[1]],
            &crate::geometry::ExactRational::from_f64(0.5),
        )?
        else {
            return Ok(false);
        };
        let children = [[interval.limits[0].clone(), middle.clone()], [
            middle,
            interval.limits[1].clone(),
        ]];
        let mut bounds = [None, None];
        for (slot, limits) in bounds.iter_mut().zip(&children) {
            let Some(cover) =
                source.source_interval_coordinate_cover(interval.dart, interval.sampling, [
                    &limits[0], &limits[1],
                ])?
            else {
                return Ok(false);
            };
            *slot = intersect_bounds(cover, run.piece.bounds);
        }
        if bounds
            .iter()
            .flatten()
            .any(|bounds| *bounds == run.piece.bounds)
        {
            return Ok(false);
        }
        let mut progressed = false;
        let mut stalled_start = None;
        let mut child_indices = [None, None];
        for target_index in run.targets.clone() {
            let target = *remaining
                .targets
                .get(target_index)
                .expect("an angular work item retains its current target");
            let mut results = [None, None];
            for (result, bounds) in results.iter_mut().zip(bounds) {
                *result = if let Some(bounds) = bounds {
                    BoundedDemandWork::query_cover(coordinates, CoverTask {
                        piece: DemandPiece {
                            bounds,
                            ..run.piece
                        },
                        target_index,
                        target,
                        angular: None,
                    })?
                } else {
                    Some(PiecePreimage::Empty)
                };
            }
            if results.iter().all(Option::is_none) {
                stalled_start.get_or_insert(target_index);
                continue;
            }
            if let Some(start) = stalled_start.take() {
                remaining.stalled.push(CoverRun {
                    piece: run.piece,
                    targets: start..target_index,
                    angular: run.angular,
                });
            }
            progressed = true;
            for (side, ((result, bounds), limits)) in
                results.into_iter().zip(bounds).zip(&children).enumerate()
            {
                if let Some(window) = result {
                    remaining.retain_preimage(window);
                } else {
                    let bounds = bounds.expect("an unavailable target has a source child");
                    let slot = child_indices
                        .get_mut(side)
                        .expect("the source split has two children");
                    let angular = *slot.get_or_insert_with(|| {
                        let index = uses.len();
                        uses.push(AngularUse {
                            bounds,
                            interval: Some(AngularInterval {
                                dart: interval.dart,
                                sampling: interval.sampling,
                                limits: (*limits).clone(),
                            }),
                        });
                        index
                    });
                    let piece = DemandPiece {
                        bounds,
                        ..run.piece
                    };
                    if let Some(last) = remaining.refinements.last_mut()
                        && same_demand_piece(last.piece, piece)
                        && last.angular == Some(angular)
                        && last.targets.end == target_index
                    {
                        last.targets.end = target_index.wrapping_add(1);
                    } else {
                        remaining.refinements.push(CoverRun {
                            piece,
                            targets: target_index..target_index.wrapping_add(1),
                            angular: Some(angular),
                        });
                    }
                }
            }
        }
        if !progressed {
            return Ok(false);
        }
        if let Some(start) = stalled_start {
            remaining.stalled.push(CoverRun {
                piece: run.piece,
                targets: start..run.targets.end,
                angular: run.angular,
            });
        }
        Ok(true)
    }

    /// Prepare complete source-input covers of selected native angular linework.
    ///
    /// One aggregate is required so its children can never be confused with an
    /// unrelated source envelope. Selected faces, guards and unavailable source
    /// recipes retain their original demand.
    fn angular_geometry_uses<C: RegionSource>(
        &self,
        source: &SourceView<C>,
        coordinates: &SpaceCoordinateRequest<'_>,
    ) -> Result<Option<AngularUses>> {
        let Some(boxes) = self.coordinate_boxes(source, coordinates, None)? else {
            return Ok(None);
        };
        let [aggregate] = boxes.as_slice() else {
            return Ok(None);
        };
        let Some(uses) = self.angular_selected_uses(source, coordinates)? else {
            return Ok(None);
        };
        Ok(Some(AngularUses {
            basis: AngularBasis::Aggregate {
                bounds: *aggregate,
                initial: uses.len(),
            },
            uses,
        }))
    }

    /// Recover a missing angular geometry aggregate from all actual line uses.
    fn recover_angular_geometry_demands<C: RegionSource>(
        &self,
        source: &SourceView<C>,
        coordinates: &SpaceCoordinateRequest<'_>,
        pieces: &mut Vec<DemandPiece>,
        pending: &mut Vec<PendingDemand>,
    ) -> Result<Option<Vec<AngularUse>>> {
        let Self::Inspect { support, .. } = self else {
            return Ok(None);
        };
        // A single source envelope names the complete selected support here.
        if support.len() != 1
            || pieces
                .iter()
                .any(|piece| matches!(piece.role, DemandRole::Geometry))
            || !pending
                .iter()
                .any(|demand| matches!(demand, PendingDemand::CurrentGeometryCover(Some(0))))
        {
            return Ok(None);
        }
        let Some(uses) = self.angular_selected_uses(source, coordinates)? else {
            return Ok(None);
        };
        pending.retain(|demand| !matches!(demand, PendingDemand::CurrentGeometryCover(Some(0))));
        pieces.extend(
            uses.iter()
                .enumerate()
                .map(|(ordinal, source_use)| DemandPiece {
                    role: DemandRole::Geometry,
                    ordinal,
                    bounds: source_use.bounds,
                }),
        );
        Ok(Some(uses))
    }

    /// Complete finite native input covers for selected angular spans and nodes.
    fn angular_selected_uses<C: RegionSource>(
        &self,
        source: &SourceView<C>,
        coordinates: &SpaceCoordinateRequest<'_>,
    ) -> Result<Option<Vec<AngularUse>>> {
        use super::source_location::SourceSampleParameter;

        let (Self::Inspect { selection, .. }, SourceView::Native(_)) = (self, source) else {
            return Ok(None);
        };
        if !matches!(
            source.source_catalog().domain,
            TopologyDomain::Spherical(_) | TopologyDomain::Chart(_)
        ) || source.source_catalog().domain != coordinates.source_domain()
            || selection.faces.iter().any(|selected| *selected)
        {
            return Ok(None);
        }
        let mut nodes = selection.nodes.clone();
        let mut uses = Vec::new();
        for (span, &selected) in selection.spans.iter().enumerate() {
            if !selected {
                continue;
            }
            let dart = try_forward_dart(span)?;
            if source.proof_only_span(dart) {
                return Ok(None);
            }
            let Some(primary) = super::source_span_primary(source, dart)? else {
                return Ok(None);
            };
            let (sampling, [first, last]) =
                super::source_span_sampling(source, dart, Some(primary))?;
            let first = SourceSampleParameter::endpoint(false, first);
            let last = SourceSampleParameter::endpoint(true, last);
            let Some(bounds) =
                source.source_interval_coordinate_cover(dart, sampling, [&first, &last])?
            else {
                return Ok(None);
            };
            if ![bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()]
                .into_iter()
                .all(f64::is_finite)
            {
                return Ok(None);
            }
            uses.push(AngularUse {
                bounds,
                interval: Some(AngularInterval {
                    dart,
                    sampling,
                    limits: [first, last],
                }),
            });
            for node in source.span_nodes(span) {
                *nodes
                    .get_mut(node as usize)
                    .expect("selected spans belong to the current source") = true;
            }
        }
        for (node, selected) in nodes.into_iter().enumerate() {
            if !selected {
                continue;
            }
            let node =
                u32::try_from(node).map_err(|_| crate::error::ResourceError::SizeOverflow)?;
            let Some(bounds) = seed_positioning_cover(source, node)? else {
                return Ok(None);
            };
            uses.push(AngularUse {
                bounds,
                interval: None,
            });
        }
        Ok(Some(uses))
    }

    /// Replace a broad cover with a certified selected bank or actual uses.
    ///
    /// Spherical geometry can narrow to a single certified bank, including
    /// selected faces with a proven exterior. The exact Cartesian restriction
    /// owns clipping, ties and original carriers; its geometry branch declines
    /// selected faces. Field-only work covers only cells with actual field
    /// ancestry. A missing cover or non-shrinking child retains the obligation.
    fn refine_current_piece<C: RegionSource>(
        &self,
        source: &SourceView<C>,
        fields: Option<&super::field_interest::PolygonFieldInterest>,
        piece: DemandPiece,
    ) -> Result<Option<Vec<DemandPiece>>> {
        let SourceView::Native(native) = source else {
            return Ok(None);
        };
        if matches!(piece.role, DemandRole::Geometry)
            && let Self::Inspect { support, selection } = self
            && matches!(support.as_slice(), [SourceEnvelope::NormalSphere(_)])
            && let Some(original) = native.unchanged_spherical_source()
            && let TopologyDomain::Spherical(frame) = native.source_catalog().domain
            && piece.bounds.minx() <= -frame.longitude().half_period()
            && piece.bounds.maxx() >= frame.longitude().half_period()
            && let Some(cover) = spherical_selected_bank(native, original, selection)?
            && let Some(bounds) = intersect_bounds(cover, piece.bounds)
        {
            // The bank encloses the entire selection, but an earlier split
            // may already have narrowed this obligation in latitude.
            return Ok(Some(vec![DemandPiece { bounds, ..piece }]));
        }
        if !matches!(native.source_catalog().domain, TopologyDomain::Cartesian) {
            return Ok(None);
        }
        let owned_selection;
        let selection = match self {
            Self::Inspect { selection, .. } => selection,
            Self::Fields { .. } => {
                let Some(rows) = native.native_row_support() else {
                    return Ok(None);
                };
                owned_selection = rows.scope(None).selection();
                &owned_selection
            },
        };
        let restricted =
            super::window::WindowSource::build_windows(native, &[piece.bounds], selection)?;
        let selected = restricted.selection();
        if matches!(piece.role, DemandRole::Geometry)
            && selected.faces.iter().any(|selected| *selected)
        {
            return Ok(None);
        }
        let mut covers = Vec::new();
        if matches!(piece.role, DemandRole::Field) {
            let Some(fields) = fields else {
                return Ok(None);
            };
            let field_cells = windows::FieldCells::new(native, fields);
            let mut restricted_fields = super::field_interest::PolygonFieldInterest::default();
            for span in 0..restricted.span_count() {
                let cell = restricted.source_span_cell(span).map(SourceCell::Span);
                for polygon in field_cells.members(cell) {
                    restricted_fields
                        .spans
                        .push(super::field_interest::PolygonFieldSpan { polygon, span });
                }
            }
            for node in 0..restricted.node_count() {
                let node =
                    u32::try_from(node).map_err(|_| crate::error::ResourceError::SizeOverflow)?;
                for polygon in field_cells.members(restricted.source_node_cell(node)) {
                    restricted_fields
                        .points
                        .push(super::field_interest::PolygonFieldPoint { polygon, node });
                }
            }
            let mut field_pieces = Vec::new();
            let mut unresolved = Vec::new();
            Self::append_field_demands(
                &restricted,
                Some(&restricted_fields),
                &mut field_pieces,
                &mut unresolved,
            )?;
            if !unresolved.is_empty() {
                return Ok(None);
            }
            covers.extend(
                field_pieces
                    .into_iter()
                    .filter_map(|field| intersect_bounds(field.bounds, piece.bounds)),
            );
        } else {
            for (span, &selected) in selected.spans.iter().enumerate() {
                if !selected {
                    continue;
                }
                let dart = u32::try_from(span)
                    .map_err(|_| crate::error::ResourceError::SizeOverflow)?
                    .wrapping_mul(2);
                let Some(bounds) = restricted.native_span_coordinate_cover(dart)? else {
                    return Ok(None);
                };
                if let Some(bounds) = intersect_bounds(bounds, piece.bounds) {
                    covers.push(bounds);
                }
            }
            for (node, &selected) in selected.nodes.iter().enumerate() {
                if !selected {
                    continue;
                }
                let node =
                    u32::try_from(node).map_err(|_| crate::error::ResourceError::SizeOverflow)?;
                let Some(bounds) =
                    super::source_view::positioning_cover(&restricted.site_sampler(node))?
                else {
                    return Ok(None);
                };
                if let Some(bounds) = intersect_bounds(bounds, piece.bounds) {
                    covers.push(bounds);
                }
            }
        }
        if covers.is_empty() || covers.contains(&piece.bounds) {
            return Ok(None);
        }
        Ok(Some(
            covers
                .into_iter()
                .map(|bounds| DemandPiece { bounds, ..piece })
                .collect(),
        ))
    }

    /// Qualify one compact planar bank after real current-source refinement.
    ///
    /// Local regularity is not a common branch: every geometry cover is
    /// submitted together to the coordinate owner before admission. Field
    /// pieces need their own regularity but do not select geometry or a side.
    fn try_refined_fixed<C: RegionSource>(
        &self,
        source: &SourceView<C>,
        coordinates: &SpaceCoordinateRequest<'_>,
        fields: Option<&super::field_interest::PolygonFieldInterest>,
        pieces: &[DemandPiece],
    ) -> Result<Option<TargetAdmission>> {
        if !matches!(coordinates.target_domain(), TopologyDomain::Cartesian) {
            return Ok(None);
        }
        let Some((qualified, _)) =
            self.refine_regular_pieces(source, coordinates, fields, pieces.to_vec())?
        else {
            return Ok(None);
        };
        if let Self::Fields { geometry } = self {
            return Ok(Some(*geometry));
        }
        let geometry_boxes = qualified
            .into_iter()
            .filter(|piece| matches!(piece.role, DemandRole::Geometry))
            .map(|piece| piece.bounds)
            .collect::<Vec<_>>();
        if geometry_boxes.is_empty() {
            return Ok(Some(empty_image_admission(coordinates.target_domain())));
        }
        let Some(regularity) = coordinates.coordinate_boxes_regularity(&geometry_boxes)? else {
            return Ok(None);
        };
        let source_reversed = match coordinates.source_domain() {
            TopologyDomain::Spherical(frame) => {
                let orientation = frame.orientation();
                orientation.longitude_east() != orientation.latitude_north()
            },
            TopologyDomain::Cartesian | TopologyDomain::Chart(_) => false,
        };
        Ok(Some(TargetAdmission::RegionalPlane {
            reverse_native: regularity.reversed()? ^ source_reversed,
        }))
    }

    /// Admit complete Chart support on one held nonsingular affine sheet.
    ///
    /// One geometric hull qualifies the same law for every selected component.
    /// Field boxes qualify independently and do not enlarge geometry's common
    /// bank. The ordinary target sheet excludes its pole by construction; actual
    /// records and literal target incidence remain later obligations.
    fn try_chart_affine<C: RegionSource>(
        &self,
        source: &SourceView<C>,
        reference: &RegionReference,
        coordinates: &SpaceCoordinateRequest<'_>,
        fields: Option<&super::field_interest::PolygonFieldInterest>,
    ) -> Result<Option<TargetAdmission>> {
        let (TopologyDomain::Chart(_), TopologyDomain::Chart(frame)) =
            (coordinates.source_domain(), coordinates.target_domain())
        else {
            return Ok(None);
        };
        let mut field_pieces = Vec::new();
        let mut pending = Vec::new();
        Self::append_field_demands(source, fields, &mut field_pieces, &mut pending)?;
        if !pending.is_empty() {
            return Ok(None);
        }
        for field in field_pieces {
            if coordinates.coordinate_chart_affine(field.bounds)?.is_none() {
                return Ok(None);
            }
        }
        if let Self::Fields { geometry } = self {
            return Ok(Some(*geometry));
        }
        let Some(boxes) = self.coordinate_boxes(source, coordinates, None)? else {
            return Ok(None);
        };
        let Some(bounds) = boxes.into_iter().reduce(|mut first, last| {
            first.include_bounds(last);
            first
        }) else {
            return Ok(Some(empty_image_admission(coordinates.target_domain())));
        };
        let Some(law) = coordinates.coordinate_chart_affine(bounds)? else {
            return Ok(None);
        };
        let north = frame
            .point_from_geodesic(crate::geometry::Point::new_raw_xy(0.0, 90.0))
            .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
        let orientation = frame.orientation();
        Ok(Some(TargetAdmission::Chart {
            frame,
            anchor: MappedGeographicReference::Regional {
                site: RegionalSite::Excluded(north),
                map_reversed: law.reversed()?
                    ^ reference.reverse_native()
                    ^ (orientation.longitude_east() != orientation.latitude_north()),
            },
        }))
    }

    /// Qualify actual line and point uses on one common source-coordinate bank.
    ///
    /// Whole areal faces and source-free guard recipes need their own source
    /// actions; this path neither replaces them with boundaries nor infers a
    /// target exterior from individual samples.
    fn try_regular_source_intervals<C: RegionSource>(
        &self,
        source: &SourceView<C>,
        layout: &super::SelectedLayout,
        reference: &RegionReference,
        coordinates: &SpaceCoordinateRequest<'_>,
    ) -> Result<Option<TargetAdmission>> {
        if !matches!(self, Self::Inspect { .. })
            || !matches!(source, SourceView::Native(_))
            || !matches!(coordinates.target_domain(), TopologyDomain::Cartesian)
            || !matches!(&layout.areal, ArealLayout::Empty)
            || reference
                .roles()
                .iter()
                .any(|role| matches!(role, super::ProofSpan::Wall(_)))
        {
            return Ok(None);
        }
        let mut boxes = Vec::new();
        for (span, role) in reference.roles().iter().enumerate() {
            if matches!(role, super::ProofSpan::Omitted) {
                continue;
            }
            let dart = try_forward_dart(span)?;
            if source.proof_only_span(dart) {
                return Ok(None);
            }
            let Some(primary) = super::source_span_primary(source, dart)? else {
                return Ok(None);
            };
            let (sampling, parameters) = super::source_span_sampling(source, dart, Some(primary))?;
            let Some(covers) =
                regular_source_intervals(source, coordinates, dart, sampling, parameters)?
            else {
                return Ok(None);
            };
            boxes.extend(covers);
        }
        for node in 0..source.node_count() {
            let node =
                u32::try_from(node).map_err(|_| crate::error::ResourceError::SizeOverflow)?;
            if reference.cells().signature.vertex_host(node).is_none() {
                continue;
            }
            let Some(bounds) = seed_positioning_cover(source, node)? else {
                return Ok(None);
            };
            boxes.push(bounds);
        }
        if boxes.is_empty() {
            return Ok(None);
        }
        let Some(proof) = coordinates.coordinate_boxes_regularity(&boxes)? else {
            return Ok(None);
        };
        let source_reversed = match coordinates.source_domain() {
            TopologyDomain::Spherical(frame) => {
                let orientation = frame.orientation();
                orientation.longitude_east() != orientation.latitude_north()
            },
            TopologyDomain::Cartesian | TopologyDomain::Chart(_) => false,
        };
        Ok(Some(TargetAdmission::RegionalPlane {
            reverse_native: proof.reversed()? ^ source_reversed,
        }))
    }

    /// Qualify native source support in one geographic image bank.
    fn try_geographic_source_support<C: RegionSource>(
        &self,
        source: &SourceView<C>,
        layout: &super::SelectedLayout,
        reference: &RegionReference,
        coordinates: &SpaceCoordinateRequest<'_>,
    ) -> Result<Option<TargetAdmission>> {
        self.geographic_source_support(source, layout, reference, coordinates, false)
    }

    fn geographic_source_support<C: RegionSource>(
        &self,
        source: &SourceView<C>,
        layout: &super::SelectedLayout,
        reference: &RegionReference,
        coordinates: &SpaceCoordinateRequest<'_>,
        quotient: bool,
    ) -> Result<Option<TargetAdmission>> {
        use super::sampling::SourceSiteSampler as _;
        use super::source_location::SourceSampleParameter;

        let frame = match coordinates.target_domain() {
            TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => frame,
            TopologyDomain::Cartesian => return Ok(None),
        };
        let Self::Inspect { selection, .. } = self else {
            return Ok(None);
        };
        if !matches!(source, SourceView::Native(_)) || matches!(&layout.areal, ArealLayout::Full) {
            return Ok(None);
        }
        if matches!(coordinates.source_domain(), TopologyDomain::Cartesian) {
            if selection.face_selected(0) {
                return Ok(None);
            }
        } else if !matches!(&layout.areal, ArealLayout::Empty) {
            return Ok(None);
        }
        let mut boxes = Vec::new();
        let mut observations = Vec::new();
        let observe = |point| {
            if quotient {
                // These probes are optional until native quotient admission.
                // A coordinate-local failure can decline the proof; setup,
                // resource and selection changes still propagate.
                Ok(coordinates
                    .observe_source_execution(point)?
                    .into_successful()
                    .ok())
            } else {
                coordinates.observe_sample(point).map(Some)
            }
        };
        if let ArealLayout::Boundaries(walks) = &layout.areal {
            // The unbounded face was excluded above. Every remaining occupied
            // face lies inside its outer boundary's complete Cartesian hull.
            for (_, walk) in walks {
                let mut envelope: Option<Bounds> = None;
                for &dart in walk.darts() {
                    if source.proof_only_span(dart) {
                        return Ok(None);
                    }
                    let Some(bounds) = source.native_span_coordinate_cover(dart)? else {
                        return Ok(None);
                    };
                    envelope = Some(envelope.map_or(bounds, |previous| {
                        Bounds::new_raw(
                            previous.minx().min(bounds.minx()),
                            previous.miny().min(bounds.miny()),
                            previous.maxx().max(bounds.maxx()),
                            previous.maxy().max(bounds.maxy()),
                        )
                    }));
                    for node in source.span_nodes((dart / 2) as usize) {
                        let Some(bounds) = seed_positioning_cover(source, node)? else {
                            return Ok(None);
                        };
                        envelope = Some(envelope.map_or(bounds, |previous| {
                            Bounds::new_raw(
                                previous.minx().min(bounds.minx()),
                                previous.miny().min(bounds.miny()),
                                previous.maxx().max(bounds.maxx()),
                                previous.maxy().max(bounds.maxy()),
                            )
                        }));
                    }
                }
                let (Some(bounds), Some(&dart)) = (envelope, walk.darts().first()) else {
                    return Ok(None);
                };
                let node = source.dart_endpoint(dart, false);
                boxes.push(bounds);
                let Some(observation) = observe(source.site_sampler(node).sample_xy()?)? else {
                    return Ok(None);
                };
                observations.push(observation);
            }
        }
        for (span, role) in reference.roles().iter().enumerate() {
            if matches!(role, super::ProofSpan::Omitted) {
                continue;
            }
            let dart = try_forward_dart(span)?;
            if source.proof_only_span(dart) {
                return Ok(None);
            }
            let Some(primary) = super::source_span_primary(source, dart)? else {
                return Ok(None);
            };
            let (sampling, [first, last]) =
                super::source_span_sampling(source, dart, Some(primary))?;
            let first = SourceSampleParameter::endpoint(false, first);
            let last = SourceSampleParameter::endpoint(true, last);
            let Some(bounds) =
                source.source_interval_coordinate_cover(dart, sampling, [&first, &last])?
            else {
                return Ok(None);
            };
            let point = source
                .parameter_sampler(span, sampling, &first)
                .sample_xy()?;
            boxes.push(bounds);
            let Some(observation) = observe(point)? else {
                return Ok(None);
            };
            observations.push(observation);
        }
        for node in 0..source.node_count() {
            let node =
                u32::try_from(node).map_err(|_| crate::error::ResourceError::SizeOverflow)?;
            if reference.cells().signature.vertex_host(node).is_none() {
                continue;
            }
            let Some(bounds) = seed_positioning_cover(source, node)? else {
                return Ok(None);
            };
            boxes.push(bounds);
            let Some(observation) = observe(source.site_sampler(node).sample_xy()?)? else {
                return Ok(None);
            };
            observations.push(observation);
        }
        let pieces = boxes.iter().copied().zip(&observations).collect::<Vec<_>>();
        let proof = if quotient {
            coordinates.coordinate_chart_quotient_regularity(pieces.iter().copied())?
        } else {
            coordinates.coordinate_geographic_boxes_regularity(pieces.iter().copied())?
        };
        let Some(proof) = proof else {
            return Ok(None);
        };
        let source_reversed = match coordinates.source_domain() {
            TopologyDomain::Spherical(source_frame) => {
                let orientation = source_frame.orientation();
                orientation.longitude_east() != orientation.latitude_north()
            },
            TopologyDomain::Cartesian | TopologyDomain::Chart(_) => false,
        };
        let orientation = frame.orientation();
        let anchor = MappedGeographicReference::Regional {
            site: RegionalSite::Excluded(proof.excluded_target_site()?),
            map_reversed: proof.reversed()?
                ^ reference.reverse_native()
                ^ source_reversed
                ^ (orientation.longitude_east() != orientation.latitude_north()),
        };
        Ok(Some(match coordinates.target_domain() {
            TopologyDomain::Chart(_) => TargetAdmission::Chart { frame, anchor },
            TopologyDomain::Spherical(_) => TargetAdmission::Spherical { frame, anchor },
            TopologyDomain::Cartesian => unreachable!("the geographic target was matched"),
        }))
    }

    /// Resolve a current source whose complete image has bounded local staging.
    ///
    /// Continuation needs total XY images in a one-requested-diagonal collar
    /// and a common branch, not complete containment before target clipping.
    /// This bounds off-window preparation independently of the old whole bank.
    /// An empty replacement needs only finite-success images disjoint
    /// from every requested window for all geometry and field uses.
    fn try_current_image<'map, 'request, C: RegionSource>(
        &self,
        source: &SourceView<C>,
        layout: &super::SelectedLayout,
        reference: &RegionReference,
        coordinates: &'map SpaceCoordinateRequest<'request>,
        fields: Option<&super::field_interest::PolygonFieldInterest>,
        targets: &[Bounds],
        pending: &mut Vec<PendingDemand>,
        probes: &mut observed::AdmissionProbes<'map, 'request>,
    ) -> Result<Option<SourceAdmission>> {
        if pending.iter().any(|demand| {
            !matches!(
                demand,
                PendingDemand::CurrentBankRestriction
                    | PendingDemand::RetainedWindows(_)
                    | PendingDemand::WindowBank(_)
                    | PendingDemand::SourceCovers { .. }
                    | PendingDemand::StalledSourceCovers { .. }
            )
        }) {
            return Ok(None);
        }
        let Some((role, node, seed)) = selected_source_seed(source, layout, fields)? else {
            return Ok(None);
        };
        let probe = probes.observe(seed)?;
        if probes.view(probe).failed() {
            pending.push(PendingDemand::FailedSeed { role, node });
            return Ok(None);
        }
        let geometry_boxes = if layout.points.is_empty()
            && layout.lines.is_empty()
            && matches!(&layout.areal, ArealLayout::Empty)
        {
            Vec::new()
        } else {
            let Some(boxes) = self.coordinate_boxes(source, coordinates, None)? else {
                return Ok(None);
            };
            boxes
        };
        let Some(field_boxes) = Self::demand_boxes(&[], source, coordinates, fields)? else {
            return Ok(None);
        };
        let mut has_pieces = false;
        let mut all_local = true;
        let mut all_excluded = true;
        for (role, boxes) in [
            (DemandRole::Geometry, geometry_boxes),
            (DemandRole::Field, field_boxes),
        ] {
            for bounds in boxes {
                self.nominate_piece_inputs(
                    source,
                    layout,
                    fields,
                    DemandPiece {
                        role,
                        ordinal: 0,
                        bounds,
                    },
                    probes,
                )?;
                let Some(image) = probes.piece_image(source, layout, fields, role, bounds)? else {
                    return Ok(None);
                };
                all_local &= image.domain == crate::crs::CoordinateBoxDomain::AdmittedXY
                    && targets.iter().any(|target| {
                        let width = target.maxx() - target.minx();
                        let height = target.maxy() - target.miny();
                        // A polar preimage of a window meeting its pole can
                        // retain a complete latitude ring. Its radius is at
                        // most the requested diagonal, including a pole at a
                        // tile corner, rather than one axis's shorter width.
                        let collar = width.hypot(height);
                        let limits = [
                            target.minx() - collar,
                            target.miny() - collar,
                            target.maxx() + collar,
                            target.maxy() + collar,
                        ];
                        limits[0] <= image.image[0].lower()
                            && image.image[0].upper() <= limits[2]
                            && limits[1] <= image.image[1].lower()
                            && image.image[1].upper() <= limits[3]
                    });
                let mut excluded = true;
                for &target in targets {
                    if image.image[0].upper() < target.minx()
                        || target.maxx() < image.image[0].lower()
                        || image.image[1].upper() < target.miny()
                        || target.maxy() < image.image[1].lower()
                    {
                        continue;
                    }
                    // A complete backward cover can exclude this actual input
                    // piece even when its optional forward image is coarse.
                    // Unavailable transport is not absence or failed admission.
                    let Some(cover) = coordinates.coordinate_source_cover(bounds, target)? else {
                        excluded = false;
                        break;
                    };
                    if cover.source_bounds()?.is_some() {
                        excluded = false;
                        break;
                    }
                }
                all_excluded &= excluded;
                if !all_local && !all_excluded {
                    return Ok(None);
                }
                has_pieces = true;
            }
        }
        if !has_pieces {
            return Ok(None);
        }
        if all_excluded {
            let empty = super::source_view::DerivedBankView::build(source.native_source(), |_| {
                Ok(super::source_view::BankAssembly::disjoint(Vec::new()))
            })?;
            return Ok(Some(SourceAdmission::Replace {
                replacement: super::source_view::SourceReplacement::Drawing(empty.into_drawing()),
                admission: RequestedAdmission::Complete(empty_image_admission(
                    coordinates.target_domain(),
                )),
            }));
        }
        Ok(self
            .try_observed_regular(source, layout, reference, fields, probes)?
            .map(SourceAdmission::Admitted))
    }

    /// Select a target-local regular Cartesian source using useful forward bounds.
    ///
    /// Each child is the existing source owner's closed window restriction,
    /// including its actual fill. No target table is built. Unavailable or
    /// non-tightening family bounds decline this action rather than inventing a
    /// domain/precision failure. Grid-free common-bank admission is established
    /// first; independent field geometry uses its own driver.
    fn try_forward_native_windows<'map, 'request, C: RegionSource>(
        &self,
        RegionAdmissionInput {
            source,
            layout,
            reference,
            fields,
        }: RegionAdmissionInput<'_, C>,
        coordinates: &'map SpaceCoordinateRequest<'request>,
        targets: &[Bounds],
        prepare_windows: &mut PrepareWindows<'_, C>,
        probes: &mut observed::AdmissionProbes<'map, 'request>,
    ) -> Result<Option<SourceAdmission>> {
        let (Self::Inspect { selection, .. }, SourceView::Native(native)) = (self, source) else {
            return Ok(None);
        };
        if fields.is_some_and(|fields| !fields.is_empty())
            || !matches!(native.source_catalog().domain, TopologyDomain::Cartesian)
            || !matches!(coordinates.source_domain(), TopologyDomain::Cartesian)
            || !matches!(coordinates.target_domain(), TopologyDomain::Cartesian)
            || targets.is_empty()
            || targets.iter().any(|target| {
                ![target.minx(), target.miny(), target.maxx(), target.maxy()]
                    .into_iter()
                    .all(f64::is_finite)
                    || target.minx() >= target.maxx()
                    || target.miny() >= target.maxy()
            })
        {
            return Ok(None);
        }
        let Some(no_grids) = coordinates.no_grid_stages()? else {
            return Ok(None);
        };
        no_grids.check()?;
        let Some(boxes) = self.coordinate_boxes(source, coordinates, None)? else {
            return Ok(None);
        };
        let Some(search) = boxes.into_iter().reduce(|a, b| {
            Bounds::new_raw(
                a.minx().min(b.minx()),
                a.miny().min(b.miny()),
                a.maxx().max(b.maxx()),
                a.maxy().max(b.maxy()),
            )
        }) else {
            return Ok(None);
        };
        if ![search.minx(), search.miny(), search.maxx(), search.maxy()]
            .into_iter()
            .all(f64::is_finite)
        {
            return Ok(None);
        }
        self.nominate_piece_inputs(
            source,
            layout,
            None,
            DemandPiece {
                role: DemandRole::Geometry,
                ordinal: 0,
                bounds: search,
            },
            probes,
        )?;
        let Some(admitted) = self.try_observed_regular(source, layout, reference, None, probes)?
        else {
            return Ok(None);
        };
        let local = |image: Bounds| {
            targets.iter().any(|target| {
                let collar = (target.maxx() - target.minx()).hypot(target.maxy() - target.miny());
                target.minx() - collar <= image.minx()
                    && image.maxx() <= target.maxx() + collar
                    && target.miny() - collar <= image.miny()
                    && image.maxy() <= target.maxy() + collar
            })
        };
        let mut work = vec![(search, None::<Bounds>)];
        let mut retained = Vec::new();
        let mut removed = false;
        let mut ordinal = 0_usize;
        while let Some((bounds, parent_image)) = work.pop() {
            // This executes the real literal-source restriction/membership
            // owner. Splitting a Bounds alone would not establish source children.
            if !windows::contains_selected_support(native, selection, bounds)? {
                continue;
            }
            let piece = DemandPiece {
                role: DemandRole::Geometry,
                ordinal,
                bounds,
            };
            ordinal = ordinal.wrapping_add(1);
            self.nominate_piece_inputs(source, layout, None, piece, probes)?;
            let Some(image) =
                probes.piece_image(source, layout, None, DemandRole::Geometry, bounds)?
            else {
                return Ok(None);
            };
            let image_bounds = Bounds::new_raw(
                image.image[0].lower(),
                image.image[1].lower(),
                image.image[0].upper(),
                image.image[1].upper(),
            );
            if targets.iter().all(|target| {
                image_bounds.maxx() < target.minx()
                    || target.maxx() < image_bounds.minx()
                    || image_bounds.maxy() < target.miny()
                    || target.maxy() < image_bounds.miny()
            }) {
                removed = true;
                continue;
            }
            if image.domain != crate::crs::CoordinateBoxDomain::AdmittedXY
                || ![
                    image_bounds.minx(),
                    image_bounds.miny(),
                    image_bounds.maxx(),
                    image_bounds.maxy(),
                ]
                .into_iter()
                .all(f64::is_finite)
            {
                return Ok(None);
            }
            if local(image_bounds) {
                retained.push(bounds);
                continue;
            }
            if parent_image == Some(image_bounds) {
                return Ok(None);
            }
            let Some(children) = split_demand_piece(piece) else {
                return Ok(None);
            };
            work.extend(children.map(|child| (child.bounds, Some(image_bounds))));
        }
        let Some(hull) = retained.into_iter().reduce(|a, b| {
            Bounds::new_raw(
                a.minx().min(b.minx()),
                a.miny().min(b.miny()),
                a.maxx().max(b.maxx()),
                a.maxy().max(b.maxy()),
            )
        }) else {
            let empty = super::source_view::DerivedBankView::build(source.native_source(), |_| {
                Ok(super::source_view::BankAssembly::disjoint(Vec::new()))
            })?;
            return Ok(Some(SourceAdmission::Replace {
                replacement: super::source_view::SourceReplacement::Drawing(empty.into_drawing()),
                admission: RequestedAdmission::Complete(empty_image_admission(
                    coordinates.target_domain(),
                )),
            }));
        };
        if probes.has_failed_observations() {
            return Ok(None);
        }
        // A hull is only a new conservative selection when the held family
        // itself qualifies its complete range and domain. Retained cell samples
        // cannot grant authority over gaps between them.
        self.nominate_piece_inputs(
            source,
            layout,
            None,
            DemandPiece {
                role: DemandRole::Geometry,
                ordinal,
                bounds: hull,
            },
            probes,
        )?;
        let Some(image) = probes.piece_image(source, layout, None, DemandRole::Geometry, hull)?
        else {
            return Ok(None);
        };
        if image.domain != crate::crs::CoordinateBoxDomain::AdmittedXY
            || !local(Bounds::new_raw(
                image.image[0].lower(),
                image.image[1].lower(),
                image.image[0].upper(),
                image.image[1].upper(),
            ))
        {
            return Ok(None);
        }
        if !removed || hull == search {
            return Ok(Some(SourceAdmission::Admitted(admitted)));
        }
        let Some(drawing) = prepare_windows(native, &[hull])? else {
            return Ok(None);
        };
        Ok(Some(SourceAdmission::Reinspect {
            replacement: super::source_view::SourceReplacement::NativeDrawing(drawing),
        }))
    }

    /// Qualify complete role-specific covers, refining only actual source uses.
    ///
    /// The boolean records whether a strict refinement occurred; exclusion is
    /// itself complete evidence but does not enlarge a previously qualified bank.
    fn refine_regular_pieces<C: RegionSource>(
        &self,
        source: &SourceView<C>,
        coordinates: &SpaceCoordinateRequest<'_>,
        fields: Option<&super::field_interest::PolygonFieldInterest>,
        pending: Vec<DemandPiece>,
    ) -> Result<Option<(Vec<DemandPiece>, bool)>> {
        self.refine_regular_pieces_with(source, fields, pending, |piece| {
            Ok(coordinates
                .coordinate_box_regularity(piece.bounds)?
                .is_some())
        })
    }

    /// Refine actual source pieces under the caller's held family qualification.
    ///
    /// A strict child must qualify, or a source owner must add selection/range
    /// information. Subdividing two unchanged unavailable queries is not progress.
    fn refine_regular_pieces_with<C: RegionSource>(
        &self,
        source: &SourceView<C>,
        fields: Option<&super::field_interest::PolygonFieldInterest>,
        mut pending: Vec<DemandPiece>,
        mut qualifies: impl FnMut(DemandPiece) -> Result<bool>,
    ) -> Result<Option<(Vec<DemandPiece>, bool)>> {
        let mut qualified = Vec::new();
        let mut refined = false;
        while let Some(piece) = pending.pop() {
            if qualifies(piece)? {
                qualified.push(piece);
                continue;
            }
            if self.excludes_current_piece(source, fields, piece)? {
                continue;
            }
            if let Some(children) = split_demand_piece(piece) {
                let [first, second] = children;
                let qualified_children = [qualifies(first)?, qualifies(second)?];
                if qualified_children.into_iter().any(|qualified| qualified) {
                    refined = true;
                    for (child, is_qualified) in children.into_iter().zip(qualified_children) {
                        if is_qualified {
                            qualified.push(child);
                        } else {
                            pending.push(child);
                        }
                    }
                    continue;
                }
            }
            if let Some(children) = self.refine_current_piece(source, fields, piece)? {
                refined = true;
                pending.extend(children);
                continue;
            }
            if let Some(children) = self.refine_by_source_exclusion(source, fields, piece)? {
                refined = true;
                pending.extend(children);
                continue;
            }
            return Ok(None);
        }
        Ok(Some((qualified, refined)))
    }

    /// Refine complete bounded preimages before qualifying their replacement.
    ///
    /// Both source roles are enumerated separately. New closed windows retain
    /// every actual selected or field use and must themselves qualify, including
    /// their generated guards, before the common replacement is constructed.
    fn try_refined_windows<C: RegionSource>(
        &self,
        source: &SourceView<C>,
        coordinates: &SpaceCoordinateRequest<'_>,
        fields: Option<&super::field_interest::PolygonFieldInterest>,
        windows: &[Bounds],
    ) -> Result<Option<SourceAdmission>> {
        if !matches!(source, SourceView::Native(_))
            || !matches!(source.source_catalog().domain, TopologyDomain::Cartesian)
            || !matches!(coordinates.target_domain(), TopologyDomain::Cartesian)
        {
            return Ok(None);
        }
        let mut pending = Vec::new();
        for (ordinal, &bounds) in windows.iter().enumerate() {
            for role in [DemandRole::Geometry, DemandRole::Field] {
                pending.push(DemandPiece {
                    role,
                    ordinal,
                    bounds,
                });
            }
        }
        let Some((qualified, refined)) =
            self.refine_regular_pieces(source, coordinates, fields, pending)?
        else {
            return Ok(None);
        };
        if !refined {
            return Ok(None);
        }
        let retained = qualified
            .into_iter()
            .map(|piece| piece.bounds)
            .collect::<Vec<_>>();
        self.finish_bounded_windows(source, coordinates, &retained, fields)
    }

    /// Finish a completely covered bounded source restriction before mapping.
    ///
    /// Every source-cover query has already succeeded or proved finite-image
    /// exclusion. Regularity applies to the retained source windows, including
    /// their future source-free guards, rather than to the old vertices.
    fn finish_bounded_windows<C: RegionSource>(
        &self,
        source: &SourceView<C>,
        coordinates: &SpaceCoordinateRequest<'_>,
        windows: &[Bounds],
        fields: Option<&super::field_interest::PolygonFieldInterest>,
    ) -> Result<Option<SourceAdmission>> {
        let SourceView::Native(native) = source else {
            return Ok(None);
        };
        if windows.is_empty() {
            // Every original/field cover has a real finite-image exclusion.
            // The requested source is empty; this does not admit the original
            // unrestricted operation's domain or turn an unknown box into empty.
            let empty = super::source_view::DerivedBankView::build(source.native_source(), |_| {
                Ok(super::source_view::BankAssembly::disjoint(Vec::new()))
            })?;
            return Ok(Some(SourceAdmission::Replace {
                replacement: super::source_view::SourceReplacement::Drawing(empty.into_drawing()),
                admission: RequestedAdmission::Complete(empty_image_admission(
                    coordinates.target_domain(),
                )),
            }));
        }
        let mut geometry_windows = Vec::new();
        let mut field_windows = Vec::new();
        if matches!(source.source_catalog().domain, TopologyDomain::Cartesian) {
            let owned_selection;
            let selection = match self {
                Self::Inspect { selection, .. } => selection,
                Self::Fields { .. } => {
                    let Some(rows) = native.native_row_support() else {
                        return Ok(None);
                    };
                    owned_selection = rows.scope(None).selection();
                    &owned_selection
                },
            };
            for &window in windows {
                let restricted =
                    super::window::WindowSource::build_windows(native, &[window], selection)?;
                let selected = restricted.selection();
                if selected.faces.iter().any(|selected| *selected)
                    || selected.spans.iter().any(|selected| *selected)
                    || selected.nodes.iter().any(|selected| *selected)
                {
                    geometry_windows.push(window);
                } else if fields.is_some_and(|fields| {
                    windows::contains_restricted_fields(native, &restricted, fields)
                }) {
                    field_windows.push(window);
                }
            }
        } else {
            // Curved sources need their native selected-interior rectangle
            // query; a coordinate box alone does not classify occupancy.
            geometry_windows.extend_from_slice(windows);
        }

        if geometry_windows.is_empty() && field_windows.is_empty() {
            let empty = super::source_view::DerivedBankView::build(source.native_source(), |_| {
                Ok(super::source_view::BankAssembly::disjoint(Vec::new()))
            })?;
            return Ok(Some(SourceAdmission::Replace {
                replacement: super::source_view::SourceReplacement::Drawing(empty.into_drawing()),
                admission: RequestedAdmission::Complete(empty_image_admission(
                    coordinates.target_domain(),
                )),
            }));
        }

        // Independent field input needs ordinary execution domain, not XY
        // injection or a common geometric side with the selected image.
        for &window in &field_windows {
            if !observed::field_boxes_defined(coordinates, [(window, None)])? {
                return Ok(None);
            }
        }
        let common_reversed = if geometry_windows.is_empty() {
            None
        } else {
            // Matching local orientation signs do not make disconnected
            // selected pieces one regular branch. The held family owns that
            // stronger fact across the actual selected geometry windows.
            let Some(regularity) = coordinates.coordinate_boxes_regularity(&geometry_windows)?
            else {
                return Ok(None);
            };
            let reversed = regularity.reversed()?;
            geometry_windows =
                match windows::coalesce_regular(&geometry_windows, coordinates, reversed)? {
                    Some(windows) => windows,
                    None if !matches!(
                        source.source_catalog().domain,
                        TopologyDomain::Spherical(_)
                    ) =>
                    {
                        geometry_windows
                    },
                    // Curved restriction needs the qualified common boundary
                    // until its source-owned exact union is available.
                    None => return Ok(None),
                };
            // Coalescing can introduce points outside every previous window.
            let Some(regularity) = coordinates.coordinate_boxes_regularity(&geometry_windows)?
            else {
                return Ok(None);
            };
            if regularity.reversed()? != reversed {
                return Ok(None);
            }
            Some(
                reversed
                    ^ match coordinates.source_domain() {
                        TopologyDomain::Spherical(frame) => {
                            let orientation = frame.orientation();
                            orientation.longitude_east() != orientation.latitude_north()
                        },
                        TopologyDomain::Cartesian | TopologyDomain::Chart(_) => false,
                    },
            )
        };
        let closure = match coordinates.source_domain() {
            TopologyDomain::Spherical(frame)
                if common_reversed.is_some()
                    && geometry_windows.iter().any(|bounds| {
                        crate::geometry::same_topological_coordinate(
                            bounds.minx(),
                            -frame.longitude().half_period(),
                        )
                    })
                    && geometry_windows.iter().any(|bounds| {
                        crate::geometry::same_topological_coordinate(
                            bounds.maxx(),
                            frame.longitude().half_period(),
                        )
                    })
                    && coordinates.coordinate_spherical_seam_is_continuous()? =>
            {
                super::source_view::WindowClosure::CommonBank
            },
            TopologyDomain::Cartesian | TopologyDomain::Chart(_) | TopologyDomain::Spherical(_) => {
                super::source_view::WindowClosure::SeparateBanks
            },
        };
        geometry_windows.extend(field_windows);
        let reverse_native = match self {
            Self::Fields { geometry } => {
                let existing = match geometry {
                    TargetAdmission::Plane { reverse_native }
                    | TargetAdmission::RegionalPlane { reverse_native } => *reverse_native,
                    TargetAdmission::CurvePlane
                    | TargetAdmission::Chart { .. }
                    | TargetAdmission::Spherical { .. } => {
                        return Ok(None);
                    },
                };
                if common_reversed.is_some_and(|common| common != existing) {
                    return Ok(None);
                }
                existing
            },
            Self::Inspect { .. } => common_reversed.unwrap_or(false),
        };
        // The held family owns one regular selected bank; compact windows have
        // finite continuous images and target infinity is unselected. Physical
        // seam closure needs its additional source-surface law. Literal target
        // incidence is admitted later with the same source face ancestry.
        Ok(Some(SourceAdmission::Replace {
            replacement: super::source_view::SourceReplacement::Windows {
                windows: geometry_windows,
                closure,
            },
            admission: RequestedAdmission::Complete(TargetAdmission::RegionalPlane {
                reverse_native,
            }),
        }))
    }

    /// Complete source-coordinate demand without a sampled-boundary inference.
    fn coordinate_boxes<C: RegionSource>(
        &self,
        source: &SourceView<C>,
        coordinates: &SpaceCoordinateRequest<'_>,
        fields: Option<&super::field_interest::PolygonFieldInterest>,
    ) -> Result<Option<Vec<Bounds>>> {
        let owned_support;
        let support = if let Some(current) = source.current_bank_envelopes()? {
            owned_support = current;
            &owned_support
        } else {
            match self {
                Self::Inspect { support, .. } => support,
                Self::Fields { .. } => {
                    let SourceView::Native(native) = source else {
                        return Ok(None);
                    };
                    if !matches!(native.source_catalog().domain, TopologyDomain::Cartesian) {
                        return Ok(None);
                    }
                    let Some(rows) = native.native_row_support() else {
                        return Ok(None);
                    };
                    let selection = rows.scope(None).selection();
                    let Some(support) = closed_cartesian_support(native, &selection)? else {
                        return Ok(None);
                    };
                    owned_support = support;
                    &owned_support
                },
            }
        };
        let boxes = Self::demand_boxes(support, source, coordinates, fields)?;
        if boxes.is_some() {
            return Ok(boxes);
        }
        let SourceView::Native(native) = source else {
            return Ok(None);
        };
        if !matches!(native.source_catalog().domain, TopologyDomain::Cartesian) {
            return Ok(None);
        }
        let Self::Inspect { selection, .. } = self else {
            return Ok(None);
        };
        // An unavailable original summary is not proof that the selected
        // current drawing is unbounded. Its own closed cells may supply a
        // complete finite cover without reintroducing any retired source.
        let Some(current) = closed_cartesian_support(native, selection)? else {
            return Ok(None);
        };
        Self::demand_boxes(&current, source, coordinates, fields)
    }

    /// Admit independent field geometry on an actual continuous regular bank.
    ///
    /// Each probe belongs to the independently demanded field geometry, including
    /// when no geometry layout survives. A bounded request reaches its source
    /// restriction first; an undefined off-window field endpoint is never
    /// executed just to prepare a box query.
    fn try_fields_regular<C: RegionSource>(
        &self,
        source: &SourceView<C>,
        layout: &super::SelectedLayout,
        coordinates: &SpaceCoordinateRequest<'_>,
        fields: Option<&super::field_interest::PolygonFieldInterest>,
        probes: &mut observed::AdmissionProbes<'_, '_>,
    ) -> Result<Option<TargetAdmission>> {
        let Self::Fields { geometry } = self else {
            return Ok(None);
        };
        let Some(boxes) = Self::demand_boxes(&[], source, coordinates, fields)? else {
            return Ok(None);
        };
        for bounds in boxes {
            self.nominate_piece_inputs(
                source,
                layout,
                fields,
                DemandPiece {
                    role: DemandRole::Field,
                    ordinal: 0,
                    bounds,
                },
                probes,
            )?;
            if probes
                .qualified_piece(source, layout, fields, DemandRole::Field, bounds)?
                .is_none()
            {
                return Ok(None);
            }
        }
        Ok(Some(*geometry))
    }

    fn demand_boxes<C: RegionSource>(
        support: &[SourceEnvelope],
        source: &SourceView<C>,
        coordinates: &SpaceCoordinateRequest<'_>,
        fields: Option<&super::field_interest::PolygonFieldInterest>,
    ) -> Result<Option<Vec<Bounds>>> {
        let mut boxes = Vec::with_capacity(support.len());
        let mut ordinary_spherical = None;
        for cover in support {
            let Some(bounds) =
                Self::envelope_bounds(cover, source, coordinates, &mut ordinary_spherical)?
            else {
                return Ok(None);
            };
            boxes.push(bounds);
        }
        let mut pieces = Vec::new();
        let mut pending = Vec::new();
        Self::append_field_demands(source, fields, &mut pieces, &mut pending)?;
        if !pending.is_empty() {
            return Ok(None);
        }
        boxes.extend(pieces.into_iter().map(|piece| piece.bounds));
        Ok(Some(boxes))
    }

    /// Convert one complete source envelope while sharing spherical sheet proof.
    fn envelope_bounds<C: RegionSource>(
        envelope: &SourceEnvelope,
        source: &SourceView<C>,
        coordinates: &SpaceCoordinateRequest<'_>,
        ordinary_spherical: &mut Option<bool>,
    ) -> Result<Option<Bounds>> {
        Ok(match envelope {
            SourceEnvelope::Coordinates(bounds) => Some(*bounds),
            SourceEnvelope::NormalSphere(normal) => {
                let TopologyDomain::Spherical(frame) = coordinates.source_domain() else {
                    return Ok(None);
                };
                let ordinary = *ordinary_spherical.get_or_insert_with(|| {
                    super::domain::ordinary_spherical_endpoints(source, frame)
                });
                if ordinary && let Some(bounds) = coordinates.normal_sphere_source_box(*normal) {
                    return Ok(Some(bounds));
                }
                let bounds = match coordinates.angular_normal_source_box(*normal) {
                    Some(bounds) => Some(bounds),
                    None => coordinates.polar_normal_source_box(*normal)?,
                };
                let Some(bounds) = bounds else {
                    return Ok(None);
                };
                if ordinary && source.unchanged_spherical_source().is_some() {
                    // This envelope belongs to selected native normal support,
                    // whose unchanged decoder publishes its principal sheet.
                    // Unselected cube guards and other disconnected components
                    // are not members of this particular support envelope.
                    // Literal endpoint aliases and changed/one-sided samplers
                    // still require the complete current-input check below.
                    return Ok(Some(bounds));
                }
                Self::spherical_sampler_in_bounds(source, bounds)?.then_some(bounds)
            },
            SourceEnvelope::Unbounded => None,
        })
    }

    /// Whether actual current geometry samplers stay inside this input sheet.
    ///
    /// A normal-ray envelope alone does not cover lifted literal coordinates or
    /// independent approaches. Original field inputs retain their separate owner.
    fn spherical_sampler_in_bounds(source: &impl RegionSource, bounds: Bounds) -> Result<bool> {
        use super::source_location::SourceSampleParameter;

        let contains = |input: Bounds| {
            bounds.minx() <= input.minx()
                && input.maxx() <= bounds.maxx()
                && bounds.miny() <= input.miny()
                && input.maxy() <= bounds.maxy()
        };
        for node in 0..source.node_count() {
            let node =
                u32::try_from(node).map_err(|_| crate::error::ResourceError::SizeOverflow)?;
            let Some(input) = seed_positioning_cover(source, node)? else {
                return Ok(false);
            };
            if !contains(input) {
                return Ok(false);
            }
        }
        for span in 0..source.span_count() {
            let dart = try_forward_dart(span)?;
            let (sampling, parameters) = if source.proof_only_span(dart) {
                (super::SpanSampling::Guard, [
                    crate::geometry::ExactRational::zero(),
                    crate::geometry::ExactRational::one(),
                ])
            } else {
                let primary = super::source_span_primary(source, dart)?;
                super::source_span_sampling(source, dart, primary)?
            };
            let first = SourceSampleParameter::endpoint(false, parameters[0].clone());
            let last = SourceSampleParameter::endpoint(true, parameters[1].clone());
            let Some(input) =
                source.source_interval_coordinate_cover(dart, sampling, [&first, &last])?
            else {
                return Ok(false);
            };
            if !contains(input) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Admit compact ordinary support on one actual fixed regular planar bank.
    ///
    /// This is not a finite-image box or target absence assertion. Compactness
    /// and the complete regular map give a finite continuous model image; native
    /// numerical/record failures and literal image admission remain separate.
    fn try_fixed<C: RegionSource>(
        &self,
        source: &SourceView<C>,
        coordinates: &SpaceCoordinateRequest<'_>,
        fields: Option<&super::field_interest::PolygonFieldInterest>,
    ) -> Result<Option<TargetAdmission>> {
        if !matches!(coordinates.target_domain(), TopologyDomain::Cartesian) {
            return Ok(None);
        }
        let Some(boxes) = self.coordinate_boxes(source, coordinates, None)? else {
            return Ok(None);
        };
        if let Some(fields) = fields
            && !fields_defined(source, coordinates, fields)?
        {
            return Ok(None);
        }
        if boxes.is_empty() {
            return Ok(Some(empty_image_admission(coordinates.target_domain())));
        }
        // A common branch belongs to the coordinate owner. Equal orientation
        // signs on unrelated boxes cannot establish an injective union.
        let Some(regularity) = coordinates.coordinate_boxes_regularity(&boxes)? else {
            return Ok(None);
        };
        let source_reversed = match coordinates.source_domain() {
            TopologyDomain::Spherical(frame) => {
                let orientation = frame.orientation();
                orientation.longitude_east() != orientation.latitude_north()
            },
            TopologyDomain::Cartesian | TopologyDomain::Chart(_) => false,
        };
        Ok(Some(TargetAdmission::RegionalPlane {
            reverse_native: regularity.reversed()? ^ source_reversed,
        }))
    }

    /// Resolve the complete support through one regular actual coordinate bank.
    ///
    /// Unavailable boxes retain the obligation. A normal-sphere cover needs both
    /// the actual declared frame and ordinary stored endpoint spellings before
    /// it can be used as a literal source-coordinate cover.
    pub(super) fn try_regular<C: RegionSource>(
        &self,
        source: &SourceView<C>,
        layout: &super::SelectedLayout,
        coordinates: &SpaceCoordinateRequest<'_>,
    ) -> Result<Option<TargetAdmission>> {
        // An edge-free Full selection has no seed; its selected face needs a
        // whole-surface law rather than a guessed point. A banked view can use
        // its current complete covers, including generated guards and approaches.
        if layout.points.is_empty()
            && layout.lines.is_empty()
            && !matches!(&layout.areal, ArealLayout::Boundaries(walks) if !walks.is_empty())
        {
            return Ok(None);
        }
        let Some(boxes) = self.coordinate_boxes(source, coordinates, None)? else {
            return Ok(None);
        };
        if boxes.is_empty() {
            return Ok(None);
        }
        let source_coordinates_reversed = match coordinates.source_domain() {
            TopologyDomain::Spherical(frame) => {
                let orientation = frame.orientation();
                orientation.longitude_east() != orientation.latitude_north()
            },
            TopologyDomain::Cartesian | TopologyDomain::Chart(_) => false,
        };
        super::domain::regular_box_admission(
            coordinates,
            boxes,
            super::domain::selected_seed(source, layout)?,
            source_coordinates_reversed,
        )
    }
}

/// Prove a source seed's complete positioning is outside every retained window.
fn source_seed_excluded<C: RegionSource>(
    source: &SourceView<C>,
    _coordinates: &SpaceCoordinateRequest<'_>,
    fields: Option<&super::field_interest::PolygonFieldInterest>,
    role: DemandRole,
    node: u32,
    windows: &[Bounds],
) -> Result<bool> {
    if windows.is_empty() {
        return Ok(true);
    }
    if matches!(role, DemandRole::Field) {
        let Some(covers) = field_seed_covers(source, fields, node)? else {
            return Ok(false);
        };
        return Ok(covers.iter().all(|cover| {
            windows
                .iter()
                .all(|window| intersect_bounds(*cover, *window).is_none())
        }));
    }
    let Some(cover) = seed_positioning_cover(source, node)? else {
        return Ok(false);
    };
    Ok(windows
        .iter()
        .all(|window| intersect_bounds(cover, *window).is_none()))
}

/// Complete current Cartesian field covers for every use incident to one seed.
fn field_seed_covers<C: RegionSource>(
    source: &SourceView<C>,
    fields: Option<&super::field_interest::PolygonFieldInterest>,
    node: u32,
) -> Result<Option<Vec<Bounds>>> {
    let Some(fields) = fields else {
        return Ok(None);
    };
    if !matches!(source.source_catalog().domain, TopologyDomain::Cartesian) {
        return Ok(None);
    }
    let incident = super::field_interest::PolygonFieldInterest {
        spans: fields
            .spans
            .iter()
            .copied()
            .filter(|field| source.span_nodes(field.span).contains(&node))
            .collect(),
        points: fields
            .points
            .iter()
            .copied()
            .filter(|field| field.node == node)
            .collect(),
    };
    if incident.is_empty() {
        return Ok(None);
    }
    let mut pieces = Vec::new();
    let mut unresolved = Vec::new();
    SourceObligations::append_field_demands(source, Some(&incident), &mut pieces, &mut unresolved)?;
    if !unresolved.is_empty() {
        return Ok(None);
    }
    let covers = pieces
        .into_iter()
        .map(|piece| piece.bounds)
        .collect::<Vec<_>>();
    Ok((!covers.is_empty()).then_some(covers))
}

/// Operation-local endpoint inputs for the active field members at each node.
///
/// A source node's request row and all authentic field uses are visited once;
/// unrelated polygon requests never enter this operation's source visitor.
/// Source errors abort the admission attempt and retire this directory.
struct FieldNodeCovers<'source, C> {
    source: &'source C,
    members: std::collections::BTreeSet<(u32, usize)>,
    nodes: std::collections::BTreeMap<(u32, usize), Option<FieldNodeDemand>>,
}

/// Complete endpoint covers together with their authentic executable inputs.
///
/// An uncertain positioning cover does not reconstruct its actual source input,
/// and a box cannot preserve an input's literal signed-zero spelling.
struct FieldNodeDemand {
    /// Parallel entries retain each input's own positioning/sheet enclosure.
    covers: Vec<Bounds>,
    inputs: Vec<crate::geometry::Point>,
}

impl<'source, C: RegionSource> FieldNodeCovers<'source, C> {
    fn new(source: &'source C, fields: &super::field_interest::PolygonFieldInterest) -> Self {
        let mut members = std::collections::BTreeSet::new();
        for field in &fields.spans {
            for node in source.span_nodes(field.span) {
                members.insert((node, field.polygon));
            }
        }
        for field in &fields.points {
            members.insert((field.node, field.polygon));
        }
        Self {
            source,
            members,
            nodes: std::collections::BTreeMap::new(),
        }
    }

    fn node(&mut self, node: u32, polygon: usize) -> Result<Option<&[Bounds]>> {
        if self
            .nodes
            .range((node, usize::MIN)..=(node, usize::MAX))
            .next()
            .is_none()
        {
            self.collect_node(node)?;
        }
        Ok(self
            .nodes
            .get(&(node, polygon))
            .and_then(|demand| demand.as_ref().map(|demand| demand.covers.as_slice())))
    }

    /// Lend actual geometry/field input spellings from the same endpoint visit.
    fn node_inputs(
        &mut self,
        node: u32,
        polygon: usize,
    ) -> Result<Option<&[crate::geometry::Point]>> {
        self.node(node, polygon)?;
        Ok(self
            .nodes
            .get(&(node, polygon))
            .and_then(|demand| demand.as_ref().map(|demand| demand.inputs.as_slice())))
    }

    fn collect_node(&mut self, node: u32) -> Result<()> {
        let members = self.members.range((node, usize::MIN)..=(node, usize::MAX));
        for &member in members {
            self.nodes.insert(member, None);
        }
        if self
            .nodes
            .range((node, usize::MIN)..=(node, usize::MAX))
            .next()
            .is_none()
        {
            return Ok(());
        }
        let mut geometry = Vec::new();
        let mut inputs = Vec::new();
        let mut complete = true;
        super::sampling::try_for_each_geometry_use(&self.source.site_sampler(node), |input| {
            let point = input.sample_xy()?;
            let Some(position) = super::sampling::source_position_bounds(input)? else {
                complete = false;
                return Ok(());
            };
            geometry.push(Bounds::new_raw(
                position.lower[0].outward_bounds()?.0.min(point.x),
                position.lower[1].outward_bounds()?.0.min(point.y),
                position.upper[0].outward_bounds()?.1.max(point.x),
                position.upper[1].outward_bounds()?.1.max(point.y),
            ));
            inputs.push(point);
            Ok(())
        })?;
        if !complete || geometry.is_empty() {
            return Ok(());
        }
        let Some(row) = self
            .source
            .request_nodes(&[node], CoordinateAxes::XYZ)?
            .pop()
        else {
            return Ok(());
        };
        let catalog = self.source.source_catalog();
        let requests = row
            .requests
            .into_iter()
            .filter(|request| {
                catalog
                    .source_polygon(request.root())
                    .is_some_and(|polygon| self.members.contains(&(node, polygon)))
            })
            .collect::<Vec<_>>();
        for request in &requests {
            let polygon = catalog
                .source_polygon(request.root())
                .expect("the filtered request belongs to an active polygon");
            self.nodes
                .get_mut(&(node, polygon))
                .expect("every requested member was indexed for this node")
                .get_or_insert_with(|| FieldNodeDemand {
                    covers: geometry.clone(),
                    inputs: inputs.clone(),
                });
        }
        let mut seen = std::collections::BTreeSet::new();
        let mut unavailable = std::collections::BTreeSet::new();
        let nodes = &mut self.nodes;
        self.source
            .visit_node_field_sources(node, &requests, |request, position| {
                let polygon = catalog
                    .source_polygon(request.root())
                    .expect("the requested field belongs to an active polygon");
                let (minx, maxx) = (position.x, position.x);
                let (miny, maxy) = (position.y, position.y);
                if [minx, miny, maxx, maxy].into_iter().all(f64::is_finite) {
                    let demand = nodes
                        .get_mut(&(node, polygon))
                        .expect("every visited member was indexed for this node")
                        .as_mut()
                        .expect("every visited member has an active request");
                    demand.covers.push(Bounds::new_raw(minx, miny, maxx, maxy));
                    demand.inputs.push(position);
                    seen.insert(polygon);
                } else {
                    unavailable.insert(polygon);
                }
                Ok(())
            })?;
        for (&(_, polygon), demand) in nodes.range_mut((node, usize::MIN)..=(node, usize::MAX)) {
            if !seen.contains(&polygon) || unavailable.contains(&polygon) {
                *demand = None;
            }
        }
        Ok(())
    }
}

/// Retain a member's endpoint inputs or name its unresolved source use.
fn append_field_node_demand<C: RegionSource>(
    nodes: &mut FieldNodeCovers<'_, C>,
    node: u32,
    polygon: usize,
    pieces: &mut Vec<DemandPiece>,
    pending: &mut Vec<PendingDemand>,
    ordinal: &mut usize,
) -> Result<()> {
    let Some(bounds) = nodes.node(node, polygon)? else {
        pending.push(PendingDemand::CurrentFieldPoint { node, polygon });
        return Ok(());
    };
    for &bounds in bounds {
        pieces.push(DemandPiece {
            role: DemandRole::Field,
            ordinal: *ordinal,
            bounds,
        });
        *ordinal = ordinal.wrapping_add(1);
    }
    Ok(())
}

/// Cover the mapper's actual span recipe and this member's endpoint field uses.
#[cfg(test)]
pub(super) fn field_span_covers<C: RegionSource>(
    source: &C,
    field: super::field_interest::PolygonFieldSpan,
) -> Result<Option<Vec<Bounds>>> {
    let fields = super::field_interest::PolygonFieldInterest {
        spans: vec![field],
        points: Vec::new(),
    };
    let mut nodes = FieldNodeCovers::new(source, &fields);
    let Some(cover) = field_span_interval_cover(source, field.span)? else {
        return Ok(None);
    };
    let mut covers = vec![cover];
    for node in source.span_nodes(field.span) {
        let Some(endpoint) = nodes.node(node, field.polygon)? else {
            return Ok(None);
        };
        covers.extend_from_slice(endpoint);
    }
    Ok(Some(covers))
}

/// Cover the actual geometry recipe of one independently demanded field span.
fn field_span_interval_cover<C: RegionSource>(source: &C, span: usize) -> Result<Option<Bounds>> {
    use super::source_location::SourceSampleParameter;

    let dart = try_forward_dart(span)?;
    if source.proof_only_span(dart) {
        return Ok(None);
    }
    let primary = super::source_span_primary(source, dart)?;
    let (sampling, [first, last]) = super::source_span_sampling(source, dart, primary)?;
    let first = SourceSampleParameter::Event {
        end: false,
        parameter: first,
    };
    let last = SourceSampleParameter::Event {
        end: true,
        parameter: last,
    };
    let Some(cover) = source.source_interval_coordinate_cover(dart, sampling, [&first, &last])?
    else {
        return Ok(None);
    };
    if ![cover.minx(), cover.miny(), cover.maxx(), cover.maxy()]
        .into_iter()
        .all(f64::is_finite)
    {
        return Ok(None);
    }
    Ok(Some(cover))
}

/// Exercise one field carrier through its ordinary endpoint directory.
#[cfg(test)]
fn field_span_defined_by_intervals<C: RegionSource>(
    source: &C,
    coordinates: &SpaceCoordinateRequest<'_>,
    field: super::field_interest::PolygonFieldSpan,
) -> Result<bool> {
    let fields = super::field_interest::PolygonFieldInterest {
        spans: vec![field],
        points: Vec::new(),
    };
    let mut nodes = FieldNodeCovers::new(source, &fields);
    for node in source.span_nodes(field.span) {
        let Some(covers) = nodes.node(node, field.polygon)? else {
            return Ok(false);
        };
        if !observed::field_boxes_defined(coordinates, covers.iter().map(|&bounds| (bounds, None)))?
        {
            return Ok(false);
        }
    }
    field_span_interval_defined(source, coordinates, field.span)
}

/// Qualify one field carrier by source-issued intervals when its whole box fails.
///
/// Each refinement must qualify one child and, when the parent cover is known,
/// strictly tighten the remaining child's cover. An unavailable station or
/// cover leaves this demand unresolved; it is not evidence of absence.
fn field_span_interval_defined<C: RegionSource>(
    source: &C,
    coordinates: &SpaceCoordinateRequest<'_>,
    span: usize,
) -> Result<bool> {
    use super::source_location::SourceSampleParameter;

    let dart = try_forward_dart(span)?;
    if source.proof_only_span(dart) {
        return Ok(false);
    }
    let primary = super::source_span_primary(source, dart)?;
    let (sampling, [first, last]) = super::source_span_sampling(source, dart, primary)?;
    Ok(refine_source_interval_covers(
        source,
        dart,
        sampling,
        [
            SourceSampleParameter::endpoint(false, first),
            SourceSampleParameter::endpoint(true, last),
        ],
        |bounds| observed::field_boxes_defined(coordinates, [(bounds, None)]),
    )?
    .is_some())
}

/// Qualify a span through source-issued strict refinements of its actual recipe.
///
/// Returned boxes cover the complete source interval and retain the separate
/// branch proofs for the caller's common-bank decision.
fn regular_source_intervals<C: RegionSource>(
    source: &C,
    coordinates: &SpaceCoordinateRequest<'_>,
    dart: u32,
    sampling: super::SpanSampling,
    [first, last]: [crate::geometry::ExactRational; 2],
) -> Result<Option<Vec<Bounds>>> {
    use super::source_location::SourceSampleParameter;

    refine_source_interval_covers(
        source,
        dart,
        sampling,
        [
            SourceSampleParameter::endpoint(false, first),
            SourceSampleParameter::endpoint(true, last),
        ],
        |bounds| Ok(coordinates.coordinate_box_regularity(bounds)?.is_some()),
    )
}

/// Refine complete recipes while their source enclosures make strict progress.
///
/// Both unqualified children retain work; neither can be omitted merely because
/// its sibling also needs refinement. An authentic midpoint's point-sized query
/// checks local capability availability only, never whole-interval admission.
/// Missing laws, stalled clocks or unchanged enclosures retain the obligation.
fn refine_source_interval_covers<C: RegionSource>(
    source: &C,
    dart: u32,
    sampling: super::SpanSampling,
    limits: [super::source_location::SourceSampleParameter; 2],
    mut qualifies: impl FnMut(Bounds) -> Result<bool>,
) -> Result<Option<Vec<Bounds>>> {
    use super::sampling::SourceSiteSampler as _;
    use super::source_location::SourceSampleParameter;
    use super::source_placement::SourceInterior;

    let interval = |limits: &[SourceSampleParameter; 2]| -> Result<Option<Bounds>> {
        let Some(bounds) =
            source.source_interval_coordinate_cover(dart, sampling, [&limits[0], &limits[1]])?
        else {
            return Ok(None);
        };
        if ![bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()]
            .into_iter()
            .all(f64::is_finite)
        {
            return Ok(None);
        }
        Ok(Some(bounds))
    };
    let first = match interval(&limits)? {
        Some(bounds) => Some((bounds, qualifies(bounds)?)),
        None => None,
    };
    let mut pending = vec![(limits, first)];
    let mut qualified = Vec::new();
    while let Some((limits, previous)) = pending.pop() {
        if let Some((bounds, true)) = previous {
            qualified.push(bounds);
            continue;
        }
        let SourceInterior::Station(middle) = source.source_interval_station(
            dart,
            sampling,
            [&limits[0], &limits[1]],
            &crate::geometry::ExactRational::from_f64(0.5),
        )?
        else {
            return Ok(None);
        };
        let point = source
            .parameter_sampler((dart / 2) as usize, sampling, &middle)
            .sample_xy()?;
        if !qualifies(Bounds::new_raw(point.x, point.y, point.x, point.y))? {
            // Splitting cannot manufacture an unavailable local family law.
            // This point is not appended as coverage for either child.
            return Ok(None);
        }
        let left = [limits[0].clone(), middle.clone()];
        let right = [middle, limits[1].clone()];
        let (Some(left_bounds), Some(right_bounds)) = (interval(&left)?, interval(&right)?) else {
            return Ok(None);
        };
        let left_proof = (left_bounds, qualifies(left_bounds)?);
        let right_proof = (right_bounds, qualifies(right_bounds)?);
        for (next, proof) in [(right, right_proof), (left, left_proof)] {
            if !proof.1
                && let Some((parent, _)) = previous
                && (proof.0 == parent
                    || proof.0.minx() < parent.minx()
                    || proof.0.miny() < parent.miny()
                    || proof.0.maxx() > parent.maxx()
                    || proof.0.maxy() > parent.maxy())
            {
                return Ok(None);
            }
            pending.push((next, Some(proof)));
        }
    }
    Ok(Some(qualified))
}

/// Enclose the complete unchanged spherical selection in one principal bank.
///
/// The native carriers enclose the physical boundary; actual sampler and site
/// covers additionally retain their literal inputs. The complement of a
/// strictly interior ordinary rectangle on the sphere is connected. Once the
/// boundary misses that complement and a pole there is unselected, no part of
/// the selected area can occupy the complement.
fn spherical_selected_bank(
    source: &impl RegionSource,
    original: &RetainedSphericalSource,
    selection: &CellSelection,
) -> Result<Option<Bounds>> {
    use super::source_location::SourceSampleParameter;
    use crate::geometry::interval::Interval;

    let TopologyDomain::Spherical(frame) = source.source_catalog().domain else {
        return Ok(None);
    };
    // Once the closed boundary lies in an ordinary rectangular bank, its
    // complement on the sphere is connected and contains both poles. The
    // selected support cannot fill that exterior without selecting a pole.
    if original.covered_poles()?.into_iter().any(|covered| covered) {
        return Ok(None);
    }
    let mut hull: Option<Bounds> = None;
    let mut include = |bounds| {
        hull = Some(hull.map_or(bounds, |mut current| {
            current.include_bounds(bounds);
            current
        }));
    };
    let mut nodes = selection.nodes.clone();
    for (span, &selected) in selection.spans.iter().enumerate() {
        if !selected {
            continue;
        }
        let dart = u32::try_from(span)
            .map_err(|_| crate::error::ResourceError::SizeOverflow)?
            .wrapping_mul(2);
        let Some(covers) = original.sampler_cover(span, Interval::from_bounds(0.0, 1.0))? else {
            return Ok(None);
        };
        for cover in covers {
            include(cover);
        }
        let primary = super::source_span_primary(source, dart)?;
        let (sampling, [first, last]) = super::source_span_sampling(source, dart, primary)?;
        let limits = [
            SourceSampleParameter::endpoint(false, first),
            SourceSampleParameter::endpoint(true, last),
        ];
        let Some(cover) =
            source.source_interval_coordinate_cover(dart, sampling, limits.each_ref())?
        else {
            return Ok(None);
        };
        include(cover);
        for node in source.span_nodes(span) {
            *nodes
                .get_mut(node as usize)
                .expect("selected span endpoints belong to the source node census") = true;
        }
    }
    for (node, selected) in nodes.into_iter().enumerate() {
        if selected {
            let node =
                u32::try_from(node).map_err(|_| crate::error::ResourceError::SizeOverflow)?;
            let Some(cover) = seed_positioning_cover(source, node)? else {
                return Ok(None);
            };
            include(cover);
        }
    }
    Ok(hull.filter(|bounds| frame.bounds_certify_ordinary_support(*bounds)))
}

/// Cover every authentic geometry-use leaf of one current source node.
pub(super) fn seed_positioning_cover<C: RegionSource>(
    source: &C,
    node: u32,
) -> Result<Option<Bounds>> {
    super::source_view::geometry_positioning_cover(&source.site_sampler(node))
}

/// Discard a prior native failure only when replacement excludes its source use.
fn replacement_excludes_failed_seeds<C: RegionSource>(
    source: &SourceView<C>,
    coordinates: &SpaceCoordinateRequest<'_>,
    fields: Option<&super::field_interest::PolygonFieldInterest>,
    admission: &SourceAdmission,
    pending: &[PendingDemand],
) -> Result<bool> {
    for demand in pending {
        let PendingDemand::FailedSeed { role, node, .. } = demand else {
            if !matches!(demand, PendingDemand::WindowBank(_)) {
                return Ok(false);
            }
            continue;
        };
        let excluded = match admission {
            SourceAdmission::Replace {
                replacement: super::source_view::SourceReplacement::Windows { windows, .. },
                ..
            } => source_seed_excluded(source, coordinates, fields, *role, *node, windows)?,
            // The bounded-window owner issues a drawing here only for a
            // source proven empty across geometry and field roles.
            SourceAdmission::Replace {
                replacement: super::source_view::SourceReplacement::Drawing(_),
                ..
            } => true,
            // Current-window coordinates describe logical bank positions, not
            // necessarily this failed use's one-sided executor input.
            SourceAdmission::Replace {
                replacement:
                    super::source_view::SourceReplacement::CurrentWindows(_)
                    | super::source_view::SourceReplacement::NativeDrawing(_),
                ..
            }
            | SourceAdmission::Admitted(_)
            | SourceAdmission::Reinspect { .. } => false,
        };
        if !excluded {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Intersect two closed finite source covers, preserving their shared boundary.
///
/// The coordinate owner's preimage is conditional on the supplied source box.
/// Intersecting before bank qualification avoids demanding a regular map on
/// unrelated points outside that box; it does not claim source occupancy.
fn intersect_bounds(first: Bounds, second: Bounds) -> Option<Bounds> {
    let minx = first.minx().max(second.minx());
    let miny = first.miny().max(second.miny());
    let maxx = first.maxx().min(second.maxx());
    let maxy = first.maxy().min(second.maxy());
    (minx <= maxx && miny <= maxy).then(|| Bounds::new_raw(minx, miny, maxx, maxy))
}

/// Closed source-window membership of an actual native input.
fn point_in_bounds(point: crate::geometry::Point, bounds: Bounds) -> bool {
    bounds.minx() <= point.x
        && point.x <= bounds.maxx()
        && bounds.miny() <= point.y
        && point.y <= bounds.maxy()
}

/// Complete finite closed support of the SAME straight native drawing.
///
/// A bounded Cartesian face lies in the hull of its boundary. Occupied infinity
/// remains unbounded; native and exact endpoint/source-positioning bounds are
/// retained before narrowing, including independent line and point support.
fn closed_cartesian_support(
    source: &impl RegionSource,
    selection: &CellSelection,
) -> Result<Option<Vec<SourceEnvelope>>> {
    if selection.face_selected(0) {
        return Ok(None);
    }
    let mut selected = selection.nodes.clone();
    let mut bounds: Option<Bounds> = None;
    for span in 0..source.span_count() {
        let dart = (span as u32).wrapping_mul(2);
        if selection.covers_span(source, span) {
            // A span's complete source-positioning cover can be wider than its
            // published endpoint pair. Do not silently discard an unavailable
            // cover or infer that endpoints enclose every retained source use.
            let Some(cover) = source.native_span_coordinate_cover(dart)? else {
                return Ok(None);
            };
            bounds = Some(bounds.map_or(cover, |previous| {
                Bounds::new_raw(
                    previous.minx().min(cover.minx()),
                    previous.miny().min(cover.miny()),
                    previous.maxx().max(cover.maxx()),
                    previous.maxy().max(cover.maxy()),
                )
            }));
            for node in source.span_nodes(span) {
                *selected
                    .get_mut(node as usize)
                    .expect("selected span endpoints belong to the source node census") = true;
            }
        }
    }
    for (node, selected) in selected.into_iter().enumerate() {
        if !selected {
            continue;
        }
        let Some(point) = super::source_view::positioning_cover(&source.site_sampler(node as u32))?
        else {
            return Ok(None);
        };
        bounds = Some(bounds.map_or(point, |previous| {
            Bounds::new_raw(
                previous.minx().min(point.minx()),
                previous.miny().min(point.miny()),
                previous.maxx().max(point.maxx()),
                previous.maxy().max(point.maxy()),
            )
        }));
    }
    Ok(Some(
        bounds
            .into_iter()
            .map(SourceEnvelope::Coordinates)
            .collect(),
    ))
}

/// A whole spherical selection already confined to an ordinary chart needs
/// neither a world rectangle nor a second source drawing. Use the same held
/// request and sampler proof as regional admission, not vertex bounds.
pub(super) fn try_uncut_spherical_identity<'map, 'request>(
    source: &Arc<RetainedSphericalSource>,
    axes: CoordinateAxes,
    coordinates: &'map SpaceCoordinateRequest<'request>,
    field_demand: FieldDemand,
) -> Result<Option<RegionSourceSeed<'map, 'request, Arc<RetainedSphericalSource>>>> {
    debug_assert!(coordinates.is_literal_cartesian_identity());
    let mut seed = spherical_seed(
        Arc::clone(source),
        source.selected_layout(),
        axes,
        coordinates,
        field_demand,
    )?;
    let RequestedAdmission::Deferred(obligations) = &seed.admission else {
        unreachable!("an uncut spherical seed retains its admission obligations");
    };
    let admission = match obligations.try_regular(&seed.complex, &seed.layout, coordinates)? {
        Some(admission) => admission,
        None if source.inside_rounded_chart_limits()? => {
            let orientation = source.sources().spherical_frame().orientation();
            TargetAdmission::RegionalPlane {
                reverse_native: orientation.longitude_east() != orientation.latitude_north(),
            }
        },
        None => return Ok(None),
    };
    seed.admission = RequestedAdmission::Known(admission);
    Ok(Some(seed))
}

/// Retain a spherical source without imposing a global computational map wall.
///
/// Both geographic and planar consumers discharge the same source obligations.
/// The regional reference retains actual native occupancy, including the
/// undivided case, without claiming that a target pole or infinity is unselected.
pub(super) fn select_spherical_source<'map, 'request>(
    source: Arc<RetainedSphericalSource>,
    axes: CoordinateAxes,
    coordinates: &'map SpaceCoordinateRequest<'request>,
    field_demand: FieldDemand,
) -> Result<SelectedRegionSource<'map, 'request>> {
    let layout = source.selected_layout();
    spherical_seed(source, layout, axes, coordinates, field_demand)
        .map(SelectedRegionSource::Spherical)
}

fn spherical_seed<'map, 'request>(
    source: Arc<RetainedSphericalSource>,
    layout: super::SelectedLayout,
    axes: CoordinateAxes,
    coordinates: &'map SpaceCoordinateRequest<'request>,
    field_demand: FieldDemand,
) -> Result<RegionSourceSeed<'map, 'request, Arc<RetainedSphericalSource>>> {
    let selection = source.row_support().scope(None).selection();
    let obligations =
        SourceObligations::new(&OriginalSource::Spherical(Arc::clone(&source)), selection)?;
    let reference = RegionReference::regional(
        &source,
        &layout,
        (0..source.face_count()).map(|face| source.row_support().any_face(face as u32)),
        false,
    )?;
    RegionSourceSeed::deferred(
        source,
        layout,
        reference,
        obligations,
        axes,
        coordinates,
        field_demand,
    )
}

/// Keep whole line and point support on the original Chart quotient when the
/// held coordinate map acts on that quotient.
pub(super) fn try_native_chart_quotient<'map, 'request>(
    source: &Arc<SelectedChartComplex>,
    axes: CoordinateAxes,
    coordinates: &'map SpaceCoordinateRequest<'request>,
    field_demand: FieldDemand,
) -> Result<Option<RegionSourceSeed<'map, 'request, Arc<SelectedChartComplex>>>> {
    if !matches!(
        source.frame().longitude().unit().recognized_period(),
        Some(360.0 | 400.0)
    ) || !coordinates.can_map_sample_xy()?
    {
        return Ok(None);
    }
    let selection = source.row_support().scope(None).selection();
    let obligations = SourceObligations::Inspect {
        support: Vec::new(),
        selection,
    };
    let layout = source.conversion_layout();
    let reference = RegionReference::regional(
        source,
        &layout,
        (0..source.face_count()).map(|face| source.row_support().any_face(face as u32)),
        !source.native_left_is_physical_left(),
    )?;
    let view = SourceView::Native(Arc::clone(source));
    let Some(admission) =
        obligations.geographic_source_support(&view, &layout, &reference, coordinates, true)?
    else {
        return Ok(None);
    };
    RegionSourceSeed::new(
        Arc::clone(source),
        layout,
        reference,
        admission,
        axes,
        coordinates,
        field_demand,
    )
    .map(Some)
}

/// Open the declared Chart and retain unresolved actual-map obligations.
pub(super) fn select_chart_source<'map, 'request>(
    original: Arc<SelectedChartComplex>,
    axes: CoordinateAxes,
    coordinates: &'map SpaceCoordinateRequest<'request>,
    field_demand: FieldDemand,
) -> Result<SelectedRegionSource<'map, 'request>> {
    let source = SelectedChartCut::open_complete_chart(original)?;
    let layout = source.selected_layout()?;
    let selected = source.conversion_selection()?;
    let selection = CellSelection {
        faces: selected
            .faces
            .into_iter()
            .map(|face| face.is_some())
            .collect(),
        spans: selected.spans,
        nodes: selected.nodes,
    };
    let reference =
        RegionReference::regional(&source, &layout, selection.faces.iter().copied(), false)?;
    let obligations = SourceObligations::Inspect {
        support: source.layout_envelopes(&layout),
        selection,
    };
    RegionSourceSeed::deferred(
        source,
        layout,
        reference,
        obligations,
        axes,
        coordinates,
        field_demand,
    )
    .map(SelectedRegionSource::ChartCut)
}

/// Keep the original frozen planar owner when no fixed-family admission applies.
pub(super) fn select_planar_source<'map, 'request>(
    source: PlanarSource,
    axes: CoordinateAxes,
    coordinates: &'map SpaceCoordinateRequest<'request>,
    field_demand: FieldDemand,
) -> Result<SelectedRegionSource<'map, 'request>> {
    let selection = source.row_support().scope(None).selection();
    let obligations =
        SourceObligations::new(&OriginalSource::Planar(Arc::clone(&source)), selection)?;
    let layout = source.selected_layout();
    let reference = RegionReference::regional(
        &source,
        &layout,
        (0..source.face_count()).map(|face| source.row_support().any_face(face as u32)),
        false,
    )?;
    RegionSourceSeed::deferred(
        source,
        layout,
        reference,
        obligations,
        axes,
        coordinates,
        field_demand,
    )
    .map(SelectedRegionSource::Planar)
}

#[cfg(test)]
mod tests;
