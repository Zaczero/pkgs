//! One source-labelled native drawing for a direct original-group comparison.
//!
//! Native input ordinals resolve immutable original interval bindings. Contact
//! discovery and binary support share this drawing; no proxy becomes an original
//! record. Its represented relationships remain provisional until source-bound
//! correction and joint numerical admission complete.

use super::super::super::cartesian::{CartesianConstructionConstraint, WorldPosition};
use super::super::source_location::SourceSampleParameter;
use super::input::CoverageGroup;
use super::interfaces::OriginalHostFaces;
pub(super) use super::projection::NativeInputGeometry as JointGeometry;
use super::projection::{ComparisonChord, ComparisonSite, LocatedSource};
use super::relation::{
    IntervalSide, PairFeedback, PairSeed, PairSide, PairSupportAttempt, represented_support,
};
use crate::error::Result;
use crate::geometry::graph::support::BoundaryConflict;
use crate::geometry::graph::{CellTopology, FaceDual, coarsened_faces, forward_dart};
use crate::geometry::overlay::{DerivedPlanarDrawing, SourcePlanarDrawing};
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::topology::{
    DerivedChartTopology, DerivedSphericalDrawing, ExactChartPoint, MappedAttempt,
    MappedSampleRequest,
};
use crate::geometry::{ExactRational, OriginalSource, Point, TopologyDomain};

/// Attempt-local subdivisions of named ORIGINAL carrier spans.
///
/// The native construction and catalog remain immutable. These fractions only
/// split its derived comparison inputs; no point acquires original-record credit.
pub(super) struct CarrierCuts<'source> {
    /// The immutable source namespace shared by every retained span fraction.
    carrier: &'source CoverageGroup,
    /// Sorted distinct interior fractions, allocated only for refined spans.
    spans: std::collections::BTreeMap<usize, Vec<ExactRational>>,
}

impl<'source> CarrierCuts<'source> {
    /// Bind every cut and reconstruction to this one immutable original group.
    pub(super) const fn new(carrier: &'source CoverageGroup) -> Self {
        Self {
            carrier,
            spans: std::collections::BTreeMap::new(),
        }
    }

    /// Insert genuine interior hints on their named original intervals.
    ///
    /// Existing cuts and interval endpoints report no progress. A stalled native
    /// conflict is not repaired by inventing a midpoint elsewhere on its source.
    /// An arithmetic failure retires this attempt's subdivisions with its image.
    pub(super) fn refine(&mut self, requests: &[InputRefinement]) -> Result<bool> {
        let mut pending = std::collections::BTreeMap::<usize, Vec<ExactRational>>::new();
        for request in requests {
            let IntervalOrigin::Carrier { span, parameters } = &request.origin else {
                continue;
            };
            let parameter = self.carrier.project_geometry(*span, &request.near)?;
            let [first, last] = parameters;
            let (lower, upper) = if first.try_cmp(last)?.is_le() {
                (first, last)
            } else {
                (last, first)
            };
            if parameter.try_cmp(lower)?.is_gt() && parameter.try_cmp(upper)?.is_lt() {
                pending.entry(*span).or_default().push(parameter);
            }
        }
        let mut advanced = false;
        for (span, mut incoming) in pending {
            let cuts = self.spans.entry(span).or_default();
            let before = cuts.len();
            cuts.append(&mut incoming);
            try_sort_by(cuts, ExactRational::try_cmp)?;
            cuts.dedup();
            advanced |= cuts.len() != before;
        }
        Ok(advanced)
    }
}

/// Original sampler behind one input to the derived drawing.
#[derive(Clone)]
pub(super) enum IntervalOrigin {
    /// Canonical original carrier span and its retained geometric fraction range.
    Carrier {
        span: usize,
        parameters: [ExactRational; 2],
    },
    /// Interval in the same prepared image's canonical `projection::chords` order.
    Foreign { chord: usize },
    /// Genuine current source node/port in this proposal's site input directory.
    ForeignSite { site: usize },
    /// A source-evaluated incident port in one pending relationship event.
    ///
    /// Original interval/root bindings stay with the event owner. This port
    /// participates in native construction but supplies no original record or
    /// occupied-side transition.
    Probe {
        event: usize,
        port: usize,
        /// Current foreign primitive. Curves route source subdivision; genuine
        /// sites couple their existing ports without inventing parameters.
        /// Neither case grants fields or occupied-side authority.
        foreign: Option<ForeignInput>,
        /// Actual selected recipe in that same Curve's current sampler namespace.
        /// Native reconstruction transfers this from its source observation;
        /// it is not an inverse nomination or original-field parameter.
        sampled: Option<SourceSampleParameter>,
    },
}

/// The current foreign primitive behind a source-evaluated contact port.
#[derive(Clone, Copy)]
pub(super) enum ForeignInput {
    /// Current mapped-chord ordinal, with its own named source interval.
    Curve(usize),
    /// Current genuine node/port observation, without a source interval.
    Site(usize),
}

impl IntervalOrigin {
    const fn foreign_input(&self) -> Option<ForeignInput> {
        match *self {
            Self::Foreign { chord } => Some(ForeignInput::Curve(chord)),
            Self::ForeignSite { site } => Some(ForeignInput::Site(site)),
            Self::Carrier { .. } | Self::Probe { .. } => None,
        }
    }
}

/// Caller-owned interval/event identity and sides, separate from native fragments.
pub(super) struct JointBinding {
    pub(super) origin: IntervalOrigin,
    pub(super) sides: IntervalSide,
}

/// Caller-prescribed continuous proxy and its original interval binding.
pub(super) struct JointInput {
    pub(super) geometry: JointGeometry,
    pub(super) binding: JointBinding,
}

mod construction;

/// A source-evaluated port submitted to the complete joint native construction.
///
/// Every port of one event must admit one common actual routed site before that
/// event may contract. Pairwise proximity and a transitive chain are insufficient.
pub(super) struct JointProbe {
    input: JointInput,
    /// The actual chosen execution, distinct from its source-routing bracket.
    observation: Option<ProbeObservation>,
}

/// Current-sampler identity and construction facts of one selected observation.
#[expect(
    clippy::large_enum_variant,
    reason = "one selected observation transfers its exact Cartesian certificate directly into the joint attempt without allocating per port"
)]
enum ProbeObservation {
    Cartesian {
        parameter: SourceSampleParameter,
        point: WorldPosition,
    },
    Native {
        parameter: SourceSampleParameter,
        point: Point,
    },
}

impl ProbeObservation {
    const fn parameter(&self) -> &SourceSampleParameter {
        match self {
            Self::Cartesian { parameter, .. } | Self::Native { parameter, .. } => parameter,
        }
    }

    fn point_geometry(&self) -> JointGeometry {
        match self {
            Self::Cartesian { point, .. } => {
                JointGeometry::RationalObserved([point.clone(), point.clone()])
            },
            Self::Native { point, .. } => JointGeometry::Observed([*point; 2]),
        }
    }

    fn rational_point(&self) -> [ExactRational; 2] {
        match self {
            Self::Cartesian { point, .. } => point.world_coordinates().clone(),
            Self::Native { point, .. } => [point.x, point.y].map(ExactRational::from_f64),
        }
    }

    fn append_constraints<'a>(&'a self, output: &mut Vec<CartesianConstructionConstraint<'a>>) {
        match self {
            Self::Cartesian { point, .. } => output.extend(point.construction_constraints()),
            Self::Native { .. } => {
                output.push(CartesianConstructionConstraint::Unavailable);
            },
        }
    }

    fn all_actual_at(&self, coordinates: &[ExactRational; 2]) -> bool {
        match self {
            Self::Cartesian { point, .. } => point.all_geometry_uses_at(coordinates),
            Self::Native { .. } => self.rational_point() == *coordinates,
        }
    }
}

impl JointProbe {
    /// Reuse an already observed genuine site without a fake source parameter.
    pub(super) fn from_site(
        event: usize,
        port: usize,
        site: usize,
        input: &ComparisonSite,
    ) -> Self {
        Self {
            input: JointInput {
                geometry: input.geometry.clone(),
                binding: JointBinding {
                    origin: IntervalOrigin::Probe {
                        event,
                        port,
                        foreign: Some(ForeignInput::Site(site)),
                        sampled: None,
                    },
                    sides: IntervalSide {
                        side: PairSide::Foreign,
                        inside: [false; 2],
                    },
                },
            },
            observation: None,
        }
    }

    /// The selected actual observation, independently of its routing bracket.
    ///
    /// Event identity belongs to this same reconstruction pass. This supplies
    /// neither whole-interval containment nor a field qualification.
    pub(super) fn selected_observation(&self) -> Option<(usize, [ExactRational; 2])> {
        let IntervalOrigin::Probe { event, .. } = self.input.binding.origin else {
            unreachable!("probe observations retain their event namespace");
        };
        self.observation
            .as_ref()
            .map(|observation| (event, observation.rational_point()))
    }

    /// Preserve a located foreign original and its temporary sampler namespace.
    pub(super) fn from_location(
        event: usize,
        port: usize,
        chord: usize,
        location: LocatedSource,
    ) -> Self {
        let (geometry, observation) = match location {
            LocatedSource::CartesianIdentity { point, .. } => {
                (JointGeometry::Exact([point.clone(), point]), None)
            },
            LocatedSource::CartesianAffine { source, target, .. } => (
                JointGeometry::Conditioned {
                    source: [source.clone(), source],
                    exact: [target.clone(), target],
                },
                None,
            ),
            LocatedSource::Observed(location) => (
                JointGeometry::Observed(location.bracket),
                Some(ProbeObservation::Native {
                    parameter: location.selected.parameter,
                    point: location.selected.point,
                }),
            ),
            LocatedSource::CartesianObserved { location, .. } => (
                <WorldPosition as super::position::ProjectionPosition>::observed_geometry(
                    location.bracket,
                ),
                Some(ProbeObservation::Cartesian {
                    parameter: location.selected.parameter,
                    point: location.selected.point,
                }),
            ),
        };
        let mut probe = Self::new(event, port, PairSide::Foreign, Some(chord), geometry);
        probe.observation = observation;
        probe
    }

    /// Retain an exact geometric port before the native owner chooses an encoding.
    pub(super) fn exact(
        event: usize,
        port: usize,
        side: PairSide,
        point: [ExactRational; 2],
    ) -> Self {
        Self::new(
            event,
            port,
            side,
            None,
            JointGeometry::Exact([point.clone(), point]),
        )
    }

    /// Submit an actual coordinate-operation observation, without an error claim.
    #[cfg(test)]
    pub(super) fn observed(event: usize, port: usize, side: PairSide, point: Point) -> Self {
        Self::new(event, port, side, None, JointGeometry::Observed([point; 2]))
    }

    /// Preserve a bounded source-routing neighborhood, including a constant one.
    ///
    /// Both endpoints are actual observations on the same named continuous
    /// original interval. The native constructor owns this chord's routed site
    /// images; the chord does not establish complete source-interval admission.
    #[cfg(test)]
    pub(super) fn observed_interval(
        event: usize,
        port: usize,
        side: PairSide,
        points: [Point; 2],
    ) -> Self {
        Self::new(event, port, side, None, JointGeometry::Observed(points))
    }

    fn new(
        event: usize,
        port: usize,
        side: PairSide,
        foreign_sampler: Option<usize>,
        geometry: JointGeometry,
    ) -> Self {
        Self {
            input: JointInput {
                geometry,
                binding: JointBinding {
                    origin: IntervalOrigin::Probe {
                        event,
                        port,
                        foreign: foreign_sampler.map(ForeignInput::Curve),
                        sampled: None,
                    },
                    sides: IntervalSide {
                        side,
                        inside: [false, false],
                    },
                },
            },
            observation: None,
        }
    }
}

/// Actual image of one submitted source port in this drawing's site namespace.
struct JointProbeImage {
    event: usize,
    port: usize,
    site: u32,
}

/// Native construction's decision for all incident ports of one source event.
pub(super) enum JointProbeOutcome {
    /// This actual site belongs to every submitted port's native routed image.
    Common { event: usize, site: u32 },
    /// Supplied candidate constraints cannot share this construction.
    /// This is not whole-original disjointness or coverage admission.
    Distinct { event: usize },
    /// Missing construction facts or a routing bracket remains unresolved.
    /// This is not a whole-source rejection or absence conclusion.
    NeedsConstruction { event: usize },
}

/// Permission retained across the full native rebuild for one candidate event.
#[derive(Clone, Copy)]
enum EventConstruction {
    /// All supplied cell/pin constraints admitted the chosen common coordinates.
    CommonAssignment,
    /// Genuine unmoved point observations, checked by native site identity.
    ActualPoints,
    /// Exact point inputs without missing coordinate-construction facts.
    PinnedPoints,
    /// Supplied component constraints cannot share this candidate construction.
    Distinct,
    /// No proved common assignment; routing geometry cannot supply one.
    NeedsConstruction,
}

/// Union of native faces incident to a port's routed site images.
///
/// This is a location query, not a source-occupancy or absence fact. A point
/// marker on another operand's wall can touch several faces. For a nonconstant
/// routing port the result covers its routed sites, not its complete continuum.
/// A fact about one point cannot be extended to that whole routing port here.
/// Face IDs belong to this drawing, not the original source's face namespace.
#[cfg(test)]
pub(super) struct JointProbeFaces {
    pub(super) event: usize,
    pub(super) port: usize,
    pub(super) faces: Vec<u32>,
}

impl JointGeometry {
    fn into_exact(self) -> [[ExactRational; 2]; 2] {
        match self {
            Self::Exact(points) | Self::Conditioned { exact: points, .. } => points,
            Self::RationalObserved(points) => points.map(|point| point.xy),
            Self::Observed(points) => points.map(|point| {
                [
                    ExactRational::from_f64(point.x),
                    ExactRational::from_f64(point.y),
                ]
            }),
        }
    }

    fn into_observed(self) -> Result<[Point; 2]> {
        match self {
            Self::Observed(points) => Ok(points),
            other @ (Self::Exact(_) | Self::Conditioned { .. } | Self::RationalObserved(_)) => {
                let [a, b] = other.into_exact();
                let point = |[x, y]: [ExactRational; 2]| -> Result<Point> {
                    Ok(Point::new_raw_xy(x.round()?, y.round()?))
                };
                Ok([point(a)?, point(b)?])
            },
        }
    }
}

/// Source-bound subdivision requested before native input can be constructed.
pub(super) struct InputRefinement {
    pub(super) origin: IntervalOrigin,
    /// Target-native hint, not an original parameter or a replacement vertex.
    pub(super) near: [ExactRational; 2],
}

/// Read a comparison chord named by one input binding of this attempted drawing.
#[expect(
    clippy::indexing_slicing,
    reason = "foreign bindings carry indices into the same supplied comparison chord census"
)]
const fn input_chord(chords: &[ComparisonChord], chord: usize) -> &ComparisonChord {
    &chords[chord]
}

impl InputRefinement {
    /// Route a foreign curve or its source-linked probe to the same image sampler.
    ///
    /// Carrier and native-only probe feedback require their own source handling;
    /// absence is not a statement that the neighborhood is admitted.
    pub(super) const fn foreign_chord(&self) -> Option<usize> {
        match self.origin {
            IntervalOrigin::Foreign { chord }
            | IntervalOrigin::Probe {
                foreign: Some(ForeignInput::Curve(chord)),
                ..
            } => Some(chord),
            IntervalOrigin::Carrier { .. }
            | IntervalOrigin::ForeignSite { .. }
            | IntervalOrigin::Probe {
                foreign: None | Some(ForeignInput::Site(_)),
                ..
            } => None,
        }
    }

    /// Convert a nomination on this actual chord to its representation's hint.
    pub(super) fn foreign_request<P: super::position::ProjectionPosition>(
        &self,
        chords: &[ComparisonChord],
    ) -> Result<Option<MappedSampleRequest<P::Hint>>> {
        let Some(chord) = self.foreign_chord() else {
            return Ok(None);
        };
        Ok(Some(MappedSampleRequest::Curve {
            edge: chord,
            near: P::feedback_hint(&input_chord(chords, chord).rational_points(), &self.near)?,
        }))
    }
}

/// Complete represented drawing, or original-interval subdivision feedback.
pub(super) enum JointBuild {
    Drawing(JointDrawing),
    Refine(Vec<InputRefinement>),
}

/// Own exactly one admitted native representation without sizing other models
/// or the subdivision-feedback outcome for its largest drawing.
enum NativeDrawing {
    Planar(Box<SourcePlanarDrawing<usize>>),
    Chart(Box<DerivedChartTopology<usize>>),
    Spherical(Box<DerivedSphericalDrawing<usize>>),
}

/// One comparison's native cells and immutable original bindings.
pub(super) struct JointDrawing {
    native: NativeDrawing,
    bindings: Vec<JointBinding>,
    /// Current foreign image ports moved by this attempt's one construction table.
    /// The comparison driver checks its complete source signature before use.
    foreign_assignment: std::collections::BTreeMap<usize, [ExactRational; 2]>,
    /// A skipped/rejected component cannot regain Common from bracket noding.
    probe_decisions: std::collections::BTreeMap<usize, EventConstruction>,
}

/// Geometric position of a jointly constructed physical site.
pub(super) enum JointPosition {
    /// Exact Cartesian event, before absolute-coordinate narrowing.
    Planar([ExactRational; 2]),
    /// All chart ports of one physical node, including pole gauges.
    Chart(Vec<ExactChartPoint>),
    /// Native angular representative used to locate source-owned contacts.
    Spherical { point: Point },
}

impl JointPosition {
    /// Target-native hint for bounded source correction, never replacement
    /// geometry or an original field parameter.
    fn coordinates(&self) -> [ExactRational; 2] {
        match self {
            Self::Planar(point) => point.clone(),
            Self::Chart(ports) => {
                let port = ports
                    .first()
                    .expect("a physical chart site has a coordinate port");
                [port.x.clone(), port.y.clone()]
            },
            Self::Spherical { point } => [
                ExactRational::from_f64(point.x),
                ExactRational::from_f64(point.y),
            ],
        }
    }
}

/// One actual proxy use at a jointly constructed site.
pub(super) struct JointSiteUse<'drawing> {
    pub(super) binding: &'drawing JointBinding,
    /// Identity of this input's already sampled endpoints at the physical site.
    /// This is not an original stored-record or field qualification.
    pub(super) endpoints: [bool; 2],
}

/// Cross-group contact with every incident original interval retained once.
pub(super) struct JointSite<'drawing> {
    /// Physical site in this same joint drawing, never an original node ID.
    pub(super) node: u32,
    pub(super) position: JointPosition,
    pub(super) uses: Vec<JointSiteUse<'drawing>>,
}

/// One source interval contributing to a nominated native shared span.
pub(super) struct JointSharedUse<'drawing> {
    pub(super) binding: &'drawing JointBinding,
    /// Input traversal opposes this native span's canonical forward direction.
    pub(super) reversed: bool,
    /// This input’s sampled endpoints at each shared-span node, not stored records.
    pub(super) endpoints: [[bool; 2]; 2],
}

/// A represented common boundary awaiting original-source subpath checks.
pub(super) struct JointSharedSpan<'drawing> {
    /// Geometric endpoint representatives, not emitted field records.
    pub(super) positions: [JointPosition; 2],
    /// Every native interval use, including original aliases.
    pub(super) uses: Vec<JointSharedUse<'drawing>>,
}

/// One actual original-labelled input on an outward mixed dart.
pub(super) struct JointFanUse<'drawing> {
    pub(super) origin: &'drawing IntervalOrigin,
    pub(super) points: [[ExactRational; 2]; 2],
    /// The outward native dart opposes this actual input's traversal.
    pub(super) reversed: bool,
    /// Input endpoints incident at this physical node, issued by native noding.
    /// These identify sampled source recipes, not stored records or field credit.
    pub(super) endpoints: [bool; 2],
    /// Already observed recipes in this actual foreign curve's sampler clock.
    pub(super) sampled: [Option<SourceSampleParameter>; 2],
}

/// Directed native fragment whose host is in the immutable carrier namespace.
///
/// Coordinates/chord IDs are attempt scratch. The retaining consumer must
/// translate them to original geometry before this drawing's loan ends.
pub(super) struct JointForeignHost {
    pub(super) foreign: ForeignInput,
    pub(super) points: [JointPosition; 2],
    /// Sampled input ends at each directed fragment port, issued by native noding.
    /// These retain source recipes, not original record or field endpoint credit.
    pub(super) endpoints: [[bool; 2]; 2],
    /// Unique observed recipe of this same foreign curve at each native port.
    /// Conflicting recipes make host extraction unresolved; absence retains
    /// the ordinary source-owned stationing path.
    pub(super) sampled: [Option<SourceSampleParameter>; 2],
    pub(super) faces: OriginalHostFaces,
}

impl JointDrawing {
    /// Original binding named by a construction's retained input.
    #[expect(
        clippy::indexing_slicing,
        reason = "all three native constructions retain indices in the shared input binding census"
    )]
    fn input_binding(&self, binding: usize) -> &JointBinding {
        &self.bindings[binding]
    }

    /// Whether exactly two original fan slots carry uses from both originals.
    ///
    /// For Chart pairs, source-free structural slots do not create an original
    /// departure. Incomplete ancestry and independent original uses keep the
    /// site open. Other native models retain their full fan requirement.
    /// This is incidence only: shared curve, station and field admission remain
    /// separate.
    pub(super) fn shared_through_site<Position: super::position::ProjectionPosition>(
        &self,
        node: u32,
        carrier: &CoverageGroup,
        foreign: &CoverageGroup,
        prepared: &super::position::ProjectionImage<'_, '_, Position>,
        chords: &[ComparisonChord],
    ) -> Result<bool> {
        use super::super::source_location::OriginalGeometryLocation;

        let Some(fan) = self.fan(node)? else {
            return Ok(false);
        };
        let chart_pair = matches!(carrier.source, OriginalSource::Chart(_))
            && matches!(foreign.source, OriginalSource::Chart(_));
        if !chart_pair && fan.len() != 2 {
            return Ok(false);
        }
        let mut genuine_slots = 0_usize;
        for slot in fan {
            let mut carrier_use = false;
            let mut foreign_use = false;
            for use_ in slot {
                match use_.origin {
                    IntervalOrigin::Carrier { span, .. } => {
                        if carrier.geometry.interface(*span).is_some() {
                            carrier_use = true;
                        } else if chart_pair
                            && (carrier.has_residual_span(*span)
                                || !carrier.native_span_roots(*span)?.is_empty())
                        {
                            // A non-interface original use may still be an
                            // independent lower-dimensional departure.
                            return Ok(false);
                        }
                    },
                    IntervalOrigin::Foreign { chord } => {
                        let chord = input_chord(chords, *chord);
                        if !chord.has_original_geometry() {
                            continue;
                        }
                        if !chart_pair {
                            foreign_use = true;
                            continue;
                        }
                        let Some(originals) = super::projection::original_complete_fragment(
                            &prepared.region,
                            &foreign.source,
                            chord,
                            false,
                        )?
                        else {
                            return Ok(false);
                        };
                        if originals.is_empty() {
                            return Ok(false);
                        }
                        for original in originals {
                            let [
                                OriginalGeometryLocation::NativeSpan { span: a, .. },
                                OriginalGeometryLocation::NativeSpan { span: b, .. },
                            ] = original
                            else {
                                return Ok(false);
                            };
                            if a != b {
                                return Ok(false);
                            }
                            if foreign.geometry.interface(a).is_some() {
                                foreign_use = true;
                            } else if foreign.has_residual_span(a)
                                || !foreign.native_span_roots(a)?.is_empty()
                            {
                                return Ok(false);
                            }
                        }
                    },
                    IntervalOrigin::ForeignSite { .. } | IntervalOrigin::Probe { .. } => {
                        return Ok(false);
                    },
                }
            }
            if !carrier_use && !foreign_use {
                if chart_pair {
                    continue;
                }
                return Ok(false);
            }
            if !carrier_use || !foreign_use {
                return Ok(false);
            }
            genuine_slots = genuine_slots.wrapping_add(1);
        }
        Ok(genuine_slots == 2)
    }

    /// Walk the actual native fan by successor/twin, retaining input owners.
    ///
    /// Chart darts use their own routed ports, not an arbitrary spelling of
    /// the physical node. Spherical fans require their own ray-based mapping.
    pub(super) fn fan(&self, node: u32) -> Result<Option<Vec<Vec<JointFanUse<'_>>>>> {
        if let NativeDrawing::Chart(drawing) = &self.native {
            let Some(start) = drawing.incident_darts(node).next() else {
                return Ok(None);
            };
            let mut current = start;
            let mut slots = Vec::new();
            let mut sampled = Vec::new();
            let mut nodes = drawing
                .incident_darts(node)
                .flat_map(|dart| drawing.span_nodes((dart / 2) as usize))
                .collect::<Vec<_>>();
            nodes.sort_unstable();
            nodes.dedup();
            for node in nodes {
                for use_ in drawing.site_uses(node) {
                    if let Some(port) = sampled_port(
                        self.input_binding(*drawing.binding(use_.input)),
                        node,
                        use_.endpoints,
                    ) {
                        sampled.push(port);
                    }
                }
            }
            sampled.sort_unstable_by_key(|port| (port.node, port.chord));
            let mut endpoints = std::collections::BTreeMap::<_, [bool; 2]>::new();
            for use_ in drawing.site_uses(node) {
                let entry = endpoints.entry(use_.input).or_default();
                for (entry, endpoint) in entry.iter_mut().zip(use_.endpoints) {
                    *entry |= endpoint;
                }
            }
            loop {
                let span = (current / 2) as usize;
                let points = drawing.dart_points(current).map(|point| {
                    [
                        ExactRational::from_f64(point.x),
                        ExactRational::from_f64(point.y),
                    ]
                });
                let mut nodes = drawing.span_nodes(span);
                if current & 1 != 0 {
                    nodes.reverse();
                }
                let mut slot = Vec::new();
                for (input, reversed) in drawing.span_uses(span) {
                    let origin = &self.input_binding(*drawing.binding(input)).origin;
                    let parameters = if let Some(foreign) = origin.foreign_input() {
                        let Some(parameters) = sampled_parameters(&sampled, foreign, nodes) else {
                            return Ok(None);
                        };
                        parameters
                    } else {
                        [None, None]
                    };
                    slot.push(JointFanUse {
                        origin,
                        points: points.clone(),
                        reversed: reversed ^ (current & 1 != 0),
                        endpoints: endpoints.get(&input).copied().unwrap_or_default(),
                        sampled: parameters,
                    });
                }
                slots.push(slot);
                current = drawing.successor(current ^ 1);
                if current == start {
                    break;
                }
            }
            return Ok(Some(slots));
        }
        let NativeDrawing::Planar(drawing) = &self.native else {
            return Ok(None);
        };
        let cells = drawing.cells();
        let Some(start) = cells.incident_darts(node).next() else {
            return Ok(None);
        };
        let mut current = start;
        let mut slots = Vec::new();
        let mut endpoints = std::collections::BTreeMap::<_, [bool; 2]>::new();
        for use_ in drawing.site_uses(node) {
            let entry = endpoints.entry(use_.input).or_default();
            for (entry, endpoint) in entry.iter_mut().zip(use_.endpoints) {
                *entry |= endpoint;
            }
        }
        loop {
            let span = (current / 2) as usize;
            let mut nodes = cells.span_nodes(span);
            if current & 1 != 0 {
                nodes.reverse();
            }
            let points = nodes.map(|node| match self.position(node) {
                Ok(JointPosition::Planar(point)) => Ok(point),
                Ok(_) => unreachable!("a planar drawing has planar positions"),
                Err(error) => Err(error),
            });
            let [first, last] = points;
            let points = [first?, last?];
            let slot = drawing
                .span_uses(span)
                .iter()
                .map(|use_| JointFanUse {
                    origin: &self.input_binding(*drawing.binding(use_.input)).origin,
                    points: points.clone(),
                    reversed: use_.reversed ^ (current & 1 != 0),
                    endpoints: endpoints.get(&use_.input).copied().unwrap_or_default(),
                    sampled: [None, None],
                })
                .collect();
            slots.push(slot);
            current = cells.successor(current ^ 1);
            if current == start {
                break;
            }
        }
        Ok(Some(slots))
    }

    /// Transport connected original carrier faces through this SAME pair graph.
    ///
    /// Foreign-only walls are transparent to carrier host identity. Missing or
    /// conflicting ancestry remains unresolved rather than becoming background.
    pub(super) fn foreign_hosts(
        &self,
        carrier: &CoverageGroup,
    ) -> Result<Option<Vec<JointForeignHost>>> {
        match &self.native {
            NativeDrawing::Planar(drawing) => collect_foreign_hosts(
                &self.bindings,
                drawing.cells(),
                |span, out| {
                    out.extend(
                        drawing
                            .span_uses(span)
                            .iter()
                            .map(|use_| (*drawing.binding(use_.input), use_.reversed)),
                    );
                },
                |node, out| {
                    out.extend(
                        drawing
                            .site_uses(node)
                            .iter()
                            .map(|use_| (*drawing.binding(use_.input), use_.endpoints)),
                    );
                },
                |node| self.position(node),
                |dart| {
                    let nodes = drawing.cells().dart_nodes(dart);
                    Ok([self.position(nodes[0])?, self.position(nodes[1])?])
                },
                carrier,
            ),
            NativeDrawing::Chart(drawing) => collect_foreign_hosts(
                &self.bindings,
                drawing.as_ref(),
                |span, out| {
                    out.extend(
                        drawing
                            .span_uses(span)
                            .map(|(input, reversed)| (*drawing.binding(input), reversed)),
                    );
                },
                |node, out| {
                    out.extend(
                        drawing
                            .site_uses(node)
                            .iter()
                            .map(|use_| (*drawing.binding(use_.input), use_.endpoints)),
                    );
                },
                |node| self.position(node),
                |dart| {
                    Ok(drawing.dart_points(dart).map(|point| {
                        JointPosition::Chart(vec![ExactChartPoint::from_rationals(
                            ExactRational::from_f64(point.x),
                            ExactRational::from_f64(point.y),
                        )])
                    }))
                },
                carrier,
            ),
            NativeDrawing::Spherical(drawing) => collect_foreign_hosts(
                &self.bindings,
                drawing.as_ref(),
                |span, out| {
                    out.extend(
                        drawing
                            .span_uses(span)
                            .map(|(input, reversed)| (*drawing.binding(input), reversed)),
                    );
                },
                |node, out| {
                    out.extend(
                        drawing
                            .site_uses(node)
                            .iter()
                            .map(|use_| (*drawing.binding(use_.input), use_.endpoints)),
                    );
                },
                |node| self.position(node),
                |dart| {
                    let nodes = drawing.dart_nodes(dart);
                    Ok([self.position(nodes[0])?, self.position(nodes[1])?])
                },
                carrier,
            ),
        }
    }

    /// Build one actual proposal from the retained carrier and direct image.
    ///
    /// The carrier contributes its original native spans and union face states,
    /// including transparent atlas guards. Foreign intervals keep their canonical
    /// prepared-image indices so returned feedback reaches the original sampler.
    pub(super) fn from_projection(
        cuts: &CarrierCuts<'_>,
        foreign: &[ComparisonChord],
        sites: &[ComparisonSite],
        mut probes: Vec<JointProbe>,
    ) -> Result<JointBuild> {
        let carrier = cuts.carrier;
        let mut inputs = match &carrier.source {
            OriginalSource::Planar(complex) => carrier_inputs(cuts, complex.as_ref())?,
            OriginalSource::Chart(complex) => carrier_inputs(cuts, complex.as_ref())?,
            OriginalSource::Spherical(complex) => carrier_inputs(cuts, complex.as_ref())?,
        };
        let carrier_inputs = inputs.len();
        inputs.reserve(
            foreign
                .len()
                .saturating_add(sites.len())
                .saturating_add(probes.len()),
        );
        inputs.extend(
            foreign
                .iter()
                .enumerate()
                .map(|(chord, interval)| JointInput {
                    geometry: interval.geometry.clone(),
                    binding: JointBinding {
                        origin: IntervalOrigin::Foreign { chord },
                        sides: IntervalSide {
                            side: PairSide::Foreign,
                            inside: interval.sides.inside(),
                        },
                    },
                }),
        );
        inputs.extend(sites.iter().enumerate().map(|(site, point)| JointInput {
            geometry: point.geometry.clone(),
            binding: JointBinding {
                origin: IntervalOrigin::ForeignSite { site },
                sides: IntervalSide {
                    side: PairSide::Foreign,
                    inside: [false; 2],
                },
            },
        }));
        let domain = carrier.render.coordinates.source_domain();
        let mut foreign_assignment = std::collections::BTreeMap::new();
        let mut decisions = std::collections::BTreeMap::new();
        if matches!(domain, TopologyDomain::Cartesian) {
            match construction::nominate(foreign, sites, &probes)? {
                construction::ConstructionAttempt::Unchanged => {},
                construction::ConstructionAttempt::Refine(requests) => {
                    return Ok(JointBuild::Refine(requests));
                },
                construction::ConstructionAttempt::Plan(assignment) => {
                    // This attempt has enrolled carrier inputs, then foreign curves, then points.
                    let (_, foreign_inputs) = inputs.split_at_mut(carrier_inputs);
                    let (curve_inputs, site_inputs) = foreign_inputs.split_at_mut(foreign.len());
                    for (input, chord) in curve_inputs.iter_mut().zip(foreign) {
                        if chord
                            .ports
                            .iter()
                            .any(|port| assignment.ports.contains_key(port))
                        {
                            input.geometry = JointGeometry::Exact(assignment.segment(chord));
                        }
                    }
                    for (input, site) in site_inputs.iter_mut().zip(sites) {
                        if let Some(point) = assignment.ports.get(&site.port) {
                            input.geometry = JointGeometry::Exact([point.clone(), point.clone()]);
                        }
                    }
                    for (probe, chosen) in probes.iter_mut().zip(assignment.probes) {
                        if let Some(point) = chosen {
                            probe.input.geometry = JointGeometry::Exact([point.clone(), point]);
                        }
                    }
                    foreign_assignment = assignment.ports;
                    decisions = assignment.events;
                },
            }
        } else {
            // Native angular identity belongs to the actual selected point,
            // not to the source search's nonconstant routing bracket.
            for probe in &mut probes {
                if let Some(observation) = &probe.observation {
                    probe.input.geometry = observation.point_geometry();
                }
            }
        }
        inputs.extend(probes.into_iter().map(|probe| {
            let mut input = probe.input;
            if !matches!(domain, TopologyDomain::Cartesian)
                && let IntervalOrigin::Probe { sampled, .. } = &mut input.binding.origin
            {
                *sampled = probe
                    .observation
                    .map(|observation| observation.parameter().clone());
            }
            input
        }));
        // One complete assignment enters the SAME native constructor. Atoms,
        // zero atoms, uses, fans, successors and faces are rebuilt together.
        let mut built = Self::build(domain, inputs)?;
        if let JointBuild::Drawing(drawing) = &mut built {
            drawing.foreign_assignment = foreign_assignment;
            drawing.probe_decisions.extend(decisions);
        }
        Ok(built)
    }

    /// Complete candidate in this SAME foreign image's temporary port namespace.
    pub(super) const fn foreign_assignment(
        &self,
    ) -> &std::collections::BTreeMap<usize, [ExactRational; 2]> {
        &self.foreign_assignment
    }

    /// Node already-prescribed proxies in the ORIGINAL carrier's native model.
    ///
    /// Actual operation/domain/cut admission precedes this entry. Curve fractions
    /// and native contacts remain proposals for original-source correction.
    pub(super) fn build(domain: TopologyDomain, inputs: Vec<JointInput>) -> Result<JointBuild> {
        let mut probe_decisions = std::collections::BTreeMap::new();
        for input in &inputs {
            let IntervalOrigin::Probe { event, .. } = input.binding.origin else {
                continue;
            };
            let points = input.geometry.clone().into_exact();
            let decision = if points[0] != points[1] {
                EventConstruction::NeedsConstruction
            } else if matches!(
                input.geometry,
                JointGeometry::Exact(_) | JointGeometry::Conditioned { .. }
            ) {
                EventConstruction::PinnedPoints
            } else {
                EventConstruction::ActualPoints
            };
            probe_decisions
                .entry(event)
                .and_modify(|current| {
                    *current = match (*current, decision) {
                        (EventConstruction::NeedsConstruction, _)
                        | (_, EventConstruction::NeedsConstruction) => {
                            EventConstruction::NeedsConstruction
                        },
                        (EventConstruction::PinnedPoints, EventConstruction::PinnedPoints) => {
                            EventConstruction::PinnedPoints
                        },
                        _ => EventConstruction::ActualPoints,
                    };
                })
                .or_insert(decision);
        }
        let (geometry, bindings): (Vec<_>, Vec<_>) = inputs
            .into_iter()
            .map(|input| (input.geometry, input.binding))
            .unzip();
        let native = match domain {
            TopologyDomain::Cartesian => {
                let inputs = geometry
                    .into_iter()
                    .enumerate()
                    .map(|(input, geometry)| (geometry.into_exact(), input))
                    .collect();
                NativeDrawing::Planar(Box::new(DerivedPlanarDrawing::build_exact(
                    inputs, "coverage",
                )?))
            },
            TopologyDomain::Chart(frame) => {
                let inputs = geometry
                    .into_iter()
                    .enumerate()
                    .map(|(input, geometry)| {
                        (
                            geometry
                                .into_exact()
                                .map(|[x, y]| ExactChartPoint::from_rationals(x, y)),
                            input,
                        )
                    })
                    .collect();
                NativeDrawing::Chart(Box::new(DerivedChartTopology::build(
                    frame, inputs, "coverage",
                )?))
            },
            TopologyDomain::Spherical(frame) => {
                let inputs = geometry
                    .into_iter()
                    .enumerate()
                    .map(|(input, geometry)| Ok((geometry.into_observed()?, input)))
                    .collect::<Result<Vec<_>>>()?;
                match DerivedSphericalDrawing::build(frame, inputs, &[])? {
                    MappedAttempt::Admitted(drawing) => NativeDrawing::Spherical(Box::new(drawing)),
                    MappedAttempt::Refine(requests) => {
                        let mut requests_by_input = std::collections::BTreeMap::new();
                        for request in requests {
                            match request {
                                MappedSampleRequest::Curve { edge, near } => {
                                    requests_by_input.entry(edge).or_insert(near);
                                },
                                MappedSampleRequest::Vertex(_) => {
                                    unreachable!(
                                        "unconstructed spherical proxies report input curves"
                                    )
                                },
                            }
                        }
                        let requests = bindings
                            .into_iter()
                            .enumerate()
                            .filter_map(|(input, binding)| {
                                requests_by_input
                                    .remove(&input)
                                    .map(|near| InputRefinement {
                                        origin: binding.origin,
                                        near: [
                                            ExactRational::from_f64(near.x),
                                            ExactRational::from_f64(near.y),
                                        ],
                                    })
                            })
                            .collect();
                        debug_assert!(
                            requests_by_input.is_empty(),
                            "subdivision feedback names input intervals"
                        );
                        return Ok(JointBuild::Refine(requests));
                    },
                }
            },
        };
        Ok(JointBuild::Drawing(Self {
            native,
            bindings,
            foreign_assignment: std::collections::BTreeMap::new(),
            probe_decisions,
        }))
    }

    /// Compose both original unions on these same cells.
    pub(super) fn support(&self, seeds: &[PairSeed]) -> Result<PairSupportAttempt> {
        match &self.native {
            NativeDrawing::Planar(drawing) => represented_support(
                drawing.cells(),
                |span, out| {
                    out.extend(drawing.span_uses(span).iter().filter_map(|use_| {
                        self.oriented(*drawing.binding(use_.input), use_.reversed)
                    }));
                },
                seeds,
            ),
            NativeDrawing::Chart(drawing) => represented_support(
                drawing.as_ref(),
                |span, out| {
                    out.extend(drawing.span_uses(span).filter_map(|(input, reversed)| {
                        self.oriented(*drawing.binding(input), reversed)
                    }));
                },
                seeds,
            ),
            NativeDrawing::Spherical(drawing) => represented_support(
                drawing.as_ref(),
                |span, out| {
                    out.extend(drawing.span_uses(span).filter_map(|(input, reversed)| {
                        self.oriented(*drawing.binding(input), reversed)
                    }));
                },
                seeds,
            ),
        }
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "native input ordinals resolve the immutable binding column supplied at construction"
    )]
    fn oriented(&self, input: usize, reversed: bool) -> Option<IntervalSide> {
        if matches!(
            self.bindings[input].origin,
            IntervalOrigin::Probe { .. } | IntervalOrigin::ForeignSite { .. }
        ) {
            return None;
        }
        let mut sides = self.bindings[input].sides;
        if reversed {
            sides.inside.reverse();
        }
        Some(sides)
    }

    /// Native routed images of all source-evaluated ports, in event/port/site order.
    ///
    /// Ports were noded with the complete interval drawing, so its actual
    /// constraints, common sites, zero atoms, fans and faces already apply.
    /// Original bindings remain with the caller's event, not these probe labels.
    #[expect(
        clippy::indexing_slicing,
        reason = "native input ordinals address this drawing's admitted binding column"
    )]
    fn probe_images(&self) -> Vec<JointProbeImage> {
        let mut images = Vec::new();
        self.visit_site_uses(|site, input| {
            if let IntervalOrigin::Probe { event, port, .. } = self.bindings[input].origin {
                images.push(JointProbeImage { event, port, site });
            }
        });
        images.sort_unstable_by_key(|image| (image.event, image.port, image.site));
        debug_assert_eq!(
            images
                .chunk_by(|a, b| a.event == b.event && a.port == b.port)
                .count(),
            self.bindings
                .iter()
                .filter(|binding| matches!(binding.origin, IntervalOrigin::Probe { .. }))
                .count(),
            "every submitted port has at least one native image"
        );
        images
    }

    /// Preserve each component decision, then check permitted actual site sets.
    ///
    /// Outcomes follow event order. Rejected or incomplete components cannot
    /// recover Common from the native images of their old routing brackets.
    ///
    /// The outcome supplies no coordinate-operation error certificate. Source
    /// sampling, order and side checks establish the working relationship before
    /// the caller uses these native construction decisions.
    #[expect(
        clippy::indexing_slicing,
        reason = "partition_point bounds the first sorted port's site prefix"
    )]
    pub(super) fn probe_outcomes(&self) -> Vec<JointProbeOutcome> {
        let images = self.probe_images();
        images
            .chunk_by(|a, b| a.event == b.event)
            .map(|ports| {
                let first = ports.first().expect("an event has submitted ports");
                let decision = self.probe_decisions[&first.event];
                match decision {
                    EventConstruction::Distinct => {
                        return JointProbeOutcome::Distinct { event: first.event };
                    },
                    EventConstruction::NeedsConstruction => {
                        return JointProbeOutcome::NeedsConstruction { event: first.event };
                    },
                    EventConstruction::CommonAssignment
                    | EventConstruction::ActualPoints
                    | EventConstruction::PinnedPoints => {},
                }
                let end = ports.partition_point(|port| port.port == first.port);
                let common = ports[..end].iter().find_map(|candidate| {
                    ports
                        .chunk_by(|a, b| a.port == b.port)
                        .all(|images| {
                            images
                                .binary_search_by_key(&candidate.site, |image| image.site)
                                .is_ok()
                        })
                        .then_some(candidate.site)
                });
                common.map_or(
                    if matches!(decision, EventConstruction::PinnedPoints) {
                        JointProbeOutcome::Distinct { event: first.event }
                    } else {
                        JointProbeOutcome::NeedsConstruction { event: first.event }
                    },
                    |site| JointProbeOutcome::Common {
                        event: first.event,
                        site,
                    },
                )
            })
            .collect()
    }

    /// Describe actual routed ports for a failed source-correspondence control.
    #[cfg(test)]
    pub(super) fn probe_image_report(&self) -> Result<Vec<String>> {
        self.probe_images()
            .into_iter()
            .map(|image| {
                let point = self.position(image.site)?.coordinates();
                let decision = match self.probe_decisions.get(&image.event) {
                    Some(EventConstruction::CommonAssignment) => "common assignment",
                    Some(EventConstruction::ActualPoints) => "actual points",
                    Some(EventConstruction::PinnedPoints) => "pinned points",
                    Some(EventConstruction::Distinct) => "distinct constraints",
                    Some(EventConstruction::NeedsConstruction) => "missing construction",
                    None => "no construction decision",
                };
                Ok(format!(
                    "event={} port={} site={} xy={point:?} construction={decision}",
                    image.event, image.port, image.site,
                ))
            })
            .collect()
    }

    /// Locate staged ports in all relevant native faces, including isolated hosts.
    ///
    /// A source-established fact applies only to its own operand. In particular,
    /// a foreign absence marker on a carrier wall must not choose one arbitrary
    /// side of that wall. The fact issuer and admission consumer remain separate.
    #[cfg(test)]
    pub(super) fn probe_faces(&self) -> Vec<JointProbeFaces> {
        let images = self.probe_images();
        match &self.native {
            NativeDrawing::Planar(drawing) => collect_probe_faces(drawing.cells(), &images),
            NativeDrawing::Chart(drawing) => collect_probe_faces(drawing.as_ref(), &images),
            NativeDrawing::Spherical(drawing) => collect_probe_faces(drawing.as_ref(), &images),
        }
    }

    /// Any actual native face, without an exterior or occupancy interpretation.
    ///
    /// A uniform state established on this entire carrier domain may use this
    /// face as a seed. A transported foreign state needs its own correspondence.
    pub(super) fn any_face(&self) -> Option<u32> {
        let count = match &self.native {
            NativeDrawing::Planar(drawing) => drawing.cells().face_count(),
            NativeDrawing::Chart(drawing) => drawing.face_count(),
            NativeDrawing::Spherical(drawing) => drawing.face_count(),
        };
        (count != 0).then_some(0)
    }

    /// Return represented-side conflicts to their named original intervals.
    ///
    /// Missing seeds/dual-component facts require source correspondence, not
    /// invented curve work. An empty result never resolves the supplied feedback.
    pub(super) fn support_refinement(
        &self,
        feedback: &PairFeedback,
    ) -> Result<Vec<InputRefinement>> {
        let position = |node| Ok(self.position(node)?.coordinates());
        match &self.native {
            NativeDrawing::Planar(drawing) => collect_support_refinement(
                &self.bindings,
                drawing.cells(),
                |span, out| {
                    out.extend(
                        drawing
                            .span_uses(span)
                            .iter()
                            .map(|use_| *drawing.binding(use_.input)),
                    );
                },
                position,
                feedback,
            ),
            NativeDrawing::Chart(drawing) => collect_support_refinement(
                &self.bindings,
                drawing.as_ref(),
                |span, out| {
                    out.extend(
                        drawing
                            .span_uses(span)
                            .map(|(input, _)| *drawing.binding(input)),
                    );
                },
                position,
                feedback,
            ),
            NativeDrawing::Spherical(drawing) => collect_support_refinement(
                &self.bindings,
                drawing.as_ref(),
                |span, out| {
                    out.extend(
                        drawing
                            .span_uses(span)
                            .map(|(input, _)| *drawing.binding(input)),
                    );
                },
                position,
                feedback,
            ),
        }
    }

    /// Visit input contributions once per physical site without valence products.
    fn visit_site_uses(&self, mut visit: impl FnMut(u32, usize)) {
        /// Share the traversal while each native owner's use type stays concrete.
        /// Expands a loop and invokes the enclosing visitor without returning.
        macro_rules! visit {
            ($drawing:expr, $count:expr) => {
                for node in 0..$count {
                    let node = u32::try_from(node).expect("admitted native site");
                    for use_ in $drawing.site_uses(node) {
                        visit(node, *$drawing.binding(use_.input));
                    }
                }
            };
        }
        match &self.native {
            NativeDrawing::Planar(drawing) => visit!(drawing, drawing.cells().node_count()),
            NativeDrawing::Chart(drawing) => visit!(drawing, drawing.node_count()),
            NativeDrawing::Spherical(drawing) => visit!(drawing, drawing.node_count()),
        }
    }

    /// Geometric representative of a site in this drawing's native namespace.
    ///
    /// Exact original positions remain separate from a shared encoded image;
    /// callers return each use to its named original carrier before admission.
    pub(super) fn position(&self, node: u32) -> Result<JointPosition> {
        match &self.native {
            NativeDrawing::Planar(drawing) => {
                let exact = drawing.exact_point(node);
                let [x, y, w] = exact.as_ref();
                Ok(JointPosition::Planar([
                    ExactRational::new(x.clone(), w.clone())?,
                    ExactRational::new(y.clone(), w.clone())?,
                ]))
            },
            NativeDrawing::Chart(drawing) => {
                Ok(JointPosition::Chart(drawing.ports(node).cloned().collect()))
            },
            NativeDrawing::Spherical(drawing) => Ok(JointPosition::Spherical {
                point: drawing.point(node),
            }),
        }
    }

    /// Nominate common spans with opposite selected-union source sides.
    ///
    /// This is represented incidence, not whole-subpath equality. Source sample
    /// order, actual map observations and every incident native port still need
    /// joint admission before the caller retains an original shared interface.
    pub(super) fn shared_spans(&self) -> Result<Vec<JointSharedSpan<'_>>> {
        match &self.native {
            NativeDrawing::Planar(drawing) => collect_shared_spans(
                &self.bindings,
                drawing.cells(),
                |span, out| {
                    out.extend(
                        drawing
                            .span_uses(span)
                            .iter()
                            .map(|use_| (*drawing.binding(use_.input), use_.reversed)),
                    );
                },
                |node, out| {
                    out.extend(
                        drawing
                            .site_uses(node)
                            .iter()
                            .map(|use_| (*drawing.binding(use_.input), use_.endpoints)),
                    );
                },
                |node| self.position(node),
            ),
            NativeDrawing::Chart(drawing) => collect_shared_spans(
                &self.bindings,
                drawing.as_ref(),
                |span, out| {
                    out.extend(
                        drawing
                            .span_uses(span)
                            .map(|(input, reversed)| (*drawing.binding(input), reversed)),
                    );
                },
                |node, out| {
                    out.extend(
                        drawing
                            .site_uses(node)
                            .iter()
                            .map(|use_| (*drawing.binding(use_.input), use_.endpoints)),
                    );
                },
                |node| self.position(node),
            ),
            NativeDrawing::Spherical(drawing) => collect_shared_spans(
                &self.bindings,
                drawing.as_ref(),
                |span, out| {
                    out.extend(
                        drawing
                            .span_uses(span)
                            .map(|(input, reversed)| (*drawing.binding(input), reversed)),
                    );
                },
                |node, out| {
                    out.extend(
                        drawing
                            .site_uses(node)
                            .iter()
                            .map(|use_| (*drawing.binding(use_.input), use_.endpoints)),
                    );
                },
                |node| self.position(node),
            ),
        }
    }

    /// Lend cross-group contacts without expanding high-valence sites pairwise.
    pub(super) fn sites(&self) -> Result<Vec<JointSite<'_>>> {
        match &self.native {
            NativeDrawing::Planar(drawing) => collect_sites(
                &self.bindings,
                drawing.cells().node_count(),
                |node, out| {
                    out.extend(
                        drawing
                            .site_uses(node)
                            .iter()
                            .map(|use_| (*drawing.binding(use_.input), use_.endpoints)),
                    );
                },
                |node| self.position(node),
            ),
            NativeDrawing::Chart(drawing) => collect_sites(
                &self.bindings,
                drawing.node_count(),
                |node, out| {
                    out.extend(
                        drawing
                            .site_uses(node)
                            .iter()
                            .map(|use_| (*drawing.binding(use_.input), use_.endpoints)),
                    );
                },
                |node| self.position(node),
            ),
            NativeDrawing::Spherical(drawing) => collect_sites(
                &self.bindings,
                drawing.node_count(),
                |node, out| {
                    out.extend(
                        drawing
                            .site_uses(node)
                            .iter()
                            .map(|use_| (*drawing.binding(use_.input), use_.endpoints)),
                    );
                },
                |node| self.position(node),
            ),
        }
    }

    /// Nominate new cross-group events to their named foreign source intervals.
    ///
    /// A site is visited once regardless of carrier valence. An input already
    /// ending at that physical site has its actual source sample; it needs no
    /// additional chord subdivision solely to rediscover that endpoint. This
    /// identity never grants original endpoint or field credit.
    pub(super) fn foreign_feedback<P: super::position::ProjectionPosition>(
        &self,
        carrier: &CoverageGroup,
        foreign: &CoverageGroup,
        prepared: &super::position::ProjectionImage<'_, '_, P>,
        chords: &[ComparisonChord],
    ) -> Result<Vec<MappedSampleRequest<P::Hint>>> {
        let sites = self.sites()?;
        let count = sites.iter().fold(0_usize, |count, site| {
            count.wrapping_add(
                site.uses
                    .iter()
                    .filter(|use_| matches!(use_.binding.origin, IntervalOrigin::Foreign { .. }))
                    .count(),
            )
        });
        let mut feedback = Vec::with_capacity(count);
        for site in sites {
            let has_probe = site
                .uses
                .iter()
                .any(|use_| matches!(use_.binding.origin, IntervalOrigin::Probe { .. }));
            let has_point = site
                .uses
                .iter()
                .any(|use_| matches!(use_.binding.origin, IntervalOrigin::ForeignSite { .. }));
            if has_probe
                && !has_point
                && self.shared_through_site(site.node, carrier, foreign, prepared, chords)?
            {
                // The existing source-evaluated probe stations this shared
                // interval; its insertion into the noder is not a new crossing.
                continue;
            }
            let near = site.position.coordinates();
            for use_ in site.uses {
                let IntervalOrigin::Foreign { chord } = use_.binding.origin else {
                    continue;
                };
                if use_.endpoints.into_iter().any(std::convert::identity) {
                    continue;
                }
                feedback.push(MappedSampleRequest::Curve {
                    edge: chord,
                    near: P::feedback_hint(&input_chord(chords, chord).rational_points(), &near)?,
                });
            }
        }
        Ok(feedback)
    }
}

/// Borrowed actual probe binding at a site of this same native construction.
struct SampledPort<'source> {
    /// Physical node in this construction's namespace.
    node: u32,
    /// Current foreign curve in the input directory.
    chord: usize,
    /// Actual selected recipe, independently of its encoded image.
    parameter: &'source SourceSampleParameter,
}

/// Borrow a probe's actual recipe only at an admitted native endpoint image.
fn sampled_port(
    binding: &JointBinding,
    node: u32,
    endpoints: [bool; 2],
) -> Option<SampledPort<'_>> {
    let IntervalOrigin::Probe {
        foreign: Some(ForeignInput::Curve(chord)),
        sampled: Some(parameter),
        ..
    } = &binding.origin
    else {
        return None;
    };
    if !endpoints.into_iter().any(std::convert::identity)
        || !matches!(binding.sides.side, PairSide::Foreign)
    {
        return None;
    }
    Some(SampledPort {
        node,
        chord: *chord,
        parameter,
    })
}

/// Recover unique actual recipes from sorted native site/probe bindings.
///
/// Borrow these facts once per host collection or contact fan, never rescan a
/// high-valence native fan for each curve use. Coordinates do not identify a
/// recipe; conflicting actual recipes remain unresolved. The retaining caller
/// still replays all leaves.
fn sampled_parameters(
    ports: &[SampledPort<'_>],
    foreign: ForeignInput,
    nodes: [u32; 2],
) -> Option<[Option<SourceSampleParameter>; 2]> {
    let mut sampled: [Option<SourceSampleParameter>; 2] = [None, None];
    let ForeignInput::Curve(chord) = foreign else {
        return Some(sampled);
    };
    for (node, parameter) in nodes.into_iter().zip(&mut sampled) {
        let start = ports.partition_point(|port| (port.node, port.chord) < (node, chord));
        for port in ports
            .iter()
            .skip(start)
            .take_while(|port| (port.node, port.chord) == (node, chord))
        {
            if parameter
                .as_ref()
                .is_some_and(|previous| previous != port.parameter)
            {
                return None;
            }
            *parameter = Some(port.parameter.clone());
        }
    }
    Some(sampled)
}

/// Seed native face components only from actual original carrier uses.
#[expect(
    clippy::indexing_slicing,
    reason = "native input, span and face IDs belong to this same pair construction"
)]
fn collect_foreign_hosts(
    bindings: &[JointBinding],
    topology: &impl CellTopology,
    mut span_uses: impl FnMut(usize, &mut Vec<(usize, bool)>),
    mut site_uses: impl FnMut(u32, &mut Vec<(usize, [bool; 2])>),
    mut position: impl FnMut(u32) -> Result<JointPosition>,
    mut dart_positions: impl FnMut(u32) -> Result<[JointPosition; 2]>,
    carrier: &CoverageGroup,
) -> Result<Option<Vec<JointForeignHost>>> {
    let mut labels = vec![None; topology.span_count()];
    let mut uses = Vec::new();
    for (span, label) in labels.iter_mut().enumerate() {
        uses.clear();
        span_uses(span, &mut uses);
        for &(input, reversed) in &uses {
            let IntervalOrigin::Carrier { span, .. } = bindings[input].origin else {
                continue;
            };
            let mut faces = carrier.original_span_faces(span);
            if reversed {
                faces.reverse();
            }
            if label.is_some_and(|previous| previous != faces) {
                return Ok(None);
            }
            *label = Some(faces);
        }
    }
    let regions = coarsened_faces(
        topology,
        labels
            .iter()
            .map(|label| label.is_some_and(|[left, right]| left != right)),
    );
    let mut original = vec![None; topology.face_count()];
    for (span, label) in labels.into_iter().enumerate() {
        let Some(label) = label else { continue };
        let dart = forward_dart(span);
        for (face, label) in [topology.left_face(dart), topology.left_face(dart ^ 1)]
            .into_iter()
            .zip(label)
        {
            let entry = &mut original[regions[face as usize]];
            if entry.is_some_and(|previous| previous != label) {
                return Ok(None);
            }
            *entry = Some(label);
        }
    }
    let uniform = carrier.geometry.uniform_face();
    let mut hosts = Vec::new();
    let mut represented = vec![false; bindings.len()];
    // Borrow every input end's actual native images once. A high-valence node
    // can host many fragments; rescanning its complete fan for each use would
    // repeat quadratic work. Multiple images retain native chart aliases.
    let mut endpoint_images = vec![[Vec::new(), Vec::new()]; bindings.len()];
    let mut sites = Vec::new();
    let mut sampled = Vec::new();
    for node in 0..topology.node_count() {
        let node = u32::try_from(node).expect("admitted joint node");
        sites.clear();
        site_uses(node, &mut sites);
        for &(input, endpoints) in &sites {
            if let Some(port) = sampled_port(&bindings[input], node, endpoints) {
                sampled.push(port);
            }
            for (end, present) in endpoints.into_iter().enumerate() {
                if present {
                    endpoint_images[input][end].push(node);
                }
            }
        }
    }
    sampled.sort_unstable_by_key(|port| (port.node, port.chord));
    for span in 0..topology.span_count() {
        uses.clear();
        span_uses(span, &mut uses);
        let dart = forward_dart(span);
        let faces = [topology.left_face(dart), topology.left_face(dart ^ 1)]
            .map(|face| original[regions[face as usize]].or(uniform));
        for &(input, reversed) in &uses {
            let Some(foreign) = bindings[input].origin.foreign_input() else {
                continue;
            };
            let [Some(mut left), Some(mut right)] = faces else {
                return Ok(None);
            };
            if reversed {
                std::mem::swap(&mut left, &mut right);
            }
            let mut nodes = topology.span_nodes(span);
            if reversed {
                nodes.reverse();
            }
            let Some(parameters) = sampled_parameters(&sampled, foreign, nodes) else {
                return Ok(None);
            };
            hosts.push(JointForeignHost {
                foreign,
                points: dart_positions(dart ^ u32::from(reversed))?,
                endpoints: nodes.map(|node| {
                    endpoint_images[input]
                        .each_ref()
                        .map(|images| images.binary_search(&node).is_ok())
                }),
                sampled: parameters,
                faces: OriginalHostFaces::Sides([left, right]),
            });
            represented[input] = true;
        }
    }
    let mut isolated = topology.isolated_hosts().collect::<Vec<_>>();
    isolated.sort_unstable_by_key(|&(node, face)| (node, face));
    for node in 0..topology.node_count() {
        let node = u32::try_from(node).expect("admitted joint node");
        sites.clear();
        site_uses(node, &mut sites);
        for &(input, _) in &sites {
            if represented[input] {
                continue;
            }
            let Some(foreign) = bindings[input].origin.foreign_input() else {
                continue;
            };
            let mut faces = Vec::new();
            let start = isolated.partition_point(|&(site, _)| site < node);
            for face in topology
                .incident_darts(node)
                .flat_map(|dart| [topology.left_face(dart), topology.left_face(dart ^ 1)])
                .chain(
                    isolated
                        .iter()
                        .skip(start)
                        .take_while(|&&(site, _)| site == node)
                        .map(|&(_, face)| face),
                )
            {
                let Some(face) = original[regions[face as usize]].or(uniform) else {
                    return Ok(None);
                };
                if !faces.contains(&face) {
                    faces.push(face);
                }
            }
            if faces.is_empty() {
                return Ok(None);
            }
            hosts.push(JointForeignHost {
                foreign,
                points: [position(node)?, position(node)?],
                endpoints: [endpoint_images[input]
                    .each_ref()
                    .map(|images| images.binary_search(&node).is_ok());
                    2],
                sampled: [None, None],
                faces: OriginalHostFaces::Point(faces),
            });
            represented[input] = true;
        }
    }
    if bindings
        .iter()
        .enumerate()
        .any(|(input, binding)| binding.origin.foreign_input().is_some() && !represented[input])
    {
        return Ok(None);
    }
    Ok(Some(hosts))
}

/// Keep source-side and original interval identity when localizing support work.
#[expect(
    clippy::indexing_slicing,
    reason = "conflicts and native input ordinals belong to this same completed drawing"
)]
fn collect_support_refinement(
    bindings: &[JointBinding],
    topology: &impl CellTopology,
    mut uses: impl FnMut(usize, &mut Vec<usize>),
    position: impl Fn(u32) -> Result<[ExactRational; 2]>,
    feedback: &PairFeedback,
) -> Result<Vec<InputRefinement>> {
    let PairFeedback::Native { side, conflict } = feedback else {
        return Ok(Vec::new());
    };
    let mut scratch = Vec::new();
    let mut output = Vec::new();
    let mut nominate = |span| -> Result<bool> {
        scratch.clear();
        uses(span, &mut scratch);
        scratch.retain(|&input| {
            let binding = &bindings[input];
            binding.sides.side == *side && !matches!(binding.origin, IntervalOrigin::Probe { .. })
        });
        if scratch.is_empty() {
            return Ok(false);
        }
        let [node, _] = topology.span_nodes(span);
        let near = position(node)?;
        output.extend(scratch.iter().map(|&input| InputRefinement {
            origin: bindings[input].origin.clone(),
            near: near.clone(),
        }));
        Ok(true)
    };
    match conflict {
        BoundaryConflict::Transition { span } => {
            nominate(*span)?;
        },
        BoundaryConflict::Seed { face } => {
            // Other-operand walls and proof ports can subdivide the source face.
            // Walk across them until this operand's own intervals are reached.
            let dual = FaceDual::from_topology(topology);
            let mut seen = vec![false; topology.face_count()];
            let mut inspected = vec![false; topology.span_count()];
            seen[*face as usize] = true;
            let mut pending = vec![*face];
            while let Some(face) = pending.pop() {
                for arc in dual.arcs_from(face as usize) {
                    if std::mem::replace(&mut inspected[arc.span], true) {
                        continue;
                    }
                    if !nominate(arc.span)? && !std::mem::replace(&mut seen[arc.to as usize], true)
                    {
                        pending.push(arc.to);
                    }
                }
            }
        },
        BoundaryConflict::Unseeded { .. } => {},
    }
    Ok(output)
}

/// Collect all port sectors without projecting points or assuming an exterior ID.
#[cfg(test)]
fn collect_probe_faces(
    topology: &impl CellTopology,
    images: &[JointProbeImage],
) -> Vec<JointProbeFaces> {
    let mut hosts = topology.isolated_hosts().collect::<Vec<_>>();
    hosts.sort_unstable_by_key(|&(node, face)| (node, face));
    images
        .chunk_by(|a, b| a.event == b.event && a.port == b.port)
        .map(|images| {
            let first = images.first().expect("a submitted port has native images");
            let mut faces = Vec::new();
            for image in images {
                let before = faces.len();
                for dart in topology.incident_darts(image.site) {
                    faces.extend([topology.left_face(dart), topology.left_face(dart ^ 1)]);
                }
                let start = hosts.partition_point(|&(node, _)| node < image.site);
                faces.extend(
                    hosts
                        .iter()
                        .skip(start)
                        .take_while(|&&(node, _)| node == image.site)
                        .map(|&(_, face)| face),
                );
                debug_assert!(
                    faces.len() > before,
                    "every native probe image has incident faces or an isolated host"
                );
            }
            faces.sort_unstable();
            faces.dedup();
            JointProbeFaces {
                event: first.event,
                port: first.port,
                faces,
            }
        })
        .collect()
}

#[expect(
    clippy::indexing_slicing,
    reason = "native input ordinals address the joint drawing's immutable binding column"
)]
fn collect_shared_spans<'drawing>(
    bindings: &'drawing [JointBinding],
    topology: &impl CellTopology,
    mut uses: impl FnMut(usize, &mut Vec<(usize, bool)>),
    mut site_uses: impl FnMut(u32, &mut Vec<(usize, [bool; 2])>),
    position: impl Fn(u32) -> Result<JointPosition>,
) -> Result<Vec<JointSharedSpan<'drawing>>> {
    let mut scratch = Vec::new();
    let mut shared = Vec::new();
    for span in 0..topology.span_count() {
        scratch.clear();
        uses(span, &mut scratch);
        let mut deltas = [0_i64; 2];
        for &(input, reversed) in &scratch {
            let binding = &bindings[input];
            if matches!(binding.origin, IntervalOrigin::Probe { .. }) {
                continue;
            }
            let mut inside = binding.sides.inside;
            if reversed {
                inside.reverse();
            }
            let delta = binding.sides.side.select_mut(&mut deltas);
            let [left, right] = inside;
            *delta = delta.wrapping_add(i64::from(left).wrapping_sub(i64::from(right)));
        }
        if !matches!(deltas, [1, -1] | [-1, 1]) {
            continue;
        }
        let [a, b] = topology.span_nodes(span);
        let mut endpoints = [
            std::collections::BTreeMap::new(),
            std::collections::BTreeMap::new(),
        ];
        let mut sites = Vec::new();
        for (node, map) in [a, b].into_iter().zip(&mut endpoints) {
            sites.clear();
            site_uses(node, &mut sites);
            for &(input, flags) in &sites {
                let entry = map.entry(input).or_insert([false; 2]);
                for (present, flag) in entry.iter_mut().zip(flags) {
                    *present |= flag;
                }
            }
        }
        shared.push(JointSharedSpan {
            positions: [position(a)?, position(b)?],
            uses: scratch
                .iter()
                .map(|&(input, reversed)| JointSharedUse {
                    binding: &bindings[input],
                    reversed,
                    endpoints: endpoints
                        .each_ref()
                        .map(|map| map.get(&input).copied().unwrap_or_default()),
                })
                .collect(),
        });
    }
    Ok(shared)
}

fn carrier_inputs(cuts: &CarrierCuts<'_>, topology: &impl CellTopology) -> Result<Vec<JointInput>> {
    let carrier = cuts.carrier;
    let zero = ExactRational::zero();
    let one = ExactRational::one();
    let chart_seam = match &carrier.source {
        OriginalSource::Chart(source) => {
            let axis = source.frame().longitude();
            let half = axis.half_period();
            Some((
                axis,
                ExactRational::from_f64(-half),
                ExactRational::from_f64(half),
            ))
        },
        OriginalSource::Planar(_) | OriginalSource::Spherical(_) => None,
    };
    let support = carrier.source.row_support();
    let count = cuts
        .spans
        .values()
        .try_fold(topology.span_count(), |count, cuts| {
            count
                .checked_add(cuts.len())
                .ok_or(crate::error::ResourceError::SizeOverflow)
        })?;
    let mut inputs = Vec::with_capacity(count);
    for span in 0..topology.span_count() {
        let dart = forward_dart(span);
        let inside = [dart, dart ^ 1].map(|dart| support.any_face(topology.left_face(dart)));
        let mut first = zero.clone();
        let mut a = carrier.sample_geometry(span, &first)?;
        for last in cuts
            .spans
            .get(&span)
            .into_iter()
            .flatten()
            .cloned()
            .chain(std::iter::once(one.clone()))
        {
            let b = carrier.sample_geometry(span, &last)?;
            let mut points = [a.clone(), b.clone()];
            if let Some((axis, seam, half)) = &chart_seam {
                // Native Chart atoms are split at the fixed seam. The source
                // sampler retains its initial sheet, including interior values
                // outside the canonical strip. Open each sampled interval on
                // the same fixed-seam bank as the source's native cut.
                for point in &mut points {
                    let x = axis
                        .canonicalize(point[0].round()?)
                        .map_err(|error| {
                            crate::geometry::GeometryErrorKind::Invalid(error.to_string().into())
                        })?
                        .get();
                    point[0] = ExactRational::from_f64(x);
                }
                if points[0][0] == *seam && points[1][0].try_cmp(&zero)?.is_gt() {
                    points[0][0] = half.clone();
                } else if points[1][0] == *seam && points[0][0].try_cmp(&zero)?.is_gt() {
                    points[1][0] = half.clone();
                }
            }
            inputs.push(JointInput {
                geometry: JointGeometry::Exact(points),
                binding: JointBinding {
                    origin: IntervalOrigin::Carrier {
                        span,
                        parameters: [first, last.clone()],
                    },
                    sides: IntervalSide {
                        side: PairSide::Carrier,
                        inside,
                    },
                },
            });
            first = last;
            a = b;
        }
    }
    Ok(inputs)
}

#[expect(
    clippy::indexing_slicing,
    reason = "native input ordinals resolve this drawing's immutable binding column"
)]
fn collect_sites(
    bindings: &[JointBinding],
    count: usize,
    mut uses: impl FnMut(u32, &mut Vec<(usize, [bool; 2])>),
    position: impl Fn(u32) -> Result<JointPosition>,
) -> Result<Vec<JointSite<'_>>> {
    let mut scratch = Vec::new();
    let mut sites = Vec::new();
    for node in 0..count {
        let node = u32::try_from(node).expect("admitted native site");
        scratch.clear();
        uses(node, &mut scratch);
        let carrier = scratch
            .iter()
            .any(|&(input, _)| bindings[input].sides.side == PairSide::Carrier);
        let foreign = scratch
            .iter()
            .any(|&(input, _)| bindings[input].sides.side == PairSide::Foreign);
        if carrier && foreign {
            sites.push(JointSite {
                node,
                position: position(node)?,
                uses: scratch
                    .iter()
                    .map(|&(input, endpoints)| JointSiteUse {
                        binding: &bindings[input],
                        endpoints,
                    })
                    .collect(),
            });
        }
    }
    Ok(sites)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::GeographicFrame;

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn original_chart_seam_guard_keeps_its_actual_eastern_bank() {
        use std::sync::Arc;

        use super::super::input::{CapturedCoverage, CoverageBatch};
        use crate::crs::frame::{Frame, crs_arc_static};
        use crate::geometry::space::{GeometryModel, Space};
        use crate::geometry::storage::{ArrayRows, GeometryArrayStorage, StorageLayout};

        let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let source = Space::new(frame.clone(), GeometryModel::Chart).unwrap();
        let rows = ArrayRows::admit(
            Arc::new(GeometryArrayStorage::Mixed(vec![
                crate::io::parse_wkt("POLYGON((0 0,2 0,1 1,0 0))").unwrap(),
            ])),
            None,
            StorageLayout::LogicalRows,
        )
        .unwrap()
        .with_directed_regions();
        let captured = CapturedCoverage::capture(
            vec![CoverageBatch {
                rows,
                space: source,
            }],
            Space::planar(frame),
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let OriginalSource::Chart(topology) = &carrier.source else {
            panic!("the original group retains its Chart source");
        };
        let mut cuts = CarrierCuts::new(carrier);
        let inputs = carrier_inputs(&cuts, topology.as_ref()).unwrap();
        let mut observed = None;
        for input in &inputs {
            let IntervalOrigin::Carrier { span, .. } = &input.binding.origin else {
                unreachable!("carrier inputs retain their original spans");
            };
            let start = carrier
                .sample_geometry(*span, &ExactRational::zero())
                .unwrap();
            let end = carrier
                .sample_geometry(*span, &ExactRational::one())
                .unwrap();
            let original =
                [start, end].map(|point| point.map(|coordinate| coordinate.round().unwrap()));
            if original == [[91.0, 0.0], [-180.0, 0.0]] {
                assert_eq!(input.binding.sides.inside, [false, false]);
                let JointGeometry::Exact(points) = &input.geometry else {
                    panic!("the original Chart interval supplies its native proxy");
                };
                assert_eq!(
                    points
                        .clone()
                        .map(|point| point.map(|coordinate| coordinate.round().unwrap())),
                    [[91.0, 0.0], [180.0, 0.0]]
                );
                observed = Some(*span);
            }
        }
        let span = observed.expect("the original eastern seam guard must be exercised");
        let JointBuild::Drawing(drawing) =
            JointDrawing::build(TopologyDomain::Chart(GeographicFrame::crs84()), inputs).unwrap()
        else {
            panic!("original Chart guard intervals are already admitted");
        };
        assert!(
            matches!(
                drawing
                    .support(&[PairSeed {
                        side: PairSide::Foreign,
                        face: 0,
                        inside: false,
                    }])
                    .unwrap(),
                PairSupportAttempt::Admitted(_)
            ),
            "the original carrier and its transparent guards retain coherent faces"
        );
        cuts.spans.insert(span, vec![ExactRational::from_f64(0.5)]);
        let fragments = carrier_inputs(&cuts, topology.as_ref())
            .unwrap()
            .into_iter()
            .filter_map(|input| match (input.binding.origin, input.geometry) {
                (IntervalOrigin::Carrier { span: actual, .. }, JointGeometry::Exact(points))
                    if actual == span =>
                {
                    Some(points.map(|point| point.map(|coordinate| coordinate.round().unwrap())))
                },
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(fragments, vec![[[91.0, 0.0], [135.5, 0.0]], [
            [135.5, 0.0],
            [180.0, 0.0]
        ],]);
    }

    fn rectangle(side: PairSide, x: [f64; 2]) -> Vec<JointInput> {
        let points = [
            Point::new_raw_xy(x[0], 0.0),
            Point::new_raw_xy(x[1], 0.0),
            Point::new_raw_xy(x[1], 1.0),
            Point::new_raw_xy(x[0], 1.0),
            Point::new_raw_xy(x[0], 0.0),
        ];
        points
            .array_windows::<2>()
            .enumerate()
            .map(|(edge, &points)| {
                let origin = match side {
                    PairSide::Carrier => IntervalOrigin::Carrier {
                        span: edge,
                        parameters: [ExactRational::zero(), ExactRational::one()],
                    },
                    PairSide::Foreign => IntervalOrigin::Foreign { chord: edge },
                };
                JointInput {
                    geometry: JointGeometry::Observed(points),
                    binding: JointBinding {
                        origin,
                        sides: IntervalSide {
                            side,
                            inside: [true, false],
                        },
                    },
                }
            })
            .collect()
    }

    #[rstest::rstest]
    #[case::cartesian_boundary(TopologyDomain::Cartesian, true)]
    #[case::cartesian_interior(TopologyDomain::Cartesian, false)]
    #[case::chart_boundary(TopologyDomain::Chart(GeographicFrame::crs84()), true)]
    #[case::chart_interior(TopologyDomain::Chart(GeographicFrame::crs84()), false)]
    #[case::spherical_boundary(TopologyDomain::Spherical(GeographicFrame::crs84()), true)]
    #[case::spherical_interior(TopologyDomain::Spherical(GeographicFrame::crs84()), false)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn marker_faces_keep_every_carrier_sector_for_a_foreign_side_fact(
        #[case] domain: TopologyDomain,
        #[case] boundary: bool,
    ) {
        let mut inputs = rectangle(PairSide::Carrier, [0.0, 1.0]);
        inputs.extend(rectangle(PairSide::Foreign, [2.0, 3.0]));
        let point = if boundary {
            Point::new_raw_xy(1.0, 0.0)
        } else {
            Point::new_raw_xy(0.5, 0.5)
        };
        inputs.push(JointProbe::observed(23, 4, PairSide::Foreign, point).input);
        let JointBuild::Drawing(drawing) = JointDrawing::build(domain, inputs).unwrap() else {
            panic!("short source rectangles and a point need no angular subdivision");
        };
        let faces = drawing.probe_faces();
        let [marker] = faces.as_slice() else {
            panic!("the one submitted marker retains its port namespace");
        };
        assert_eq!((marker.event, marker.port), (23, 4));
        assert!(!marker.faces.is_empty());
        let PairSupportAttempt::Admitted(support) = drawing.support(&[]).unwrap() else {
            panic!("original rectangle transitions establish their face states");
        };
        let [carrier, foreign] = &support.operands;
        assert!(marker.faces.iter().all(|&face| !foreign.face(0, face)));
        let mut carrier_states = marker
            .faces
            .iter()
            .map(|&face| carrier.face(0, face))
            .collect::<Vec<_>>();
        carrier_states.sort_unstable();
        carrier_states.dedup();
        assert_eq!(
            carrier_states,
            if boundary {
                vec![false, true]
            } else {
                vec![true]
            }
        );
        let seeds = marker
            .faces
            .iter()
            .map(|&face| PairSeed {
                side: PairSide::Foreign,
                face,
                inside: false,
            })
            .collect::<Vec<_>>();
        assert!(matches!(
            drawing.support(&seeds).unwrap(),
            PairSupportAttempt::Admitted(_)
        ));
    }

    #[rstest::rstest]
    #[case::cartesian(TopologyDomain::Cartesian)]
    #[case::chart(TopologyDomain::Chart(GeographicFrame::crs84()))]
    #[case::spherical(TopologyDomain::Spherical(GeographicFrame::crs84()))]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn marker_only_drawing_uses_native_hosts_without_a_synthetic_source_wall(
        #[case] domain: TopologyDomain,
    ) {
        let JointBuild::Drawing(drawing) = JointDrawing::build(domain, vec![
            JointProbe::observed(8, 2, PairSide::Carrier, Point::new_raw_xy(10.0, 20.0)).input,
        ])
        .unwrap() else {
            panic!("a constant marker needs no source subdivision");
        };
        let faces = drawing.probe_faces();
        let [marker] = faces.as_slice() else {
            panic!("the marker retains its actual native image");
        };
        assert_eq!((marker.event, marker.port), (8, 2));
        assert!(!marker.faces.is_empty());
        let PairSupportAttempt::Refine(feedback) = drawing.support(&[]).unwrap() else {
            panic!("a point marker does not invent either operand's background");
        };
        assert!(matches!(
            feedback,
            PairFeedback::SourceSeed(PairSide::Carrier | PairSide::Foreign)
        ));
        assert!(drawing.support_refinement(&feedback).unwrap().is_empty());
        let seeds = marker
            .faces
            .iter()
            .flat_map(|&face| {
                [
                    PairSeed {
                        side: PairSide::Carrier,
                        face,
                        inside: true,
                    },
                    PairSeed {
                        side: PairSide::Foreign,
                        face,
                        inside: false,
                    },
                ]
            })
            .collect::<Vec<_>>();
        let PairSupportAttempt::Admitted(support) = drawing.support(&seeds).unwrap() else {
            panic!("explicit Full/Empty backgrounds require no fabricated boundary");
        };
        assert!(!support.has_overlap());
    }

    #[rstest::rstest]
    #[case::cartesian(TopologyDomain::Cartesian)]
    #[case::chart(TopologyDomain::Chart(GeographicFrame::crs84()))]
    #[case::spherical(TopologyDomain::Spherical(GeographicFrame::crs84()))]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn conflicting_native_transitions_return_every_original_foreign_interval(
        #[case] domain: TopologyDomain,
    ) {
        let mut inputs = rectangle(PairSide::Carrier, [0.0, 1.0]);
        inputs.extend(rectangle(PairSide::Foreign, [1.0, 2.0]));
        let mut duplicate = rectangle(PairSide::Foreign, [1.0, 2.0]);
        for input in &mut duplicate {
            let IntervalOrigin::Foreign { chord } = &mut input.binding.origin else {
                panic!("the provisional foreign loop keeps its sampler namespace");
            };
            *chord = chord.wrapping_add(8);
        }
        inputs.extend(duplicate);
        let JointBuild::Drawing(drawing) = JointDrawing::build(domain, inputs).unwrap() else {
            panic!("short provisional intervals need no angular subdivision");
        };
        let PairSupportAttempt::Refine(feedback) = drawing.support(&[]).unwrap() else {
            panic!("two noncancelled transitions cannot pick an arbitrary area owner");
        };
        assert!(matches!(feedback, PairFeedback::Native {
            side: PairSide::Foreign,
            conflict: BoundaryConflict::Transition { .. },
        }));
        let requests = drawing.support_refinement(&feedback).unwrap();
        let mut chords = requests
            .iter()
            .map(|request| {
                let Some(edge) = request.foreign_chord() else {
                    panic!("native side feedback must return to its foreign original sampler");
                };
                edge
            })
            .collect::<Vec<_>>();
        chords.sort_unstable();
        chords.dedup();
        assert_eq!(chords.len(), 2);
        assert_eq!(chords[1].wrapping_sub(chords[0]), 8);
    }

    #[rstest::rstest]
    #[case::cartesian(TopologyDomain::Cartesian)]
    #[case::chart(TopologyDomain::Chart(GeographicFrame::crs84()))]
    #[case::spherical(TopologyDomain::Spherical(GeographicFrame::crs84()))]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn source_host_feedback_crosses_other_operand_walls_to_its_own_intervals(
        #[case] domain: TopologyDomain,
    ) {
        let mut inputs = rectangle(PairSide::Carrier, [0.0, 1.0]);
        inputs.extend(rectangle(PairSide::Foreign, [2.0, 3.0]));
        inputs.push(
            JointProbe::observed(80, 5, PairSide::Carrier, Point::new_raw_xy(0.5, 0.5)).input,
        );
        let JointBuild::Drawing(drawing) = JointDrawing::build(domain, inputs).unwrap() else {
            panic!("short source intervals need no angular subdivision");
        };
        let faces = drawing.probe_faces();
        let [marker] = faces.as_slice() else {
            panic!("the marker keeps its native face location");
        };
        let face = *marker.faces.first().expect("the marker has a native host");
        // Exercise localization of an already-issued native host conflict. This
        // query does not issue an inclusion or absence fact about the marker.
        let feedback = PairFeedback::Native {
            side: PairSide::Foreign,
            conflict: BoundaryConflict::Seed { face },
        };
        let requests = drawing.support_refinement(&feedback).unwrap();
        let mut chords = requests
            .iter()
            .map(|request| {
                let Some(edge) = request.foreign_chord() else {
                    panic!("foreign host feedback must not nominate the carrier's inner wall");
                };
                edge
            })
            .collect::<Vec<_>>();
        chords.sort_unstable();
        chords.dedup();
        assert_eq!(chords, [0, 1, 2, 3]);
    }

    #[rstest::rstest]
    #[case::cartesian(TopologyDomain::Cartesian)]
    #[case::chart(TopologyDomain::Chart(GeographicFrame::crs84()))]
    #[case::spherical(TopologyDomain::Spherical(GeographicFrame::crs84()))]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn one_native_drawing_lends_contact_bindings_and_binary_support(
        #[case] domain: TopologyDomain,
    ) {
        let mut inputs = rectangle(PairSide::Carrier, [0.0, 1.0]);
        inputs.extend(rectangle(PairSide::Foreign, [1.0, 2.0]));
        let JointBuild::Drawing(drawing) = JointDrawing::build(domain, inputs).unwrap() else {
            panic!("short admitted proxies need no preconstruction subdivision");
        };
        let PairSupportAttempt::Admitted(support) = drawing.support(&[]).unwrap() else {
            panic!("adjacent original intervals have coherent native source sides");
        };
        assert!(!support.has_overlap());
        let shared = drawing.shared_spans().unwrap();
        assert_eq!(shared.len(), 1);
        assert!(
            shared[0]
                .uses
                .iter()
                .any(|use_| { matches!(use_.binding.origin, IntervalOrigin::Carrier { .. }) })
        );
        assert!(
            shared[0]
                .uses
                .iter()
                .any(|use_| { matches!(use_.binding.origin, IntervalOrigin::Foreign { .. }) })
        );
        let sites = drawing.sites().unwrap();
        assert_eq!(sites.len(), 2);
        for site in sites {
            assert!(
                site.uses
                    .iter()
                    .any(|use_| { matches!(use_.binding.origin, IntervalOrigin::Carrier { .. }) })
            );
            assert!(
                site.uses
                    .iter()
                    .any(|use_| { matches!(use_.binding.origin, IntervalOrigin::Foreign { .. }) })
            );
        }
    }

    #[test]
    fn original_exact_carrier_reaches_the_actual_tile_affine_before_narrowing() {
        use crate::geometry::{ExactDyadic, TileGrid};

        let origin = 1e15;
        let fraction =
            ExactRational::new(ExactDyadic::from_i64(2), ExactDyadic::from_i64(3)).unwrap();
        let x = ExactRational::from_f64(origin).try_add(&fraction).unwrap();
        let inputs = vec![
            JointInput {
                geometry: JointGeometry::Exact([[x.clone(), ExactRational::from_f64(-1.0)], [
                    x,
                    ExactRational::one(),
                ]]),
                binding: JointBinding {
                    origin: IntervalOrigin::Carrier {
                        span: 0,
                        parameters: [ExactRational::zero(), ExactRational::one()],
                    },
                    sides: IntervalSide {
                        side: PairSide::Carrier,
                        inside: [false, false],
                    },
                },
            },
            JointInput {
                geometry: JointGeometry::Observed([
                    Point::new_raw_xy(origin, 0.0),
                    Point::new_raw_xy(origin + 1.0, 0.0),
                ]),
                binding: JointBinding {
                    origin: IntervalOrigin::Foreign { chord: 0 },
                    sides: IntervalSide {
                        side: PairSide::Foreign,
                        inside: [false, false],
                    },
                },
            },
        ];
        let JointBuild::Drawing(drawing) =
            JointDrawing::build(TopologyDomain::Cartesian, inputs).unwrap()
        else {
            panic!("finite Cartesian carriers need no angular subdivision");
        };
        let mut sites = drawing.sites().unwrap();
        assert_eq!(sites.len(), 1);
        let site = sites.pop().unwrap();
        let JointPosition::Planar([x, y]) = site.position else {
            panic!("a Cartesian contact retains its exact native geometry");
        };
        let grid = TileGrid::custom([origin, -1.0, origin + 1.0, 1.0], 256).unwrap();
        let [local, _] = grid.position_exact(&x, &y).unwrap();
        let expected =
            ExactRational::new(ExactDyadic::from_i64(512), ExactDyadic::from_i64(3)).unwrap();
        assert!(local.try_cmp(&expected).unwrap().is_eq());
        assert_eq!(local.round().unwrap().round_ties_even(), 171.0);
        let [premature, _] = grid
            .position_exact(&ExactRational::from_f64(x.round().unwrap()), &y)
            .unwrap();
        assert_eq!(premature.round().unwrap(), 160.0);
    }

    #[rstest::rstest]
    #[case::cartesian_common(TopologyDomain::Cartesian, 1.0, true)]
    #[case::cartesian_distinct(TopologyDomain::Cartesian, 1.25, false)]
    #[case::chart_common(TopologyDomain::Chart(GeographicFrame::crs84()), 1.0, true)]
    #[case::chart_distinct(TopologyDomain::Chart(GeographicFrame::crs84()), 1.25, false)]
    #[case::spherical_common(TopologyDomain::Spherical(GeographicFrame::crs84()), 1.0, true)]
    #[case::spherical_distinct(TopologyDomain::Spherical(GeographicFrame::crs84()), 1.25, false)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn incident_ports_share_one_site_only_when_the_full_native_drawing_admits_it(
        #[case] domain: TopologyDomain,
        #[case] foreign_x: f64,
        #[case] common: bool,
    ) {
        let mut inputs = rectangle(PairSide::Carrier, [0.0, 1.0]);
        inputs.extend(rectangle(PairSide::Foreign, [1.0, 2.0]));
        inputs.extend([
            JointProbe::exact(7, 0, PairSide::Carrier, [
                ExactRational::one(),
                ExactRational::from_f64(0.5),
            ])
            .input,
            JointProbe::observed(7, 1, PairSide::Foreign, Point::new_raw_xy(foreign_x, 0.5)).input,
        ]);
        let JointBuild::Drawing(drawing) = JointDrawing::build(domain, inputs).unwrap() else {
            panic!("short finite intervals and constant source probes need no subdivision");
        };
        let outcomes = drawing.probe_outcomes();
        assert_eq!(outcomes.len(), 1);
        match outcomes[0] {
            JointProbeOutcome::Common { event, site } => {
                assert!(common);
                assert_eq!(event, 7);
                let ports = drawing
                    .probe_images()
                    .into_iter()
                    .filter(|image| image.event == event)
                    .map(|image| (image.port, image.site))
                    .collect::<std::collections::BTreeSet<_>>();
                assert_eq!(
                    ports,
                    std::collections::BTreeSet::from([(0, site), (1, site)])
                );
            },
            JointProbeOutcome::Distinct { event }
            | JointProbeOutcome::NeedsConstruction { event } => {
                assert!(!common);
                assert_eq!(event, 7);
            },
        }
        let PairSupportAttempt::Admitted(support) = drawing.support(&[]).unwrap() else {
            panic!("point probes cannot change the two original rectangles' occupied sides");
        };
        assert!(!support.has_overlap());
    }

    #[test]
    fn nearby_observations_without_construction_facts_stay_unresolved() {
        let mut inputs = rectangle(PairSide::Carrier, [0.0, 1.0]);
        inputs.extend(rectangle(PairSide::Foreign, [1.0, 2.0]));
        for (port, x) in [1.0_f64, 1.0_f64.next_up(), 1.0_f64.next_up().next_up()]
            .into_iter()
            .enumerate()
        {
            inputs.push(
                JointProbe::observed(0, port, PairSide::Foreign, Point::new_raw_xy(x, 0.5)).input,
            );
        }
        let JointBuild::Drawing(drawing) =
            JointDrawing::build(TopologyDomain::Cartesian, inputs).unwrap()
        else {
            panic!("finite Cartesian ports need no angular subdivision");
        };
        assert!(matches!(drawing.probe_outcomes().as_slice(), [
            JointProbeOutcome::NeedsConstruction { event: 0 }
        ]));
    }

    #[rstest::rstest]
    #[case::cartesian_common(TopologyDomain::Cartesian, 0.0, true)]
    #[case::cartesian_distinct(TopologyDomain::Cartesian, 0.25, false)]
    #[case::chart_common(TopologyDomain::Chart(GeographicFrame::crs84()), 0.0, true)]
    #[case::chart_distinct(TopologyDomain::Chart(GeographicFrame::crs84()), 0.25, false)]
    #[case::spherical_common(TopologyDomain::Spherical(GeographicFrame::crs84()), 0.0, true)]
    #[case::spherical_distinct(TopologyDomain::Spherical(GeographicFrame::crs84()), 0.25, false)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn routing_bracket_site_intersection_is_not_a_common_assignment(
        #[case] domain: TopologyDomain,
        #[case] latitude: f64,
        #[case] common: bool,
    ) {
        let mut inputs = rectangle(PairSide::Carrier, [0.0, 1.0]);
        inputs.extend(rectangle(PairSide::Foreign, [1.0, 2.0]));
        inputs.extend([
            JointProbe::exact(0, 0, PairSide::Carrier, [
                ExactRational::one(),
                ExactRational::zero(),
            ])
            .input,
            JointProbe::observed_interval(0, 1, PairSide::Foreign, [
                Point::new_raw_xy(0.5, latitude),
                Point::new_raw_xy(1.5, latitude),
            ])
            .input,
        ]);
        let JointBuild::Drawing(drawing) = JointDrawing::build(domain, inputs).unwrap() else {
            panic!("short routed neighborhoods need no source subdivision");
        };
        let outcomes = drawing.probe_outcomes();
        assert_eq!(outcomes.len(), 1);
        let images = drawing.probe_images();
        let pin = images.iter().find(|image| image.port == 0).unwrap().site;
        assert_eq!(
            images
                .iter()
                .any(|image| image.port == 1 && image.site == pin),
            common
        );
        assert!(matches!(
            outcomes[0],
            JointProbeOutcome::NeedsConstruction { event: 0 }
        ));
        let PairSupportAttempt::Admitted(support) = drawing.support(&[]).unwrap() else {
            panic!("routing probes have no occupied-side or guard-state authority");
        };
        assert!(!support.has_overlap());
    }

    #[test]
    fn overlapping_routing_port_chain_still_requires_one_site_in_every_port() {
        let mut inputs = rectangle(PairSide::Carrier, [0.0, 1.0]);
        inputs.extend(rectangle(PairSide::Foreign, [1.0, 2.0]));
        inputs.extend([
            JointProbe::observed(0, 0, PairSide::Carrier, Point::new_raw_xy(1.0, 0.0)).input,
            JointProbe::observed_interval(0, 1, PairSide::Foreign, [
                Point::new_raw_xy(0.5, 0.0),
                Point::new_raw_xy(1.5, 0.0),
            ])
            .input,
            JointProbe::observed_interval(0, 2, PairSide::Foreign, [
                Point::new_raw_xy(1.25, 0.0),
                Point::new_raw_xy(1.75, 0.0),
            ])
            .input,
        ]);
        let JointBuild::Drawing(drawing) =
            JointDrawing::build(TopologyDomain::Cartesian, inputs).unwrap()
        else {
            panic!("finite Cartesian routing neighborhoods need no subdivision");
        };
        assert!(matches!(drawing.probe_outcomes().as_slice(), [
            JointProbeOutcome::NeedsConstruction { event: 0 }
        ]));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn angular_probe_uses_selected_observation_and_retains_sampler_clock() {
        use std::sync::Arc;

        use super::super::input::{CapturedCoverage, CoverageBatch};
        use super::super::projection::{ObservedLocation, OriginalCurveSample};
        use crate::crs::frame::{Frame, crs_arc_static};
        use crate::geometry::space::{GeometryModel, Space};
        use crate::geometry::storage::{ArrayRows, GeometryArrayStorage, StorageLayout};

        let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let space = Space::new(frame, GeometryModel::Spherical).unwrap();
        let rows = ArrayRows::admit(
            Arc::new(GeometryArrayStorage::Mixed(vec![
                crate::io::parse_wkt("POLYGON((0 0,2 0,1 1,0 0))").unwrap(),
            ])),
            None,
            StorageLayout::LogicalRows,
        )
        .unwrap()
        .with_directed_regions();
        let captured = CapturedCoverage::capture(
            vec![CoverageBatch {
                rows,
                space: space.clone(),
            }],
            space,
        )
        .unwrap();
        let selected = OriginalCurveSample {
            parameter: SourceSampleParameter::numerical(ExactRational::from_f64(0.375)),
            point: Point::new_raw_xy(20.0, 10.0),
        };
        let probe = JointProbe::from_location(
            23,
            4,
            71,
            LocatedSource::Observed(ObservedLocation {
                selected: selected.clone(),
                bracket: [Point::new_raw_xy(0.0, 0.0), Point::new_raw_xy(180.0, 0.0)],
            }),
        );
        let JointBuild::Drawing(drawing) =
            JointDrawing::from_projection(&CarrierCuts::new(&captured.groups[0]), &[], &[], vec![
                probe,
            ])
            .unwrap()
        else {
            panic!(
                "a routing bracket is not an angular proxy: its selected observation is a point"
            );
        };
        let (input, binding) = drawing
            .bindings
            .iter()
            .enumerate()
            .find(|(_, binding)| {
                matches!(binding.origin, IntervalOrigin::Probe {
                    event: 23,
                    port: 4,
                    ..
                })
            })
            .unwrap();
        let IntervalOrigin::Probe {
            foreign: Some(ForeignInput::Curve(chord)),
            sampled: Some(parameter),
            ..
        } = &binding.origin
        else {
            panic!("the original foreign sampler and its selected clock must survive construction");
        };
        assert_eq!(*chord, 71);
        assert!(*parameter == selected.parameter);
        let NativeDrawing::Spherical(native) = &drawing.native else {
            unreachable!()
        };
        let uses = (0..native.node_count())
            .flat_map(|node| {
                native
                    .site_uses(node as u32)
                    .iter()
                    .filter_map(move |use_| {
                        (use_.input as usize == input).then_some((node, use_.endpoints))
                    })
            })
            .collect::<Vec<_>>();
        assert_eq!(uses.len(), 1);
        assert_eq!(uses[0].1, [true, true]);
        let point = native.point(uses[0].0 as u32);
        assert!((point.x - selected.point.x).abs() < 1e-10);
        assert!((point.y - selected.point.y).abs() < 1e-10);
    }

    #[test]
    fn antipodal_foreign_proxy_requests_its_original_sampler() {
        // These are mapped proxy endpoints, not an admitted antipodal original arc.
        let input = JointInput {
            geometry: JointGeometry::Observed([
                Point::new_raw_xy(0.0, 0.0),
                Point::new_raw_xy(180.0, 0.0),
            ]),
            binding: JointBinding {
                origin: IntervalOrigin::Foreign { chord: 71 },
                sides: IntervalSide {
                    side: PairSide::Foreign,
                    inside: [false; 2],
                },
            },
        };
        let JointBuild::Refine(requests) =
            JointDrawing::build(TopologyDomain::Spherical(GeographicFrame::crs84()), vec![
                input,
            ])
            .unwrap()
        else {
            panic!("an encoded antipodal proxy needs a source sample")
        };
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].foreign_chord(), Some(71));
        assert!(matches!(requests[0].origin, IntervalOrigin::Foreign {
            chord: 71
        }));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn long_native_proxy_keeps_its_partial_carrier_interval_without_refinement() {
        let parameters = [ExactRational::from_f64(0.25), ExactRational::from_f64(0.75)];
        let JointBuild::Drawing(drawing) =
            JointDrawing::build(TopologyDomain::Spherical(GeographicFrame::crs84()), vec![
                JointInput {
                    geometry: JointGeometry::Observed([
                        Point::new_raw_xy(0.0, 0.0),
                        Point::new_raw_xy(179.0, 0.0),
                    ]),
                    binding: JointBinding {
                        origin: IntervalOrigin::Carrier {
                            span: 7,
                            parameters: parameters.clone(),
                        },
                        sides: IntervalSide {
                            side: PairSide::Carrier,
                            inside: [true, false],
                        },
                    },
                },
            ])
            .unwrap()
        else {
            panic!("a defined long minor arc does not need a source sample")
        };
        let IntervalOrigin::Carrier {
            span,
            parameters: retained,
        } = &drawing.bindings[0].origin
        else {
            panic!("the native proxy must retain its carrier binding");
        };
        assert_eq!(*span, 7);
        assert_eq!(*retained, parameters);
        let NativeDrawing::Spherical(native) = &drawing.native else {
            unreachable!()
        };
        assert!(
            (0..native.span_count())
                .any(|span| native.span_uses(span).any(|(input, _)| input == 0))
        );
    }
}
