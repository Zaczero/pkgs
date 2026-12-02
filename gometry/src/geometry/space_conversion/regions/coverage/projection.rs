//! Direct actual group projections before joint relationship construction.
//!
//! The original group is borrowed through its existing region owner. The held
//! operation prepares geometry only; no emitted Shape, new original inventory or
//! field aggregation becomes comparison authority. Chords nominate contacts and
//! retain their original samplers; they do not establish cross-group validity.

use std::marker::PhantomData;
use std::sync::Arc;

use super::super::sampling::SourceSiteSampler as _;
use super::super::source_location::SourceSampleParameter;
use super::super::source_preparation::SourcePreparation as _;
use super::super::{
    PreparedRegion, RefinementProgress, RegionPlan, RegionProposal, RegionSource, SourceView,
    SpanSampling, TargetAdmission, mapped_spans, refine_proposal,
};
use super::input::CoverageGroup;
use super::position::{ProjectionImage, ProjectionPosition};
use crate::crs::{GeodesicMetric, RuntimeState, SpaceCoordinateRequest, TransformOptions};
use crate::error::Result;
use crate::geometry::embedding_completion::mapped::MappedGeographicReference;
use crate::geometry::generated_budget::ExpansionBudget;
use crate::geometry::graph::{ArealLayout, CellTopology, FaceDual, SelectedLayout, forward_dart};
use crate::geometry::ordinates::{RootCatalog as _, RootId, RootSourceData};
use crate::geometry::segments::interpolation::interpolate_rational_segment;
use crate::geometry::segments::projection::project_rational_segment;
use crate::geometry::space::Space;
use crate::geometry::space_conversion::cartesian::{
    CartesianConstructionConstraint, WorldPosition,
};
use crate::geometry::space_conversion::{RequestedImage, SpaceShapeTransform};
use crate::geometry::topology::MappedSampleRequest;
use crate::geometry::{
    CoordinateAxes, ExactRational, MappedCurveSample, OriginalSource, Point, SourceArcContext,
    SourceCurve, TopologyDomain,
};

mod sites;
pub(super) use sites::{ComparisonSite, sites};

/// Supplied native geometry, retaining identity lineage separately from observations.
#[derive(Clone)]
pub(super) enum NativeInputGeometry {
    /// Exact original Cartesian geometry or prescribed exact native ports.
    Exact([[ExactRational; 2]; 2]),
    /// Complete actual affine target geometry before absolute narrowing.
    Conditioned {
        /// Actual exact source endpoints, including constructed restriction cuts.
        source: [[ExactRational; 2]; 2],
        exact: [[ExactRational; 2]; 2],
    },
    /// Actual rational Cartesian samples of a nonlinear operation.
    ///
    /// These are chord inputs, not a complete-curve or zero-conversion-error
    /// claim. Finite scalar witnesses are optional nominations only.
    RationalObserved([WorldPosition; 2]),
    /// Actual operation observations without a zero-conversion-error claim.
    Observed([Point; 2]),
}

impl NativeInputGeometry {
    /// Actual supplied coordinates; observations are not promoted to exact lineage.
    pub(super) fn rational_points(&self) -> [[ExactRational; 2]; 2] {
        match self {
            Self::Exact(points) | Self::Conditioned { exact: points, .. } => points.clone(),
            Self::RationalObserved(points) => points
                .each_ref()
                .map(ProjectionPosition::rational_coordinates),
            Self::Observed(points) => {
                points.map(|point| [point.x, point.y].map(ExactRational::from_f64))
            },
        }
    }
}

/// One temporary chord bound to the prepared original sampler.
pub(super) struct ComparisonChord {
    /// Span in this prepared view; it is not an original catalog/root index.
    pub(super) span: usize,
    /// Owning original/native sampler, including source-free computational guards.
    pub(super) sampling: SpanSampling,
    /// Whether this current span represents any unchanged original carrier.
    pub(super) original_carrier: bool,
    /// Sampler fractions in chord traversal order, never field certificates.
    pub(super) parameters: [SourceSampleParameter; 2],
    /// Actual port identity shared by adjacent uses in this SAME image.
    /// These indices retire with the image and never become original addresses.
    pub(super) ports: [usize; 2],
    /// Actual observations or preserved exact identity geometry for construction.
    pub(super) geometry: NativeInputGeometry,
    /// Target selected-area labels and any genuinely admitted native-side map.
    pub(super) sides: ComparisonSides,
}

/// A curve-only bank supplies incidence, never a fabricated two-dimensional side.
#[derive(Clone, Copy)]
pub(super) enum ComparisonSides {
    /// Current selected support has no areal cells; no native side transport exists.
    CurveOnly,
    /// Target-native union labels under this actual admitted two-dimensional map.
    Oriented {
        /// Occupied open faces on the chord's target-native left and right.
        inside: [bool; 2],
        /// Admitted target-native orientation relative to the current source.
        reverse_source_sides: bool,
    },
}

impl ComparisonSides {
    /// Target selected-area occupancy, independently of curve/site support.
    ///
    /// Curve-only support occupies neither adjacent open target face. This says
    /// nothing about which native original face lies on either target side.
    pub(super) const fn inside(self) -> [bool; 2] {
        match self {
            Self::CurveOnly => [false; 2],
            Self::Oriented { inside, .. } => inside,
        }
    }

    /// Transport original side germs only with an actual native-side admission.
    ///
    /// Point hosts have no left/right ordering and remain usable for either bank.
    pub(super) fn original_hosts(
        self,
        faces: &super::interfaces::OriginalHostFaces,
    ) -> Option<super::interfaces::OriginalHostFaces> {
        use super::interfaces::OriginalHostFaces;
        match (self, faces) {
            (_, OriginalHostFaces::Point(_)) => Some(faces.clone()),
            (Self::CurveOnly, OriginalHostFaces::Sides(_)) => None,
            (
                Self::Oriented {
                    reverse_source_sides,
                    ..
                },
                OriginalHostFaces::Sides(faces),
            ) => {
                let mut faces = *faces;
                if reverse_source_sides {
                    faces.reverse();
                }
                Some(OriginalHostFaces::Sides(faces))
            },
        }
    }
}

impl ComparisonChord {
    /// Whether this chord has original geometry obligations beyond the drawing.
    pub(super) const fn has_original_geometry(&self) -> bool {
        self.original_carrier && !matches!(self.sampling, SpanSampling::Guard)
    }

    /// Station this source interval without rounding its original sampler limits.
    ///
    /// Only its actual outer events keep their recipe. Interpolated stations
    /// remain numerical, including values with the same scalar spelling.
    fn station(&self, fraction: f64) -> Result<SourceSampleParameter> {
        let [first, last] = &self.parameters;
        first.between(last, fraction)
    }

    /// Find the first endpoint port whose full sampler recipe matches.
    fn port_for_parameter(&self, recipe: &SourceSampleParameter) -> Option<usize> {
        self.parameters
            .iter()
            .zip(self.ports)
            .find_map(|(parameter, port)| (parameter == recipe).then_some(port))
    }

    /// Finite nomination hints; the joint noder consumes `geometry` itself.
    pub(super) fn native_points(&self) -> Option<[Point; 2]> {
        match &self.geometry {
            NativeInputGeometry::Exact(points)
            | NativeInputGeometry::Conditioned { exact: points, .. } => {
                let hint = |point: &[ExactRational; 2]| {
                    Some(Point::new_raw_xy(
                        point[0].round().ok()?,
                        point[1].round().ok()?,
                    ))
                };
                Some([hint(&points[0])?, hint(&points[1])?])
            },
            NativeInputGeometry::RationalObserved(points) => {
                let [a, b] = points.each_ref().map(ProjectionPosition::native_hint);
                a.zip(b).map(Into::into)
            },
            NativeInputGeometry::Observed(observed) => Some(*observed),
        }
    }

    /// Actual supplied geometry in the comparison's declared world frame.
    pub(super) fn rational_points(&self) -> [[ExactRational; 2]; 2] {
        self.geometry.rational_points()
    }
}

/// Source-linked proposal and its logical/coordinate refinement progress.
///
/// Neither a lack of progress nor a resolved grid nomination is whole-source
/// admission. Preserve unresolved interval reports for the owning controller.
pub(super) struct ProjectionCorrection<'pass, 'request, Position: ProjectionPosition = Point> {
    pub(super) prepared: ProjectionImage<'pass, 'request, Position>,
    pub(super) progress: RefinementProgress,
}

/// Bounded original-sampler location, or detected source-order disagreement.
#[expect(
    clippy::large_enum_variant,
    reason = "the caller consumes one temporary search result; boxing would allocate on each located contact"
)]
pub(super) enum SourceLocationAttempt {
    /// A generated location on the named original interval. Its parameter stays
    /// unqualified for fields, including a value rounded to zero or one.
    Located(LocatedSource),
    /// The sampled image does not progress monotonically on this proxy interval.
    /// Return the actual observation to source refinement before accepting a
    /// relationship; it is not an unsupported-map classification.
    Refine([ExactRational; 2]),
}

/// Original geometric location, independent of field inverse qualification.
#[expect(
    clippy::large_enum_variant,
    reason = "the original observation and two routing positions move into the joint input without a per-contact allocation"
)]
pub(super) enum LocatedSource {
    /// The admitted Cartesian coordinate identity preserves original rational
    /// geometry. A scalar coordinate observation must not replace this point.
    /// The parameter still supplies no literal endpoint or field preference.
    CartesianIdentity {
        parameter: ExactRational,
        recipe: SourceSampleParameter,
        point: [ExactRational; 2],
    },
    /// A complete affine relation retains distinct source and target frames.
    /// The generated root parameter grants no field or stored-endpoint credit.
    CartesianAffine {
        parameter: ExactRational,
        recipe: SourceSampleParameter,
        source: [ExactRational; 2],
        target: [ExactRational; 2],
    },
    /// Actual held-operation observations bounding the numerical location.
    Observed(ObservedLocation),
    /// Actual rational Cartesian observations, without a field inverse claim.
    CartesianObserved {
        source: [ExactRational; 2],
        location: ObservedLocation<WorldPosition>,
    },
}

/// A chosen unqualified sampler position and its source-linked routing interval.
///
/// A numerical inverse may stop between adjacent source parameters even when
/// no scalar observation equals the geometric contact. The two actual samples
/// retain that interval for native construction instead of inventing equality.
/// This sampled bracket is not a complete curve-image enclosure.
pub(super) struct ObservedLocation<Position = Point> {
    pub(super) selected: OriginalCurveSample<Position>,
    /// Actual routing images in sampler order; only the selected sample lends a source station.
    pub(super) bracket: [Position; 2],
}

/// One actual observation with its exact, independently typed source station.
#[derive(Clone)]
pub(super) struct OriginalCurveSample<Position> {
    pub(super) parameter: SourceSampleParameter,
    pub(super) point: Position,
}

impl<Position> ObservedLocation<Position> {
    /// End a numerical search while retaining original parameters, not its local
    /// binary64 search coordinates.
    fn from_relative(
        chord: &ComparisonChord,
        selected: MappedCurveSample<Position>,
        bounds: [MappedCurveSample<Position>; 2],
    ) -> Result<Self> {
        Ok(Self {
            selected: OriginalCurveSample {
                parameter: chord.station(selected.parameter)?,
                point: selected.point,
            },
            bracket: bounds.map(|sample| sample.point),
        })
    }
}

impl LocatedSource {
    /// Exact current sampler recipe, retaining genuine Event identity.
    pub(super) const fn source_recipe(&self) -> &SourceSampleParameter {
        match self {
            Self::Observed(location) => &location.selected.parameter,
            Self::CartesianObserved { location, .. } => &location.selected.parameter,
            Self::CartesianIdentity { recipe, .. } | Self::CartesianAffine { recipe, .. } => recipe,
        }
    }

    /// Generated sampler parameter, retaining exact geometry independently of
    /// field inverse accuracy or literal endpoint preference.
    pub(super) fn parameter(&self) -> ExactRational {
        match self {
            Self::CartesianIdentity { parameter, .. } | Self::CartesianAffine { parameter, .. } => {
                parameter.clone()
            },
            Self::Observed(location) => location.selected.parameter.parameter().clone(),
            Self::CartesianObserved { location, .. } => {
                location.selected.parameter.parameter().clone()
            },
        }
    }
}

/// An original root location independent of temporary comparison intervals.
///
/// These generated geometric hints carry no literal endpoint preference,
/// parameter certificate or field multiplicity. Final recipient-scoped original
/// source resolution owns field eligibility and occurrence weights.
#[derive(Clone)]
pub(super) struct OriginalRootLocation {
    pub(super) root: RootId,
    /// Rational geometry where retained; otherwise the exact representation of
    /// an unqualified numerical estimate, not an accuracy certificate.
    pub(super) parameter: ExactRational,
}

/// Original root stations plus any verbatim selected span/node geometry intent.
///
/// Empty `originals` means the root stations are new proposals, not lossless
/// transport of another evaluation recipe. Current ports never survive here.
#[derive(Clone, Default)]
pub(super) struct OriginalPointLocations {
    pub(super) roots: Vec<OriginalRootLocation>,
    pub(super) originals: Vec<super::super::source_location::OriginalGeometryLocation>,
}

impl OriginalPointLocations {
    pub(super) fn original_locations(
        &self,
    ) -> impl Iterator<Item = super::super::source_location::OriginalGeometryLocation> + '_ {
        self.originals.iter().cloned().chain(
            self.roots
                .iter()
                .filter(|_| self.originals.is_empty())
                .map(
                    |point| super::super::source_location::OriginalGeometryLocation::Root {
                        root: point.root,
                        parameter: point.parameter.clone(),
                    },
                ),
        )
    }
}

/// An immutable original group and its exact direct comparison operation.
///
/// A successful preparation still needs joint noding, original-carrier feedback
/// and complete branch/interaction accounting before coverage can be declared.
pub(super) struct ComparisonProjection<'source, Position: ProjectionPosition = Point> {
    /// Immutable original authority bound to this operation's source endpoint.
    source: &'source CoverageGroup,
    /// Actual source-to-original-carrier operation on the joint runtime snapshot.
    pub(super) operation: SpaceShapeTransform,
    position: PhantomData<Position>,
}

impl<'source> ComparisonProjection<'source, Point> {
    /// Bind a direct native Chart/Spherical comparison operation.
    pub(super) fn new(
        source: &'source CoverageGroup,
        carrier: &Space,
        runtime: &Arc<RuntimeState>,
    ) -> Result<Self> {
        Self::bind(source, carrier, runtime)
    }
}

impl<'source> ComparisonProjection<'source, WorldPosition> {
    /// Bind actual Cartesian world coordinates before absolute scalar narrowing.
    pub(super) fn new_cartesian(
        source: &'source CoverageGroup,
        carrier: &Space,
        runtime: &Arc<RuntimeState>,
    ) -> Result<Self> {
        Self::bind(source, carrier, runtime)
    }
}

impl<'source, Position: ProjectionPosition> ComparisonProjection<'source, Position> {
    /// Bind the direct source-group to ORIGINAL-carrier Space operation.
    ///
    /// The caller decides which direction covers the interaction. No rendering
    /// middle or independently selected operation is introduced. The endpoints
    /// name different captured groups; the carrier's own geometry is borrowed
    /// directly instead of opening an identity coordinate request.
    fn bind(
        source: &'source CoverageGroup,
        carrier: &Space,
        runtime: &Arc<RuntimeState>,
    ) -> Result<Self> {
        let operation = SpaceShapeTransform::new_at(
            &source.space,
            carrier.clone(),
            TransformOptions::default(),
            None,
            false,
            Arc::clone(runtime),
        )?;
        if !source.geometry.is_empty() {
            // Rendering admission belongs to a different endpoint. This direct
            // comparison must independently admit a horizontal continuum map.
            operation.coordinates.admit_continuum()?;
        }
        Ok(Self {
            source,
            operation,
            position: PhantomData,
        })
    }

    /// Original group bound to this exact direct operation's source endpoint.
    pub(super) const fn original(&self) -> &'source CoverageGroup {
        self.source
    }

    /// The actual direct operation held jointly with the other original pairs.
    pub(super) const fn coordinates(&self) -> &crate::crs::SpaceCoordinateTransform {
        &self.operation.coordinates
    }

    /// Keep joint relationship construction inside the held request's final guard.
    ///
    /// The callback receives fresh owned source/image staging on every selector
    /// retry. It may return original-source relationships, but cannot return a
    /// native request borrow. All provisional effects must remain in that owned
    /// staging; a discarded return value cannot undo mutations elsewhere.
    /// Provisional images are discarded on readmission; actual work remains
    /// charged to the caller's cumulative query account.
    #[cfg(test)]
    pub(super) fn with_image<T>(
        &self,
        requested_image: &RequestedImage,
        work: &mut ExpansionBudget,
        mut run: impl FnMut(
            ProjectionImage<'_, '_, Position>,
            &SpaceCoordinateRequest<'_>,
            &mut ExpansionBudget,
        ) -> Result<T>,
    ) -> Result<T> {
        self.operation.coordinates.with_request(|coordinates| {
            coordinates.with_stable_selection(|| {
                self.with_held_image(coordinates, requested_image, work, &mut run)
            })
        })
    }

    /// Prepare this original group inside its actual already-held operation.
    ///
    /// The joint controller supplies this projection's request from the enclosing
    /// with_requests loan. It owns whole-set readmission and final reader guards;
    /// this function does not acquire another executor or roll back spent work.
    pub(super) fn with_held_image<T>(
        &self,
        coordinates: &SpaceCoordinateRequest<'_>,
        requested_image: &RequestedImage,
        work: &mut ExpansionBudget,
        mut run: impl FnMut(
            ProjectionImage<'_, '_, Position>,
            &SpaceCoordinateRequest<'_>,
            &mut ExpansionBudget,
        ) -> Result<T>,
    ) -> Result<T> {
        let native = self.source.source.clone();
        let domain = coordinates.source_domain();
        let metric = || self.operation.source_metric();
        let context = SourceArcContext::new(
            domain,
            (!matches!(domain, TopologyDomain::Cartesian)).then_some(&metric as &_),
        );
        let precision = self.operation.precision()?;
        let axes = self
            .source
            .source
            .catalog()
            .paths
            .iter()
            .fold(CoordinateAxes::XY, |axes, path| {
                axes.union(path.coordinates.axes())
            });
        // Original-global admission must not lose a field-only source piece
        // created by restriction. Use the grid eligibility owner for its XY;
        // the final grid still owns actual recipient field conversion.
        let field_demand = if axes.has_z() {
            super::super::field_interest::FieldDemand::GridEligibility
        } else {
            super::super::field_interest::FieldDemand::NodeAttributes
        };
        let selected = super::super::select_region_source(
            axes,
            native,
            coordinates,
            field_demand,
            &context,
            precision,
            requested_image,
            work,
        )?;
        let prepared =
            ProjectionImage::prepare(selected, &context, precision, requested_image, work)?;
        run(prepared, coordinates, work)
    }

    /// Refine original carriers implicated by new derived contacts.
    ///
    /// Curve request indices address `chords` in this same prepared image.
    /// Run inside `with_image` on its supplied coordinate request; errors and
    /// selection interruption propagate to that enclosing admission loop.
    /// No standalone target embedding or optional-quality base is required.
    /// Logical cut nominations can advance without changing mapped samples;
    /// rebuilding this drawing requires `geometry_changed()`. Original-intent
    /// enrollment has its own progress contract.
    pub(super) fn correct<'pass, 'request>(
        &self,
        prepared: ProjectionImage<'pass, 'request, Position>,
        requests: Vec<MappedSampleRequest<Position::Hint>>,
        work: &mut ExpansionBudget,
    ) -> Result<ProjectionCorrection<'pass, 'request, Position>> {
        if requests.is_empty() {
            // The source mapper interprets an empty topology-refinement request
            // as a whole-face fallback. Here an empty comparison nomination
            // means no source work, so do not ask it to refine every interval.
            return Ok(ProjectionCorrection {
                prepared,
                progress: RefinementProgress::default(),
            });
        }
        let metric = || self.operation.source_metric();
        let domain = self.operation.coordinates.source_domain();
        let context = SourceArcContext::new(
            domain,
            (!matches!(domain, TopologyDomain::Cartesian)).then_some(&metric as &_),
        );
        let ProjectionImage {
            region,
            preparation,
        } = prepared;
        let (region, progress) = refine_proposal(
            region,
            preparation.geometry(),
            &context,
            self.operation.precision()?,
            requests,
            work,
        )?;
        Ok(ProjectionCorrection {
            prepared: ProjectionImage {
                region,
                preparation,
            },
            progress,
        })
    }

    /// Materialize located original contacts on the same source image and setup.
    pub(super) fn materialize_originals<'pass, 'request>(
        &self,
        prepared: ProjectionImage<'pass, 'request, Position>,
        addresses: &[super::super::source_location::OriginalGeometryLocation],
        work: &mut ExpansionBudget,
    ) -> Result<(
        ProjectionImage<'pass, 'request, Position>,
        super::super::source_location::SourceCutAdmission,
    )> {
        let metric = || self.operation.source_metric();
        let domain = self.operation.coordinates.source_domain();
        let context = SourceArcContext::new(
            domain,
            (!matches!(domain, TopologyDomain::Cartesian)).then_some(&metric as &_),
        );
        prepared.insert_original_geometry(
            &self.original().source,
            addresses,
            &context,
            self.operation.precision()?,
            work,
        )
    }

    /// Check one jointly reconstructed assignment through the SAME source mapper.
    pub(super) fn check_construction<'pass, 'request>(
        &self,
        prepared: ProjectionImage<'pass, 'request, Position>,
        coordinates: std::collections::BTreeMap<usize, [ExactRational; 2]>,
        work: &mut ExpansionBudget,
    ) -> Result<(
        ProjectionImage<'pass, 'request, Position>,
        super::super::construction::ConstructionCheck,
    )> {
        let metric = || self.operation.source_metric();
        let domain = self.operation.coordinates.source_domain();
        let context = SourceArcContext::new(
            domain,
            (!matches!(domain, TopologyDomain::Cartesian)).then_some(&metric as &_),
        );
        Position::check_construction(
            prepared,
            &context,
            self.operation.precision()?,
            work,
            coordinates,
        )
    }
}

/// Evaluate a chosen original sampler fraction through this same held map.
///
/// `chord` belongs to `prepared`'s canonical interval sequence. Its span can
/// belong to an admitted source window, so it must resolve on that prepared
/// source owner rather than be cast to the original group's span namespace.
/// No field value or endpoint preference is evaluated here.
#[cfg(test)]
pub(super) fn sample<Position: ProjectionPosition>(
    prepared: &ProjectionImage<'_, '_, Position>,
    chord: &ComparisonChord,
    parameter: &SourceSampleParameter,
) -> Result<OriginalCurveSample<Position>> {
    let first = chord.parameters[0].parameter();
    let last = chord.parameters[1].parameter();
    let (lower, upper) = if first.try_cmp(last)?.is_le() {
        (first, last)
    } else {
        (last, first)
    };
    debug_assert!(
        parameter.parameter().try_cmp(lower)?.is_ge()
            && parameter.parameter().try_cmp(upper)?.is_le()
    );
    let point = match &prepared.region {
        PreparedRegion::Sites(_) => {
            unreachable!("a zero-dimensional proposal has no comparison chords")
        },
        PreparedRegion::Planar(plan) => sample_parameter(plan, prepared, chord, parameter)?,
        PreparedRegion::PlanarView(plan) => sample_parameter(plan, prepared, chord, parameter)?,
        PreparedRegion::PlanarWindow(plan) => sample_parameter(plan, prepared, chord, parameter)?,
        PreparedRegion::ChartWindow(plan) => sample_parameter(plan, prepared, chord, parameter)?,
        PreparedRegion::SphericalWindow(plan) => {
            sample_parameter(plan, prepared, chord, parameter)?
        },
        PreparedRegion::PlanarQuotient(plan) => sample_parameter(plan, prepared, chord, parameter)?,
        PreparedRegion::Chart(plan) => sample_parameter(plan, prepared, chord, parameter)?,
        PreparedRegion::ChartCut(plan) => sample_parameter(plan, prepared, chord, parameter)?,
        PreparedRegion::Spherical(plan) => sample_parameter(plan, prepared, chord, parameter)?,
        PreparedRegion::SphericalAtlas(plan) => sample_parameter(plan, prepared, chord, parameter)?,
    };
    Ok(OriginalCurveSample {
        parameter: parameter.clone(),
        point,
    })
}

/// Locate a target-native hint only within its named original interval.
///
/// Proxy projection seeds a bounded source-parameter search; it does not
/// define the original parameter. Each observation uses `sample` on the held
/// operation. This also handles nonlinear progress along an unchanged chord,
/// where geometric refinement correctly inserts no new target vertex.
///
/// The result is a working numerical inverse, not a contact, field-parameter
/// or coordinate-operation accuracy certificate. The joint native drawing
/// still decides whether all incident source observations share one site.
pub(super) fn locate<Position: ProjectionPosition>(
    prepared: &ProjectionImage<'_, '_, Position>,
    coordinates: &SpaceCoordinateRequest<'_>,
    chord: &ComparisonChord,
    near: &[ExactRational; 2],
) -> Result<SourceLocationAttempt> {
    match &prepared.region {
        PreparedRegion::Sites(_) => {
            unreachable!("a zero-dimensional proposal has no comparison chords")
        },
        PreparedRegion::Planar(plan) => {
            Position::locate_source(plan, prepared, coordinates, chord, near)
        },
        PreparedRegion::PlanarView(plan) => {
            Position::locate_source(plan, prepared, coordinates, chord, near)
        },
        PreparedRegion::PlanarWindow(plan) => {
            Position::locate_source(plan, prepared, coordinates, chord, near)
        },
        PreparedRegion::ChartWindow(plan) => {
            Position::locate_source(plan, prepared, coordinates, chord, near)
        },
        PreparedRegion::SphericalWindow(plan) => {
            Position::locate_source(plan, prepared, coordinates, chord, near)
        },
        PreparedRegion::PlanarQuotient(plan) => {
            Position::locate_source(plan, prepared, coordinates, chord, near)
        },
        PreparedRegion::Chart(plan) => {
            Position::locate_source(plan, prepared, coordinates, chord, near)
        },
        PreparedRegion::ChartCut(plan) => {
            Position::locate_source(plan, prepared, coordinates, chord, near)
        },
        PreparedRegion::Spherical(plan) => {
            Position::locate_source(plan, prepared, coordinates, chord, near)
        },
        PreparedRegion::SphericalAtlas(plan) => {
            Position::locate_source(plan, prepared, coordinates, chord, near)
        },
    }
}

/// Preserve the actual endpoint recipe only when the geometric fraction names
/// that endpoint. Equal scalar labels alone do not identify an Event.
fn exact_station_recipe(
    chord: &ComparisonChord,
    fraction: &ExactRational,
    parameter: &ExactRational,
) -> SourceSampleParameter {
    if fraction.is_zero() {
        chord.parameters[0].clone()
    } else if fraction.is_one() {
        chord.parameters[1].clone()
    } else {
        SourceSampleParameter::numerical(parameter.clone())
    }
}

#[expect(
    clippy::float_cmp,
    reason = "binary64 station equality and adjacent parameter endpoints define numerical search progress"
)]
pub(super) fn locate_native<C: RegionSource>(
    plan: &RegionPlan<C>,
    coordinates: &SpaceCoordinateRequest<'_>,
    chord: &ComparisonChord,
    near: &[ExactRational; 2],
) -> Result<SourceLocationAttempt> {
    let original = OriginalSampler::new(plan, chord);
    if let NativeInputGeometry::Conditioned { source, exact, .. } = &chord.geometry
        && !matches!(chord.sampling, SpanSampling::Guard)
    {
        // An affine image preserves geometric segment fractions, including
        // fractions invisible in the operation's absolute binary64 observation.
        // The relation came from this same held request, not an inferred inverse.
        let fraction = project_rational_segment(exact, near)?;
        let source = interpolate_rational_segment(source, &fraction)?;
        let parameter = cartesian_sampler_parameter(plan, chord, &source)?;
        let recipe = exact_station_recipe(chord, &fraction, &parameter);
        let target = interpolate_rational_segment(exact, &fraction)?;
        coordinates.map_sample_xy(Point::new_raw_xy(source[0].round()?, source[1].round()?))?;
        return Ok(SourceLocationAttempt::Located(
            LocatedSource::CartesianAffine {
                parameter,
                recipe,
                source,
                target,
            },
        ));
    }
    // A coordinate identity on a Cartesian current sampler has an exact geometric
    // inverse. Searching its rounded absolute observations would instead locate
    // an arbitrary end of a binary64 plateau and lose the original fraction.
    if coordinates.is_coordinate_identity()
        && matches!(coordinates.source_domain(), TopologyDomain::Cartesian)
        && matches!(coordinates.target_domain(), TopologyDomain::Cartesian)
        && !matches!(chord.sampling, SpanSampling::Guard)
    {
        let NativeInputGeometry::Exact(source) = &chord.geometry else {
            unreachable!("Cartesian identity chords retain their exact source endpoints");
        };
        let fraction = project_rational_segment(source, near)?;
        let point = interpolate_rational_segment(source, &fraction)?;
        let parameter = cartesian_sampler_parameter(plan, chord, &point)?;
        let recipe = exact_station_recipe(chord, &fraction, &parameter);
        // Execute native admission on the nearest coordinate spelling, while
        // retaining the identity's geometric image for joint construction.
        coordinates.map_sample_xy(Point::new_raw_xy(point[0].round()?, point[1].round()?))?;
        return Ok(SourceLocationAttempt::Located(
            LocatedSource::CartesianIdentity {
                parameter,
                recipe,
                point,
            },
        ));
    }
    let points = chord
        .native_points()
        .expect("native comparison points are finite");
    let target = SourceCurve::<GeodesicMetric>::new(
        points,
        SourceArcContext::new(coordinates.target_domain(), None),
    )?;
    let goal = if matches!(coordinates.target_domain(), TopologyDomain::Cartesian) {
        let segment = points.map(|point| {
            [
                ExactRational::from_f64(point.x),
                ExactRational::from_f64(point.y),
            ]
        });
        project_rational_segment(&segment, near)?.round()?
    } else {
        target.projection_parameter(Point::new_raw_xy(near[0].round()?, near[1].round()?))?
    };
    let anchor = target.sample_xy(goal)?;
    let map = |point| -> Result<Point> {
        let point = coordinates.map_sample_xy(point)?;
        if let TopologyDomain::Chart(frame) = coordinates.target_domain() {
            // The same physical observation keeps this admitted interval's
            // continuous bank; a canonical seam jump is not a long probe chord.
            let x = frame
                .longitude()
                .nearest_longitude_alias(anchor.x, point.x)
                .map_err(|error| crate::geometry::GeometryErrorKind::message(error.to_string()))?;
            Ok(point.with_xy_raw(x, point.y))
        } else {
            Ok(point)
        }
    };
    let mut bracket = [
        (
            MappedCurveSample {
                parameter: 0.0,
                point: points[0],
            },
            0.0,
        ),
        (
            MappedCurveSample {
                parameter: 1.0,
                point: points[1],
            },
            1.0,
        ),
    ];
    let mut parameter = goal.clamp(0.0, 1.0);
    if goal == 0.0 || goal == 1.0 {
        let selected = if goal == 0.0 {
            bracket[0].0
        } else {
            bracket[1].0
        };
        return Ok(SourceLocationAttempt::Located(LocatedSource::Observed(
            ObservedLocation::from_relative(chord, selected, [selected; 2])?,
        )));
    }
    loop {
        for (sample, _) in &bracket {
            if parameter == sample.parameter {
                let [(a, first), (b, last)] = bracket;
                let closest = if (first - goal).abs() <= (last - goal).abs() {
                    a
                } else {
                    b
                };
                return Ok(SourceLocationAttempt::Located(LocatedSource::Observed(
                    ObservedLocation::from_relative(chord, closest, [a, b])?,
                )));
            }
        }
        let sample = MappedCurveSample {
            parameter,
            point: map(original.sample(chord, parameter)?)?,
        };
        let station = target.projection_parameter(sample.point)?;
        if station == goal {
            let parameters = [
                sample.parameter.next_down().max(0.0),
                sample.parameter.next_up().min(1.0),
            ];
            let observe = |parameter| -> Result<MappedCurveSample> {
                Ok(if parameter == sample.parameter {
                    sample
                } else {
                    MappedCurveSample {
                        parameter,
                        point: map(original.sample(chord, parameter)?)?,
                    }
                })
            };
            let [a, b] = parameters.map(observe);
            return Ok(SourceLocationAttempt::Located(LocatedSource::Observed(
                ObservedLocation::from_relative(chord, sample, [a?, b?])?,
            )));
        }
        if station < bracket[0].1 || station > bracket[1].1 {
            return Ok(SourceLocationAttempt::Refine([
                ExactRational::from_f64(sample.point.x),
                ExactRational::from_f64(sample.point.y),
            ]));
        }
        let [low, high] = &mut bracket;
        if station < goal {
            *low = (sample, station);
        } else {
            *high = (sample, station);
        }
        parameter = bracket[0].0.parameter.midpoint(bracket[1].0.parameter);
    }
}

/// Locate exact Cartesian source geometry in this chord's actual sampler clock.
fn cartesian_sampler_parameter<C: RegionSource, Position>(
    plan: &RegionPlan<C, RegionProposal, Position>,
    chord: &ComparisonChord,
    source: &[ExactRational; 2],
) -> Result<ExactRational> {
    let dart = u32::try_from(chord.span)
        .expect("admitted source span")
        .wrapping_mul(2);
    if let SpanSampling::Original(root) = chord.sampling
        && let Some(RootSourceData::PlanarEdge(points)) =
            plan.assignment.complex.source_catalog().source_root(root)
    {
        return project_rational_segment(
            &points.map(|point| {
                [
                    ExactRational::from_f64(point.x),
                    ExactRational::from_f64(point.y),
                ]
            }),
            source,
        );
    }
    plan.assignment.complex.project_native_exact(dart, source)
}

/// Bound an original sampler inverse without narrowing rational world samples.
#[expect(
    clippy::float_cmp,
    reason = "adjacent native sampler parameters define search progress, not target coincidence"
)]
pub(super) fn locate_cartesian<C: RegionSource>(
    plan: &RegionPlan<C, RegionProposal, WorldPosition>,
    image: &ProjectionImage<'_, '_, WorldPosition>,
    _coordinates: &SpaceCoordinateRequest<'_>,
    chord: &ComparisonChord,
    near: &[ExactRational; 2],
) -> Result<SourceLocationAttempt> {
    let original = OriginalSampler::new(plan, chord);
    let located = |selected: MappedCurveSample<WorldPosition>,
                   bounds: [MappedCurveSample<WorldPosition>; 2]|
     -> Result<SourceLocationAttempt> {
        let location = ObservedLocation::from_relative(chord, selected, bounds)?;
        let source = original.sample_exact(&location.selected.parameter)?;
        Ok(SourceLocationAttempt::Located(
            LocatedSource::CartesianObserved { source, location },
        ))
    };
    if let NativeInputGeometry::Exact(source) = &chord.geometry {
        let fraction = project_rational_segment(source, near)?;
        let point = interpolate_rational_segment(source, &fraction)?;
        let parameter = cartesian_sampler_parameter(plan, chord, &point)?;
        let station = exact_station_recipe(chord, &fraction, &parameter);
        sample_parameter(plan, image, chord, &station)?;
        return Ok(SourceLocationAttempt::Located(
            LocatedSource::CartesianIdentity {
                parameter,
                recipe: station,
                point,
            },
        ));
    }
    if let NativeInputGeometry::Conditioned { source, exact, .. } = &chord.geometry {
        let fraction = project_rational_segment(exact, near)?;
        let source = interpolate_rational_segment(source, &fraction)?;
        let parameter = cartesian_sampler_parameter(plan, chord, &source)?;
        let target = interpolate_rational_segment(exact, &fraction)?;
        let station = exact_station_recipe(chord, &fraction, &parameter);
        sample_parameter(plan, image, chord, &station)?;
        return Ok(SourceLocationAttempt::Located(
            LocatedSource::CartesianAffine {
                parameter,
                recipe: station,
                source,
                target,
            },
        ));
    }
    let ends = chord.rational_points();
    let goal = project_rational_segment(&ends, near)?;
    let mut bracket = [
        (
            MappedCurveSample {
                parameter: 0.0,
                point: plan.assignment.image.point(chord.ports[0]).clone(),
            },
            ExactRational::zero(),
        ),
        (
            MappedCurveSample {
                parameter: 1.0,
                point: plan.assignment.image.point(chord.ports[1]).clone(),
            },
            ExactRational::one(),
        ),
    ];
    // Reuse an already evaluated source station when its admitted construction
    // cell contains the nomination. This proposes a source location only; the
    // complete all-use drawing still owns whether it can become a common site.
    // In particular, a positional allowance or missing model cannot stop search.
    for (sample, _) in &bracket {
        let mut constraints = sample.point.construction_constraints().collect::<Vec<_>>();
        constraints.push(CartesianConstructionConstraint::Pinned(near));
        if matches!(
            super::realization::common_position(&constraints)?,
            super::realization::CommonPosition::Nomination(_),
        ) {
            return located(sample.clone(), [sample.clone(), sample.clone()]);
        }
    }
    if goal.is_zero() || goal.is_one() {
        let [(first, _), (last, _)] = &bracket;
        let selected = if goal.is_one() { last } else { first }.clone();
        return located(selected.clone(), [selected.clone(), selected]);
    }
    let mut parameter = goal.round()?.clamp(0.0, 1.0);
    let observe = |parameter| -> Result<MappedCurveSample<WorldPosition>> {
        let station = chord.station(parameter)?;
        Ok(MappedCurveSample {
            parameter,
            point: sample_parameter(plan, image, chord, &station)?,
        })
    };
    loop {
        if bracket
            .iter()
            .any(|(sample, _)| sample.parameter == parameter)
        {
            let [(a, first), (b, last)] = bracket;
            let square = |value: &ExactRational| -> Result<ExactRational> {
                let value = value.try_subtract(&goal)?;
                value.try_product(&value)
            };
            let selected = if square(&first)?.try_cmp(&square(&last)?)?.is_le() {
                a.clone()
            } else {
                b.clone()
            };
            return located(selected, [a, b]);
        }
        let sample = observe(parameter)?;
        let station = project_rational_segment(&ends, sample.point.world_coordinates())?;
        if station.try_cmp(&goal)?.is_eq() {
            let parameters = [parameter.next_down().max(0.0), parameter.next_up().min(1.0)];
            let observations = parameters.map(|parameter| {
                if parameter == sample.parameter {
                    Ok(sample.clone())
                } else {
                    observe(parameter)
                }
            });
            let [a, b] = observations;
            return located(sample, [a?, b?]);
        }
        if station.try_cmp(&bracket[0].1)?.is_lt() || station.try_cmp(&bracket[1].1)?.is_gt() {
            return Ok(SourceLocationAttempt::Refine(
                sample.point.world_coordinates().clone(),
            ));
        }
        if station.try_cmp(&goal)?.is_lt() {
            bracket[0] = (sample, station);
        } else {
            bracket[1] = (sample, station);
        }
        parameter = bracket[0].0.parameter.midpoint(bracket[1].0.parameter);
    }
}

/// Sample on the exact prepared source view, not a replay of the target chord.
fn sample_parameter<C: RegionSource, Position: ProjectionPosition>(
    plan: &RegionPlan<C, RegionProposal, Position>,
    image: &ProjectionImage<'_, '_, Position>,
    chord: &ComparisonChord,
    parameter: &SourceSampleParameter,
) -> Result<Position> {
    if let Some(port) = chord.port_for_parameter(parameter) {
        return Ok(plan.assignment.image.point(port).clone());
    }
    image.sample_parameter(
        &plan.assignment.complex,
        chord.span,
        chord.sampling,
        parameter,
    )
}

/// Operation-local preparation of one original curve on its admitted source view.
///
/// The existing source sampler owns geometry and source-use recipes. Native
/// guards have no original root or field authority.
struct OriginalSampler<'plan, C> {
    complex: &'plan SourceView<C>,
    dart: u32,
    sampling: SpanSampling,
}

impl<'plan, C: RegionSource> OriginalSampler<'plan, C> {
    fn new<Position>(
        plan: &'plan RegionPlan<C, RegionProposal, Position>,
        chord: &ComparisonChord,
    ) -> Self {
        let dart = u32::try_from(chord.span)
            .expect("admitted source span")
            .wrapping_mul(2);
        Self {
            complex: &plan.assignment.complex,
            dart,
            sampling: chord.sampling,
        }
    }

    fn sample(&self, chord: &ComparisonChord, fraction: f64) -> Result<Point> {
        let parameter = chord.station(fraction)?;
        self.complex
            .parameter_sampler((self.dart / 2) as usize, self.sampling, &parameter)
            .sample_xy()
    }

    fn sample_exact(&self, parameter: &SourceSampleParameter) -> Result<[ExactRational; 2]> {
        self.complex
            .parameter_sampler((self.dart / 2) as usize, self.sampling, parameter)
            .sample_exact_xy()
    }
}

/// Lift a prepared-view location to every eligible immutable original root.
///
/// Root IDs belong to the captured original catalog. Native-view fragment IDs
/// and comparison chords do not survive this operation. Repeated eligible uses
/// remain visible; the result is geometry lineage rather than field aggregation.
pub(super) fn original_locations<Position>(
    prepared: &PreparedRegion<RegionProposal, Position>,
    chord: &ComparisonChord,
    location: &LocatedSource,
) -> Result<OriginalPointLocations> {
    match prepared {
        PreparedRegion::Sites(_) => {
            unreachable!("a zero-dimensional proposal has no comparison chords")
        },
        PreparedRegion::Planar(plan) => root_locations(plan, chord, location),
        PreparedRegion::PlanarView(plan) => root_locations(plan, chord, location),
        PreparedRegion::PlanarWindow(plan) => root_locations(plan, chord, location),
        PreparedRegion::ChartWindow(plan) => root_locations(plan, chord, location),
        PreparedRegion::SphericalWindow(plan) => root_locations(plan, chord, location),
        PreparedRegion::PlanarQuotient(plan) => root_locations(plan, chord, location),
        PreparedRegion::Chart(plan) => root_locations(plan, chord, location),
        PreparedRegion::ChartCut(plan) => root_locations(plan, chord, location),
        PreparedRegion::Spherical(plan) => root_locations(plan, chord, location),
        PreparedRegion::SphericalAtlas(plan) => root_locations(plan, chord, location),
    }
}

/// Borrow the current Chart sampler's complete original-native geometry uses.
///
/// This carries the actual Event or numerical sampler recipe through its
/// source owner. A partial visit cannot replace any original intent.
pub(super) fn original_chart_sample_locations<Position>(
    prepared: &PreparedRegion<RegionProposal, Position>,
    original: &OriginalSource,
    chord: &ComparisonChord,
    location: &LocatedSource,
) -> Result<Option<Vec<super::super::source_location::OriginalGeometryLocation>>> {
    use super::super::source_location::{
        OriginalGeometryLocation, OriginalGeometryProjection as _, OriginalSampleProjection,
    };
    let OriginalSource::Chart(source) = original else {
        return Ok(None);
    };
    let parameter = match location {
        LocatedSource::Observed(observation) => &observation.selected.parameter,
        LocatedSource::CartesianObserved { location, .. } => &location.selected.parameter,
        LocatedSource::CartesianIdentity { .. } | LocatedSource::CartesianAffine { .. } => {
            return Ok(None);
        },
    };
    let mut locations = Vec::new();
    macro_rules! visit {
        ($plan:ident) => {
            $plan.assignment.complex.visit_sample_originals(
                original,
                chord.span,
                chord.sampling,
                parameter,
                |location| {
                    if let OriginalGeometryLocation::NativeSpan { span, .. } = &location {
                        let dart = u32::try_from(*span)
                            .expect("admitted original span")
                            .wrapping_mul(2);
                        if !source.source_ranges(dart)?.is_empty() {
                            locations.push(location);
                        }
                    }
                    Ok(())
                },
            )?
        };
    }
    let state = match prepared {
        PreparedRegion::Sites(_) => return Ok(None),
        PreparedRegion::Planar(plan) => visit!(plan),
        PreparedRegion::PlanarView(plan) => visit!(plan),
        PreparedRegion::PlanarWindow(plan) => visit!(plan),
        PreparedRegion::PlanarQuotient(plan) => visit!(plan),
        PreparedRegion::Chart(plan) => visit!(plan),
        PreparedRegion::ChartCut(plan) => visit!(plan),
        PreparedRegion::ChartWindow(plan) => visit!(plan),
        PreparedRegion::Spherical(plan) => visit!(plan),
        PreparedRegion::SphericalAtlas(plan) => visit!(plan),
        PreparedRegion::SphericalWindow(plan) => visit!(plan),
    };
    Ok(
        (matches!(state, OriginalSampleProjection::Complete) && !locations.is_empty())
            .then_some(locations),
    )
}

/// Resolve a genuine current Chart endpoint to one complete original native node.
///
/// The source view owns the node correspondence. A numerical station, an
/// unresolved sibling, or an original use without one native endpoint cannot
/// establish this identity.
#[expect(
    clippy::indexing_slicing,
    reason = "the caller selects one of this chord's two endpoints"
)]
pub(super) fn original_chart_endpoint_node<Position>(
    prepared: &PreparedRegion<RegionProposal, Position>,
    original: &OriginalSource,
    chord: &ComparisonChord,
    side: usize,
) -> Result<Option<u32>> {
    use super::super::source_location::{
        OriginalGeometryLocation, OriginalGeometryProjection as _, OriginalSampleProjection,
    };

    let OriginalSource::Chart(chart) = original else {
        return Ok(None);
    };
    let Some(end) = chord.parameters[side].event() else {
        return Ok(None);
    };
    macro_rules! visit {
        ($plan:ident) => {{
            let current = $plan.assignment.complex.span_endpoint(chord.span, end);
            let mut node = None;
            let mut complete = true;
            let state =
                $plan
                    .assignment
                    .complex
                    .visit_node_originals(original, current, |address| {
                        match address {
                            OriginalGeometryLocation::CoordinateCircleWall { .. } => {
                                complete = false
                            },
                            OriginalGeometryLocation::NativeSpan { span, parameter } => {
                                let endpoint = if parameter.is_zero() {
                                    Some(0)
                                } else if parameter.is_one() {
                                    Some(1)
                                } else {
                                    None
                                };
                                if let Some(endpoint) = endpoint {
                                    let actual = chart.span_nodes(span)[endpoint];
                                    if node.is_some_and(|previous| previous != actual) {
                                        complete = false;
                                    }
                                    node = Some(actual);
                                } else {
                                    complete = false;
                                }
                            },
                            OriginalGeometryLocation::Root { root, .. } => {
                                if matches!(
                                    chart.source_catalog().source_root(root),
                                    Some(RootSourceData::Point(_)) | None
                                ) {
                                    complete = false;
                                }
                            },
                        }
                        Ok(())
                    })?;
            if complete && matches!(state, OriginalSampleProjection::Complete) {
                node
            } else {
                None
            }
        }};
    }
    Ok(match prepared {
        PreparedRegion::Chart(plan) => visit!(plan),
        PreparedRegion::ChartCut(plan) => visit!(plan),
        PreparedRegion::ChartWindow(plan) => visit!(plan),
        PreparedRegion::Sites(_)
        | PreparedRegion::Planar(_)
        | PreparedRegion::PlanarView(_)
        | PreparedRegion::PlanarWindow(_)
        | PreparedRegion::SphericalWindow(_)
        | PreparedRegion::PlanarQuotient(_)
        | PreparedRegion::Spherical(_)
        | PreparedRegion::SphericalAtlas(_) => None,
    })
}

/// Translate an admitted affine native fragment to directed ORIGINAL intervals.
///
/// Exact current-sampler limits transport the same admitted affine chord fraction.
/// The source owner exports both resulting recipes through every actual ancestry.
/// No field inverse, coordinate execution or target point survives. Other geometry
/// remains the source/native-working controller's obligation.
pub(super) fn original_affine_fragment<Position>(
    prepared: &PreparedRegion<RegionProposal, Position>,
    original: &OriginalSource,
    chord: &ComparisonChord,
    target: &[[ExactRational; 2]; 2],
) -> Result<Option<Vec<[super::super::source_location::OriginalGeometryLocation; 2]>>> {
    if !chord.has_original_geometry() {
        return Ok(Some(Vec::new()));
    }
    let image = match &chord.geometry {
        NativeInputGeometry::Exact(points)
        | NativeInputGeometry::Conditioned { exact: points, .. } => points,
        NativeInputGeometry::RationalObserved(_) | NativeInputGeometry::Observed(_) => {
            return Ok(None);
        },
    };
    let [first, last] = chord
        .parameters
        .each_ref()
        .map(SourceSampleParameter::parameter);
    let delta = last.try_subtract(first)?;
    let parameters = target.each_ref().map(|point| {
        let fraction = project_rational_segment(image, point)?;
        if fraction.is_zero() {
            Ok(chord.parameters[0].clone())
        } else if fraction.is_one() {
            Ok(chord.parameters[1].clone())
        } else {
            Ok(
                super::super::source_location::SourceSampleParameter::Parameter(
                    first.try_add(&delta.try_product(&fraction)?)?,
                ),
            )
        }
    });
    let [first, last]: [Result<_>; 2] = parameters;
    let parameters = [first?, last?];
    original_fragment_parameters(prepared, original, chord, &parameters)
}

/// Retain the original uses of one complete, unchanged current chord.
///
/// The caller establishes that the whole directed chord survived in the joint
/// drawing; this translates its existing sampler parameters without an inverse.
pub(super) fn original_complete_fragment<Position>(
    prepared: &PreparedRegion<RegionProposal, Position>,
    original: &OriginalSource,
    chord: &ComparisonChord,
    reversed: bool,
) -> Result<Option<Vec<[super::super::source_location::OriginalGeometryLocation; 2]>>> {
    let parameters = if reversed {
        [chord.parameters[1].clone(), chord.parameters[0].clone()]
    } else {
        chord.parameters.clone()
    };
    original_fragment_parameters(prepared, original, chord, &parameters)
}

/// Check every current input against its source-owned straight Chart law.
///
/// The actual complete law, rather than agreement of a few samples, qualifies
/// this chord. A requested split or unresolved input remains source work.
#[expect(
    clippy::float_cmp,
    reason = "both values are rounded into the same admitted Chart working coordinates"
)]
pub(super) fn chart_straight_chord<Position>(
    prepared: &PreparedRegion<RegionProposal, Position>,
    chord: &ComparisonChord,
    coordinates: &SpaceCoordinateRequest<'_>,
    affine: Option<&crate::crs::CoordinateChartAffine<'_, '_>>,
) -> Result<Option<[[ExactRational; 2]; 2]>> {
    use std::ops::ControlFlow;

    use super::super::source_placement::grid::SourceGridInterval;

    let map_sample = |point| {
        affine.map_or_else(
            || coordinates.map_sample_xy(point),
            |law| law.coordinate_request().map_sample_xy(point),
        )
    };
    macro_rules! check {
        ($plan:ident) => {{
            let mut any = false;
            let mut matches = true;
            let mut failure = None;
            let mut source_segment = None;
            let expected = chord.rational_points();
            let complete = $plan.assignment.complex.visit_grid_input_intervals(
                chord.span,
                chord.sampling,
                chord.parameters.each_ref(),
                &mut |_, law| {
                    let SourceGridInterval::Straight(segment) = law else {
                        matches = false;
                        return ControlFlow::Break(());
                    };
                    if source_segment
                        .as_ref()
                        .is_some_and(|previous| previous != segment.points())
                    {
                        matches = false;
                        return ControlFlow::Break(());
                    }
                    source_segment = Some(segment.points().clone());
                    any = true;
                    for actual in segment.points() {
                        if let Some(affine) = affine {
                            match affine.image_xy_exact(actual) {
                                Ok(Some(_)) => {},
                                Ok(None) => return ControlFlow::Break(()),
                                Err(error) => {
                                    failure = Some(error);
                                    return ControlFlow::Break(());
                                },
                            }
                        }
                    }
                    for ((endpoint, source_expected), target_expected) in segment
                        .endpoints()
                        .iter()
                        .zip(segment.points())
                        .zip(&expected)
                    {
                        if endpoint.positioning().is_one_sided() {
                            matches = false;
                            return ControlFlow::Break(());
                        }
                        match endpoint.sample_exact_xy() {
                            Ok(actual) => {
                                for (actual, expected) in actual.iter().zip(source_expected) {
                                    match (actual.round(), expected.round()) {
                                        (Ok(a), Ok(b)) if a == b => {},
                                        (Ok(_), Ok(_)) => {
                                            matches = false;
                                            return ControlFlow::Break(());
                                        },
                                        (Err(error), _) | (_, Err(error)) => {
                                            failure = Some(error);
                                            return ControlFlow::Break(());
                                        },
                                    }
                                }
                                let mapped = match (|| -> Result<Point> {
                                    map_sample(Point::new_raw_xy(
                                        actual[0].round()?,
                                        actual[1].round()?,
                                    ))
                                })() {
                                    Ok(mapped) => [mapped.x, mapped.y],
                                    Err(error) => {
                                        failure = Some(error);
                                        return ControlFlow::Break(());
                                    },
                                };
                                for (mapped, expected) in mapped.into_iter().zip(target_expected) {
                                    match expected.round() {
                                        Ok(value) if mapped == value => {},
                                        Ok(_) => return ControlFlow::Break(()),
                                        Err(error) => {
                                            failure = Some(error);
                                            return ControlFlow::Break(());
                                        },
                                    }
                                }
                            },
                            Err(error) => {
                                failure = Some(error);
                                return ControlFlow::Break(());
                            },
                        }
                    }
                    ControlFlow::Continue(())
                },
            )?;
            if let Some(error) = failure {
                return Err(error);
            }
            Ok((complete.is_continue() && any && matches)
                .then_some(source_segment)
                .flatten())
        }};
    }
    match prepared {
        PreparedRegion::Chart(plan) => check!(plan),
        PreparedRegion::ChartCut(plan) => check!(plan),
        PreparedRegion::ChartWindow(plan) => check!(plan),
        PreparedRegion::Sites(_)
        | PreparedRegion::Planar(_)
        | PreparedRegion::PlanarView(_)
        | PreparedRegion::PlanarWindow(_)
        | PreparedRegion::SphericalWindow(_)
        | PreparedRegion::PlanarQuotient(_)
        | PreparedRegion::Spherical(_)
        | PreparedRegion::SphericalAtlas(_) => Ok(None),
    }
}

/// Translate actual routed Chart dart ports through the current source sampler.
///
/// The caller has already qualified the complete source input law. Fractions
/// nominate ports on that law; the source owner supplies each sampler recipe and
/// every interior input leaf must reproduce the routed working position. Native
/// input-end identities retain the existing sampled recipes directly: their
/// admitted routed coordinates need not invert to bit-identical source scalars.
/// Interior source scalars likewise need not equal a rounded inverse spelling;
/// the actual held executor, not that nomination, admits their routed image.
/// An actual probe on this same curve supplies its existing sampler recipe.
/// Otherwise the source owns station nomination. Both interior paths replay
/// every actual geometry leaf through the held executor before retention.
/// This retains original interval ancestry, never a field inverse, stored-record
/// endpoint claim or a comparison chord.
#[expect(
    clippy::float_cmp,
    reason = "routed and source coordinates are compared at native Chart working precision"
)]
pub(super) fn chart_fragment<Position>(
    prepared: &PreparedRegion<RegionProposal, Position>,
    original: &OriginalSource,
    chord: &ComparisonChord,
    points: &[[ExactRational; 2]; 2],
    endpoints: [[bool; 2]; 2],
    sampled: [Option<&super::super::source_location::SourceSampleParameter>; 2],
    coordinates: &SpaceCoordinateRequest<'_>,
    affine: Option<&crate::crs::CoordinateChartAffine<'_, '_>>,
) -> Result<Option<Vec<[super::super::source_location::OriginalGeometryLocation; 2]>>> {
    enum FragmentPort {
        SampledStart,
        SampledEnd,
        Observed(super::super::source_location::SourceSampleParameter),
        Interior(ExactRational),
    }

    use std::ops::ControlFlow;

    use super::super::source_placement::SourceInterior;

    let map_sample = |point| {
        affine.map_or_else(
            || coordinates.map_sample_xy(point),
            |law| law.coordinate_request().map_sample_xy(point),
        )
    };
    if !chord.has_original_geometry() {
        return Ok(Some(Vec::new()));
    }
    let Some(segment) = chart_straight_chord(prepared, chord, coordinates, affine)? else {
        return Ok(None);
    };
    let mut ports = Vec::with_capacity(2);
    for ((point, endpoints), sampled) in points.iter().zip(endpoints).zip(sampled) {
        let endpoint = match endpoints {
            [true, false] => Some(FragmentPort::SampledStart),
            [false, true] => Some(FragmentPort::SampledEnd),
            _ => None,
        };
        if let Some(endpoint) = endpoint {
            ports.push(endpoint);
            continue;
        }
        if let Some(sampled) = sampled {
            let first = chord.parameters[0].parameter();
            let last = chord.parameters[1].parameter();
            let (minimum, maximum) = if first.try_cmp(last)?.is_gt() {
                (last, first)
            } else {
                (first, last)
            };
            if sampled.parameter().try_cmp(minimum)?.is_lt()
                || sampled.parameter().try_cmp(maximum)?.is_gt()
            {
                return Ok(None);
            }
            ports.push(FragmentPort::Observed(sampled.clone()));
            continue;
        }
        let source_point = if let Some(affine) = affine {
            let Some(point) = affine.source_xy_exact(point)? else {
                return Ok(None);
            };
            point
        } else {
            point.clone()
        };
        let fraction = project_rational_segment(&segment, &source_point)?;
        if fraction.try_cmp(&ExactRational::zero())?.is_lt()
            || fraction.try_cmp(&ExactRational::one())?.is_gt()
        {
            return Ok(None);
        }
        let projected = interpolate_rational_segment(&segment, &fraction)?;
        for (projected, point) in projected.iter().zip(&source_point) {
            if projected.round()? != point.round()? {
                return Ok(None);
            }
        }
        ports.push(FragmentPort::Interior(fraction));
    }
    macro_rules! stations {
        ($plan:ident) => {{
            let source = &$plan.assignment.complex;
            let dart = u32::try_from(chord.span)
                .expect("admitted source span")
                .wrapping_mul(2);
            let mut parameters = Vec::with_capacity(2);
            for (port, expected) in ports.iter().zip(points) {
                let parameter = match port {
                    FragmentPort::SampledStart => {
                        parameters.push(chord.parameters[0].clone());
                        continue;
                    },
                    FragmentPort::SampledEnd => {
                        parameters.push(chord.parameters[1].clone());
                        continue;
                    },
                    FragmentPort::Observed(parameter) => parameter.clone(),
                    FragmentPort::Interior(fraction) => {
                        let SourceInterior::Station(parameter) = source.source_interval_station(
                            dart,
                            chord.sampling,
                            chord.parameters.each_ref(),
                            fraction,
                        )?
                        else {
                            return Ok(None);
                        };
                        let first = chord.parameters[0].parameter();
                        let last = chord.parameters[1].parameter();
                        let desired =
                            first.try_add(&last.try_subtract(first)?.try_product(fraction)?)?;
                        if parameter.parameter().round()? != desired.round()? {
                            // An adjacent fallback is progress for source refinement,
                            // but is not this dart's original geometric station.
                            return Ok(None);
                        }
                        parameter
                    },
                };
                {
                    let sampler = source.parameter_sampler(chord.span, chord.sampling, &parameter);
                    let mut any = false;
                    let complete =
                        super::super::sampling::try_visit_geometry_uses(&sampler, |leaf| {
                            if leaf.positioning().is_one_sided() {
                                return Ok(ControlFlow::Break(()));
                            }
                            let actual = leaf.sample_exact_xy()?;
                            let mapped = map_sample(Point::new_raw_xy(
                                actual[0].round()?,
                                actual[1].round()?,
                            ))?;
                            for (mapped, expected) in [mapped.x, mapped.y].into_iter().zip(expected)
                            {
                                if mapped != expected.round()? {
                                    return Ok(ControlFlow::Break(()));
                                }
                            }
                            any = true;
                            Ok(ControlFlow::Continue(()))
                        })?;
                    if !complete.is_continue() || !any {
                        return Ok(None);
                    }
                }
                parameters.push(parameter);
            }
            let mut parameters = parameters.into_iter();
            let first = parameters.next().expect("first dart port");
            let last = parameters.next().expect("second dart port");
            original_fragment_parameters(prepared, original, chord, &[first, last])
        }};
    }
    match prepared {
        PreparedRegion::Chart(plan) => stations!(plan),
        PreparedRegion::ChartCut(plan) => stations!(plan),
        PreparedRegion::ChartWindow(plan) => stations!(plan),
        PreparedRegion::Sites(_)
        | PreparedRegion::Planar(_)
        | PreparedRegion::PlanarView(_)
        | PreparedRegion::PlanarWindow(_)
        | PreparedRegion::SphericalWindow(_)
        | PreparedRegion::PlanarQuotient(_)
        | PreparedRegion::Spherical(_)
        | PreparedRegion::SphericalAtlas(_) => Ok(None),
    }
}

pub(super) fn original_fragment_parameters<Position>(
    prepared: &PreparedRegion<RegionProposal, Position>,
    original: &OriginalSource,
    chord: &ComparisonChord,
    parameters: &[super::super::source_location::SourceSampleParameter; 2],
) -> Result<Option<Vec<[super::super::source_location::OriginalGeometryLocation; 2]>>> {
    if !chord.has_original_geometry() {
        return Ok(Some(Vec::new()));
    }
    match prepared {
        PreparedRegion::Sites(_) => {
            unreachable!("a zero-dimensional proposal has no comparison chords")
        },
        PreparedRegion::Planar(plan) => {
            planar_fragment_originals(&plan.assignment.complex, original, chord, parameters)
        },
        PreparedRegion::PlanarView(plan) => {
            planar_fragment_originals(&plan.assignment.complex, original, chord, parameters)
        },
        PreparedRegion::PlanarWindow(plan) => {
            planar_fragment_originals(&plan.assignment.complex, original, chord, parameters)
        },
        PreparedRegion::ChartWindow(plan) => {
            planar_fragment_originals(&plan.assignment.complex, original, chord, parameters)
        },
        PreparedRegion::SphericalWindow(plan) => {
            planar_fragment_originals(&plan.assignment.complex, original, chord, parameters)
        },
        PreparedRegion::PlanarQuotient(plan) => {
            planar_fragment_originals(&plan.assignment.complex, original, chord, parameters)
        },
        PreparedRegion::Chart(plan) => {
            planar_fragment_originals(&plan.assignment.complex, original, chord, parameters)
        },
        PreparedRegion::ChartCut(plan) => {
            planar_fragment_originals(&plan.assignment.complex, original, chord, parameters)
        },
        PreparedRegion::Spherical(plan) => {
            planar_fragment_originals(&plan.assignment.complex, original, chord, parameters)
        },
        PreparedRegion::SphericalAtlas(plan) => {
            planar_fragment_originals(&plan.assignment.complex, original, chord, parameters)
        },
    }
}

fn planar_fragment_originals(
    source: &impl super::super::source_location::OriginalGeometryProjection,
    original: &OriginalSource,
    chord: &ComparisonChord,
    parameters: &[super::super::source_location::SourceSampleParameter; 2],
) -> Result<Option<Vec<[super::super::source_location::OriginalGeometryLocation; 2]>>> {
    super::super::source_location::original_interval_uses(
        source,
        original,
        chord.span,
        chord.sampling,
        parameters.each_ref(),
    )
}

fn root_locations<C: RegionSource, Position>(
    plan: &RegionPlan<C, RegionProposal, Position>,
    chord: &ComparisonChord,
    located: &LocatedSource,
) -> Result<OriginalPointLocations> {
    if !chord.has_original_geometry() {
        return Ok(OriginalPointLocations::default());
    }
    let mut originals = Vec::new();
    if let Some(port) = chord.port_for_parameter(located.source_recipe()) {
        originals.extend(
            plan.assignment
                .image
                .original_intents
                .port_addresses(port)
                .cloned(),
        );
        if let Some(&node) = plan
            .assignment
            .image
            .live
            .get(plan.assignment.image.field_row(port))
        {
            originals.extend(
                plan.assignment
                    .image
                    .original_intents
                    .node_addresses(node)
                    .cloned(),
            );
            // A selected physical source node already owns its native-original
            // incidence, even before another consumer has bound an intent to it.
            // Recover that complete geometry ancestry from the actual source
            // owner instead of manufacturing a Root inverse from rounded XY.
            let mut native = Vec::new();
            if matches!(
                plan.assignment.complex.source_catalog().domain,
                TopologyDomain::Chart(_)
            ) && matches!(
                plan.assignment
                    .complex
                    .visit_node_native_parameters(node, |span, parameter| {
                        native.push(
                            super::super::source_location::OriginalGeometryLocation::NativeSpan {
                                span,
                                parameter,
                            },
                        );
                        Ok(())
                    },)?,
                super::super::source_location::OriginalSampleProjection::Complete
            ) {
                originals.extend(native);
            }
        }
    }
    super::super::source_location::order_original_addresses(&mut originals)?;
    let sampler = OriginalSampler::new(plan, chord);
    let primary = match chord.sampling {
        SpanSampling::Original(root) => Some(root),
        SpanSampling::Native => None,
        SpanSampling::Guard => unreachable!("source-free guards were excluded"),
    };
    let catalog = plan.assignment.complex.source_catalog();
    let parameter = located.parameter();
    let point = if let LocatedSource::CartesianIdentity { point, .. }
    | LocatedSource::CartesianAffine { source: point, .. }
    | LocatedSource::CartesianObserved { source: point, .. } = located
    {
        point.clone()
    } else {
        let LocatedSource::Observed(location) = located else {
            unreachable!("Cartesian locations retain their actual source coordinates");
        };
        sampler.sample_exact(&location.selected.parameter)?
    };
    let intervals = plan.assignment.complex.source_intervals(sampler.dart)?;
    let mut locations = Vec::with_capacity(intervals.len());
    for (root, interval) in intervals {
        let exact_cartesian = matches!(
            located,
            LocatedSource::CartesianIdentity { .. }
                | LocatedSource::CartesianAffine { .. }
                | LocatedSource::CartesianObserved { .. }
        ) && matches!(
            catalog.source_root(root),
            Some(RootSourceData::PlanarEdge(_))
        );
        let location = if primary == Some(root) && !exact_cartesian {
            parameter.clone()
        } else {
            match catalog.source_root(root).expect("eligible original root") {
                RootSourceData::PlanarEdge(points) => {
                    let segment = points.map(|point| {
                        [
                            ExactRational::from_f64(point.x),
                            ExactRational::from_f64(point.y),
                        ]
                    });
                    project_rational_segment(&segment, &point)?
                },
                original @ (RootSourceData::ChartEdge { .. }
                | RootSourceData::SphericalEdge { .. }) => ExactRational::from_f64(
                    SourceCurve::<GeodesicMetric>::from_root(original, None)?
                        .projection_parameter(Point::new_raw_xy(
                            point[0].round()?,
                            point[1].round()?,
                        ))?,
                ),
                RootSourceData::Point(_) => {
                    unreachable!("native span eligibility contains original edges, not point roots")
                },
            }
        };
        // Exact source incidence already chose the restricted native span.
        // Rounded eligibility limits cannot narrow any authentic Cartesian
        // contributor at its exact constructed endpoint, not just the sampler.
        let low = ExactRational::from_f64(interval[0].min(interval[1]));
        let high = ExactRational::from_f64(interval[0].max(interval[1]));
        let parameter = if !exact_cartesian && location.try_cmp(&low)?.is_lt() {
            low
        } else if !exact_cartesian && location.try_cmp(&high)?.is_gt() {
            high
        } else {
            location
        };
        locations.push(OriginalRootLocation { root, parameter });
    }
    Ok(OriginalPointLocations {
        roots: locations,
        originals,
    })
}

/// Borrow the represented proposal as original-labelled interval inputs.
///
/// Source union states come from its admitted native walks. Neither rounded
/// ring area nor target point sampling chooses the selected geographic side.
/// Cartesian identity and complete actual affine ancestry retain rational target
/// geometry. Other operations retain their observed working inputs.
pub(super) fn chords<Position: ProjectionPosition>(
    prepared: &PreparedRegion<RegionProposal, Position>,
    coordinates: &SpaceCoordinateRequest<'_>,
) -> Result<Vec<ComparisonChord>> {
    match prepared {
        PreparedRegion::Sites(_) => Ok(Vec::new()),
        PreparedRegion::Planar(plan) => native_chords(plan, coordinates),
        PreparedRegion::PlanarView(plan) => native_chords(plan, coordinates),
        PreparedRegion::PlanarWindow(plan) => native_chords(plan, coordinates),
        PreparedRegion::ChartWindow(plan) => native_chords(plan, coordinates),
        PreparedRegion::SphericalWindow(plan) => native_chords(plan, coordinates),
        PreparedRegion::PlanarQuotient(plan) => native_chords(plan, coordinates),
        PreparedRegion::Chart(plan) => native_chords(plan, coordinates),
        PreparedRegion::ChartCut(plan) => native_chords(plan, coordinates),
        PreparedRegion::Spherical(plan) => native_chords(plan, coordinates),
        PreparedRegion::SphericalAtlas(plan) => native_chords(plan, coordinates),
    }
}

#[expect(
    clippy::indexing_slicing,
    reason = "native faces and suspended image ports share their admitted construction namespaces"
)]
fn native_chords<C: RegionSource, Position: ProjectionPosition>(
    plan: &RegionPlan<C, RegionProposal, Position>,
    coordinates: &SpaceCoordinateRequest<'_>,
) -> Result<Vec<ComparisonChord>> {
    let exact_identity = coordinates.is_coordinate_identity()
        && matches!(coordinates.source_domain(), TopologyDomain::Cartesian)
        && matches!(coordinates.target_domain(), TopologyDomain::Cartesian);
    let signature = plan.assignment.reference.cells();
    // Regional admission transports physical sides through the actual map.
    // Chart chords additionally use the declared target coordinate basis.
    let reverse_target = match &plan.assignment.admission {
        TargetAdmission::CurvePlane => None,
        TargetAdmission::Plane { reverse_native }
        | TargetAdmission::RegionalPlane { reverse_native } => Some(*reverse_native),
        TargetAdmission::Chart { frame, anchor } => {
            let orientation = frame.orientation();
            let physical_reversed = match anchor {
                MappedGeographicReference::Regional { map_reversed, .. }
                | MappedGeographicReference::Undivided { map_reversed } => *map_reversed,
                MappedGeographicReference::ClosedWall(_)
                | MappedGeographicReference::ExcludedPole(_) => false,
            };
            Some(physical_reversed ^ (orientation.longitude_east() != orientation.latitude_north()))
        },
        TargetAdmission::Spherical { anchor, .. } => Some(match anchor {
            MappedGeographicReference::Regional { map_reversed, .. }
            | MappedGeographicReference::Undivided { map_reversed } => *map_reversed,
            MappedGeographicReference::ClosedWall(_)
            | MappedGeographicReference::ExcludedPole(_) => false,
        }),
    };
    let native_sides = reverse_target.map(|reverse_target| {
        let selected = selected_faces(&plan.assignment.complex, &plan.assignment.layout);
        let states = signature.coarsen_uniform_occupancy(&selected);
        (
            plan.assignment.reference.reverse_native() != reverse_target,
            states,
        )
    });
    debug_assert!(
        native_sides.is_some() || matches!(&plan.assignment.layout.areal, ArealLayout::Empty)
    );
    let images = mapped_spans(
        plan.assignment.image.span_images(),
        plan.assignment.reference.roles(),
    );
    let count = images.clone().fold(0_usize, |count, (_, _, image)| {
        count.wrapping_add(image.samples.len().saturating_sub(1))
    });
    let mut output = Vec::with_capacity(count);
    for (span, _, image) in images {
        let dart = forward_dart(span);
        let mut original_carrier = false;
        plan.assignment.complex.visit_original_carriers(dart, |_| {
            original_carrier = true;
            Ok(())
        })?;
        let sides = match &native_sides {
            None => ComparisonSides::CurveOnly,
            Some((reverse_source_sides, states)) => {
                let mut inside = [dart, dart ^ 1].map(|dart| {
                    let face = signature.canonical_face(plan.assignment.complex.left_face(dart));
                    states[face as usize].expect("a source face has selected-union state")
                });
                if *reverse_source_sides {
                    inside.reverse();
                }
                ComparisonSides::Oriented {
                    inside,
                    reverse_source_sides: *reverse_source_sides,
                }
            },
        };
        for samples in plan.assignment.image.geometry_pairs(image) {
            let ports = samples.map(|sample| sample.port);
            let parameters = samples.map(|sample| sample.parameter.clone());
            let positions = ports.map(|port| plan.assignment.image.point(port).clone());
            let complete_affine = positions.iter().all(ProjectionPosition::complete_affine);
            // Native Point identity still recovers exact source geometry.
            // Cartesian construction positions must additionally preserve EVERY
            // use's constraints rather than hide disagreement behind identity.
            let exact_identity =
                exact_identity && (!Position::RETAINS_GEOMETRY_USES || complete_affine);
            let affine = matches!(coordinates.source_domain(), TopologyDomain::Cartesian)
                && matches!(coordinates.target_domain(), TopologyDomain::Cartesian)
                && complete_affine;
            let geometry = if exact_identity || affine {
                let sample = |parameter: &SourceSampleParameter| {
                    plan.assignment
                        .complex
                        .parameter_sampler(span, image.sampling, parameter)
                        .sample_exact_xy()
                };
                let source = [sample(&parameters[0])?, sample(&parameters[1])?];
                if exact_identity {
                    NativeInputGeometry::Exact(source)
                } else {
                    NativeInputGeometry::Conditioned {
                        source,
                        exact: positions
                            .each_ref()
                            .map(ProjectionPosition::rational_coordinates),
                    }
                }
            } else {
                Position::observed_geometry(positions)
            };
            output.push(ComparisonChord {
                span,
                sampling: image.sampling,
                original_carrier,
                parameters,
                ports,
                geometry,
                sides,
            });
        }
    }
    Ok(output)
}

/// Recover Boolean selection from the native boundary traversal, not coordinates.
///
/// The complete sewn face dual is connected. A boundary walk establishes its
/// left face as selected; crossing a union boundary toggles state, while
/// computational walls preserve it. Full and Empty carry explicit backgrounds.
#[expect(
    clippy::indexing_slicing,
    reason = "native darts, face IDs and CSR offsets belong to this admitted sewn topology"
)]
fn selected_faces(topology: &impl CellTopology, layout: &SelectedLayout) -> Vec<bool> {
    let walks = match &layout.areal {
        ArealLayout::Empty => return vec![false; topology.face_count()],
        ArealLayout::Full => return vec![true; topology.face_count()],
        ArealLayout::Boundaries(walks) => walks,
    };
    let mut boundary = vec![false; topology.span_count()];
    let mut states = vec![None; topology.face_count()];
    let mut pending = Vec::new();
    for (_, walk) in walks {
        for &dart in walk.darts() {
            boundary[(dart / 2) as usize] = true;
            let face = topology.left_face(dart) as usize;
            if states[face].is_none() {
                states[face] = Some(true);
                pending.push(face);
            }
        }
    }
    let dual = FaceDual::from_topology(topology);
    while let Some(face) = pending.pop() {
        let inside = states[face].expect("queued face has source selection");
        for arc in dual.arcs_from(face) {
            let next = inside ^ boundary[arc.span];
            let state = &mut states[arc.to as usize];
            if let Some(old) = *state {
                debug_assert_eq!(
                    old, next,
                    "native union boundary has coherent selected sides"
                );
            } else {
                *state = Some(next);
                pending.push(arc.to as usize);
            }
        }
    }
    states
        .into_iter()
        .map(|inside| inside.expect("source boundaries seed the complete sewn face dual"))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::super::input::{CapturedCoverage, CoverageBatch};
    use super::*;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::geographic::GeographicFrame;
    use crate::geometry::embedding_completion::mapped::ChordFraction;
    use crate::geometry::graph::selected_layout;
    use crate::geometry::graph::support::RowSupport;
    use crate::geometry::space::GeometryModel;
    use crate::geometry::storage::{ArrayRows, GeometryArrayStorage, StorageLayout};
    use crate::geometry::{Polygon, Shape, XY, same_topological_coordinate};

    #[test]
    fn exact_locator_keeps_endpoint_recipe_distinct_from_equal_numeric_label() {
        let label = ExactRational::zero();
        let event = SourceSampleParameter::endpoint(false, label.clone());
        let numeric = SourceSampleParameter::numerical(label.clone());
        let chord = ComparisonChord {
            span: 0,
            sampling: SpanSampling::Native,
            original_carrier: true,
            parameters: [event.clone(), numeric.clone()],
            ports: [7, 3],
            geometry: NativeInputGeometry::Exact([[label.clone(), label.clone()], [
                ExactRational::one(),
                label.clone(),
            ]]),
            sides: ComparisonSides::CurveOnly,
        };
        let first = LocatedSource::CartesianIdentity {
            parameter: label.clone(),
            recipe: exact_station_recipe(&chord, &ExactRational::zero(), &label),
            point: [label.clone(), label.clone()],
        };
        let second = LocatedSource::CartesianIdentity {
            parameter: label.clone(),
            recipe: exact_station_recipe(&chord, &ExactRational::one(), &label),
            point: [ExactRational::one(), label],
        };
        assert_eq!(chord.port_for_parameter(first.source_recipe()), Some(7));
        assert_eq!(chord.port_for_parameter(second.source_recipe()), Some(3));
        assert!(first.source_recipe() == &event);
        assert!(second.source_recipe() == &numeric);
        assert!(
            matches!(chord.station(-0.0).unwrap(), SourceSampleParameter::Event { end: false, parameter } if parameter.is_zero())
        );
        assert!(
            matches!(chord.station(0.0_f64.next_up()).unwrap(), SourceSampleParameter::Parameter(parameter) if parameter.is_zero())
        );
    }

    fn oblique([first, last]: [Point; 2]) -> bool {
        !same_topological_coordinate(first.x, last.x)
            && !same_topological_coordinate(first.y, last.y)
    }

    /// Select a current chord by its actual paired immutable-original ancestry.
    fn chord_has_original_root<Position: ProjectionPosition>(
        prepared: &ProjectionImage<'_, '_, Position>,
        group: &CoverageGroup,
        chord: &ComparisonChord,
        accepts: impl Fn(RootSourceData<'_>) -> bool,
    ) -> Result<bool> {
        use super::super::super::source_location::OriginalGeometryLocation;

        let Some(intervals) =
            original_complete_fragment(&prepared.region, &group.source, chord, false)?
        else {
            return Ok(false);
        };
        for interval in intervals {
            match interval {
                [
                    OriginalGeometryLocation::NativeSpan { span: first, .. },
                    OriginalGeometryLocation::NativeSpan { span: last, .. },
                ] if first == last => {
                    for root in group.native_span_roots(first)? {
                        if group
                            .source
                            .catalog()
                            .source_root(root)
                            .is_some_and(&accepts)
                        {
                            return Ok(true);
                        }
                    }
                },
                [
                    OriginalGeometryLocation::Root { root: first, .. },
                    OriginalGeometryLocation::Root { root: last, .. },
                ] if first == last
                    && group
                        .source
                        .catalog()
                        .source_root(first)
                        .is_some_and(&accepts) =>
                {
                    return Ok(true);
                },
                _ => {},
            }
        }
        Ok(false)
    }

    fn check(topology: &impl CellTopology, layout: &SelectedLayout, rows: &RowSupport) {
        let selected = selected_faces(topology, layout);
        assert_eq!(selected.len(), topology.face_count());
        for (face, actual) in selected.into_iter().enumerate() {
            assert_eq!(
                actual,
                rows.any_face(u32::try_from(face).unwrap()),
                "native occupied-union face {face}"
            );
        }
    }

    fn check_source(source: &OriginalSource) {
        match source {
            OriginalSource::Planar(complex) => {
                check(
                    complex.as_ref(),
                    &selected_layout(complex.as_ref(), &complex.conversion_selection()),
                    source.row_support(),
                );
            },
            OriginalSource::Chart(complex) => {
                check(
                    complex.as_ref(),
                    &complex.conversion_layout(),
                    source.row_support(),
                );
            },
            OriginalSource::Spherical(complex) => {
                check(
                    complex.as_ref(),
                    &complex.selected_layout(),
                    source.row_support(),
                );
            },
        }
    }

    #[test]
    fn curve_only_comparison_keeps_point_hosts_without_issuing_side_transport() {
        use super::super::interfaces::{OriginalGroupGeometry, OriginalHostFaces};
        let source = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &[crate::io::parse_wkt("POLYGON((0 0,2 0,2 2,0 2,0 0))").unwrap()],
            &mut ExpansionBudget::for_input("coverage", "host transport"),
        )
        .unwrap();
        let geometry = OriginalGroupGeometry::build(&source);
        let faces = [geometry.face(0), geometry.face(1)];
        assert_ne!(
            faces[0], faces[1],
            "the control needs distinct actual original faces"
        );
        assert_eq!(ComparisonSides::CurveOnly.inside(), [false; 2]);
        for sides in [faces, [faces[0]; 2]] {
            assert!(
                ComparisonSides::CurveOnly
                    .original_hosts(&OriginalHostFaces::Sides(sides))
                    .is_none(),
                "a curve bank cannot issue even nominally unselected areal-side transport"
            );
        }
        let points = OriginalHostFaces::Point(faces.to_vec());
        assert!(matches!(ComparisonSides::CurveOnly.original_hosts(&points),
            Some(OriginalHostFaces::Point(actual)) if actual == faces));
        for reverse_source_sides in [false, true] {
            let transport = ComparisonSides::Oriented {
                inside: [true, false],
                reverse_source_sides,
            };
            let expected = if reverse_source_sides {
                [faces[1], faces[0]]
            } else {
                faces
            };
            assert!(
                matches!(transport.original_hosts(&OriginalHostFaces::Sides(faces)),
                Some(OriginalHostFaces::Sides(actual)) if actual == expected)
            );
            assert_eq!(transport.inside(), [true, false]);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the native horizon curve map")]
    fn native_horizon_curve_chords_retain_geometry_without_an_areal_side_map() {
        let source_space = Space::new(
            Frame::Crs("+proj=longlat +R=6371000 +type=crs".into()),
            GeometryModel::Spherical,
        )
        .unwrap();
        let operation = SpaceShapeTransform::new(
            &source_space,
            Space::planar(Frame::Crs(
                "+proj=ortho +lon_0=30 +lat_0=20 +R=6371000 +type=crs".into(),
            )),
            TransformOptions::default(),
            Some(100_000.0),
            false,
        )
        .unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "native horizon curve");
        let original = OriginalSource::build_rows(
            operation.coordinates.source_domain(),
            &[crate::io::parse_wkt("LINESTRING(120 0,30 -70)").unwrap()],
            &mut work,
        )
        .unwrap();
        operation
            .coordinates
            .with_request(|coordinates| {
                coordinates.with_stable_selection(|| {
                    let metric = || operation.source_metric();
                    let context = SourceArcContext::<GeodesicMetric>::new(
                        coordinates.source_domain(),
                        Some(&metric as &_),
                    );
                    let selected = super::super::super::select_region_source(
                        CoordinateAxes::XY,
                        original.clone(),
                        coordinates,
                        super::super::super::field_interest::FieldDemand::NodeAttributes,
                        &context,
                        operation.precision()?,
                        &RequestedImage::Whole,
                        &mut work,
                    )?;
                    let prepared: ProjectionImage<'_, '_, WorldPosition> =
                        ProjectionImage::prepare(
                            selected,
                            &context,
                            operation.precision()?,
                            &RequestedImage::Whole,
                            &mut work,
                        )?;
                    let intervals = chords(&prepared, coordinates)?;
                    assert!(
                        !intervals.is_empty(),
                        "the actual native horizon must supply curve chords"
                    );
                    assert!(
                        intervals
                            .iter()
                            .all(|chord| matches!(chord.sides, ComparisonSides::CurveOnly)
                                && chord.sides.inside() == [false; 2]),
                        "native horizon curve injection must not acquire a 2D target orientation"
                    );
                    assert!(
                        intervals
                            .iter()
                            .any(|chord| chord.rational_points()[0] != chord.rational_points()[1]),
                        "curve-only admission must preserve the actual nonconstant geometry"
                    );
                    assert!(
                        intervals
                            .iter()
                            .any(|chord| !matches!(chord.sampling, SpanSampling::Guard)),
                        "the control must exercise an original curve, not only scaffold"
                    );
                    Ok(())
                })
            })
            .unwrap();
    }

    #[rstest::rstest]
    #[case::cartesian(TopologyDomain::Cartesian)]
    #[case::chart(TopologyDomain::Chart(GeographicFrame::crs84()))]
    #[case::spherical(TopologyDomain::Spherical(GeographicFrame::crs84()))]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn source_union_states_preserve_holes_and_disconnected_components(
        #[case] domain: TopologyDomain,
    ) {
        use crate::geometry::space::DirectedRegionAdmission;

        let shapes = [
            crate::io::parse_wkt("POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,1 2,2 2,2 1,1 1))").unwrap(),
            crate::io::parse_wkt("POLYGON((10 0,11 0,11 1,10 1,10 0))").unwrap(),
        ];
        let shapes = if matches!(domain, TopologyDomain::Cartesian) {
            shapes
        } else {
            let mut admission = DirectedRegionAdmission::default();
            shapes.map(|shape| admission.admit(&shape).unwrap_or(shape))
        };
        let mut work = ExpansionBudget::for_input("coverage", "original construction");
        let source = OriginalSource::build_rows(domain, &shapes, &mut work).unwrap();
        check_source(&source);
    }

    #[rstest::rstest]
    #[case::chart(TopologyDomain::Chart(GeographicFrame::crs84()))]
    #[case::spherical(TopologyDomain::Spherical(GeographicFrame::crs84()))]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn source_full_state_does_not_depend_on_a_fabricated_boundary(#[case] domain: TopologyDomain) {
        let mut work = ExpansionBudget::for_input("coverage", "original construction");
        let source =
            OriginalSource::build_rows(domain, &[Shape::Polygon(Polygon::full())], &mut work)
                .unwrap();
        assert_eq!(source.catalog().edge_count(), 0);
        check_source(&source);
        assert!(
            source
                .row_support()
                .faces
                .iter()
                .all(|&face| { source.row_support().sets.count(face) == 1 })
        );
    }

    fn chart_to_mercator(wkt: &str) -> Arc<CapturedCoverage> {
        let source = Space::new(
            Frame::Crs(crs_arc_static("OGC:CRS84")),
            GeometryModel::Chart,
        )
        .unwrap();
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let shape = crate::io::parse_wkt(wkt).unwrap();
        let rows = ArrayRows::admit(
            Arc::new(GeometryArrayStorage::Mixed(vec![shape])),
            None,
            StorageLayout::LogicalRows,
        )
        .unwrap()
        .with_directed_regions();
        CapturedCoverage::capture(
            vec![CoverageBatch {
                rows,
                space: source,
            }],
            target,
        )
        .unwrap()
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn complete_construction_check_rejects_a_degree_two_face_reversal() {
        use super::super::super::construction::ConstructionCheck;
        let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let captured = CapturedCoverage::capture(
            vec![CoverageBatch {
                rows: ArrayRows::admit(
                    Arc::new(GeometryArrayStorage::Mixed(vec![
                        crate::io::parse_wkt("POLYGON((0 0,4 0,1 1,0 0))").unwrap(),
                    ])),
                    None,
                    StorageLayout::LogicalRows,
                )
                .unwrap(),
                space: space.clone(),
            }],
            space,
        )
        .unwrap();
        let projection = ComparisonProjection::new_cartesian(
            &captured.groups[0],
            &captured.target,
            &captured.runtime,
        )
        .unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "construction signature");
        projection
            .with_image(
                &RequestedImage::Whole,
                &mut work,
                |prepared, coordinates, work| {
                    let before = chords(&prepared, coordinates)?;
                    let mut unchanged = std::collections::BTreeMap::new();
                    let mut reversed = std::collections::BTreeMap::new();
                    for chord in &before {
                        for (port, point) in chord.ports.iter().zip(chord.rational_points()) {
                            unchanged.insert(*port, point.clone());
                            reversed.insert(*port, [
                                point[0].clone(),
                                ExactRational::zero().try_subtract(&point[1])?,
                            ]);
                        }
                    }
                    let (prepared, check) =
                        projection.check_construction(prepared, unchanged, work)?;
                    assert!(matches!(check, ConstructionCheck::Admitted(_)));
                    // Reflection retains all pairwise contacts and degree-two fan order.
                    // It exchanges the bounded source face with the wrong orientation.
                    let (prepared, check) =
                        projection.check_construction(prepared, reversed, work)?;
                    assert!(matches!(check, ConstructionCheck::SourceFeedback(_)));
                    assert!(
                        chords(&prepared, coordinates)?.iter().all(|chord| {
                            chord.rational_points().iter().all(|point| {
                                point[1].try_cmp(&ExactRational::zero()).unwrap().is_ge()
                            })
                        }),
                        "rejected construction coordinates never overwrite observations"
                    );
                    Ok(())
                },
            )
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn direct_comparison_admits_its_own_continuum_without_rejecting_empty_rows() {
        let source = Space::planar(Frame::Crs(crs_arc_static("EPSG:4978")));
        let target = Space::planar(Frame::Crs(crs_arc_static("EPSG:4326")));
        for (wkt, empty) in [
            (
                "POLYGON Z ((6371000 0 0,6371001 0 0,6371000 1 0,6371000 0 0))",
                false,
            ),
            ("POLYGON Z EMPTY", true),
        ] {
            let rows = ArrayRows::admit(
                Arc::new(GeometryArrayStorage::Mixed(vec![
                    crate::io::parse_wkt(wkt).unwrap(),
                ])),
                None,
                StorageLayout::LogicalRows,
            )
            .unwrap();
            // The captured render is identity; it cannot admit the different
            // group-to-group operation's height-dependent continuum.
            let captured = CapturedCoverage::capture(
                vec![CoverageBatch {
                    rows,
                    space: source.clone(),
                }],
                source.clone(),
            )
            .unwrap();
            let comparison =
                ComparisonProjection::new(&captured.groups[0], &target, &captured.runtime);
            if empty {
                assert!(comparison.is_ok(), "an empty row has no continuum to map");
            } else {
                let error = comparison
                    .err()
                    .expect("the direct geocentric map requires physical height");
                assert!(matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(
                        crate::geometry::GeometryErrorKind::Projection(_),
                    ),
                ));
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn failed_comparison_consumer_does_not_refund_charged_work() {
        let captured = chart_to_mercator("POLYGON((0 40,0.01 40.01,0 40.01,0 40))");
        let mut projection = ComparisonProjection::new_cartesian(
            &captured.groups[0],
            &captured.target,
            &captured.runtime,
        )
        .unwrap();
        projection.operation = SpaceShapeTransform::new_at(
            &captured.groups[0].space,
            captured.target.clone(),
            TransformOptions::default(),
            Some(1e6),
            true,
            Arc::clone(&captured.runtime),
        )
        .unwrap();
        let mut work = ExpansionBudget::new("coverage", "comparison proof");
        let mut charged = None;
        let result: Result<()> = projection.with_image(
            &RequestedImage::Whole,
            &mut work,
            |prepared, coordinates, work| {
                let chords = chords(&prepared.region, coordinates)?;
                let edge = chords
                    .iter()
                    .position(|chord| {
                        chord_has_original_root(&prepared, &captured.groups[0], chord, |root| {
                            matches!(root, RootSourceData::ChartEdge { points, .. }
                                    if oblique(points))
                        })
                        .unwrap()
                    })
                    .expect("the original oblique chart edge has a curved Mercator image");
                let before = work.used();
                let correction = projection.correct(
                    prepared,
                    vec![MappedSampleRequest::Curve {
                        edge,
                        near: ChordFraction {
                            parameter: ExactRational::from_f64(0.5),
                        },
                    }],
                    work,
                )?;
                assert!(correction.progress.geometry_changed());
                assert!(
                    work.used() > before,
                    "actual world-image source refinement remains charged"
                );
                charged = Some(work.used());
                Err(crate::error::ResourceError::SizeOverflow.into())
            },
        );
        let error = result.expect_err("the consumer supplied a real failure");
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Resource(crate::error::ResourceError::SizeOverflow),
        ));
        assert_eq!(
            work.used(),
            charged.expect("the native preparation reached its consumer")
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn nonlinear_original_progress_is_located_without_inserting_collinear_geometry() {
        let captured = chart_to_mercator("POLYGON((0 0,10 0,0 80,0 0))");
        let group = &captured.groups[0];
        let projection =
            ComparisonProjection::new(group, &captured.target, &captured.runtime).unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "derived comparison");
        projection
            .with_image(
                &RequestedImage::Whole,
                &mut work,
                |prepared, coordinates, work| {
                    let before = chords(&prepared, coordinates)?;
                    let (edge, chord) = before
                        .iter()
                        .enumerate()
                        .find(|(_, chord)| {
                            chord_has_original_root(&prepared, group, chord, |root| {
                                matches!(root, RootSourceData::ChartEdge { points, .. }
                                    if points.into_iter().all(|point| same_topological_coordinate(point.x, 0.0))
                                        && !same_topological_coordinate(points[0].y, points[1].y))
                            })
                            .unwrap()
                        })
                        .expect("the original meridian retains a named sampler");
                    let near = coordinates.map_sample_xy(Point::new_raw_xy(0.0, 60.0))?;
                    let target = SourceCurve::<GeodesicMetric>::new(
                        chord
                            .native_points()
                            .expect("this native sampler has finite endpoints"),
                        SourceArcContext::new(coordinates.target_domain(), None),
                    )?;
                    let seed = chord.station(target.projection_parameter(near)?)?;
                    let SourceLocationAttempt::Located(LocatedSource::Observed(located)) =
                        locate(&prepared, coordinates, chord, &[
                            ExactRational::from_f64(near.x),
                            ExactRational::from_f64(near.y),
                        ])?
                    else {
                        panic!("Mercator progress on an admitted meridian is monotone");
                    };
                    let located = located.selected;
                    assert_ne!(located.parameter.parameter(), seed.parameter());
                    assert_eq!(
                        sample(&prepared, chord, &located.parameter)?.point,
                        located.point
                    );
                    // One target ordinate step is this inverse's observable native
                    // resolution; the original source coordinate is independently 60°.
                    assert!((located.point.y - near.y).abs() <= near.y.next_up() - near.y);
                    let ProjectionCorrection {
                        prepared: after,
                        progress,
                    } = projection.correct(
                        prepared,
                        vec![MappedSampleRequest::Curve { edge, near }],
                        work,
                    )?;
                    assert!(
                        !progress.geometry_changed(),
                        "the meridian adds no target geometry"
                    );
                    assert_eq!(chords(&after, coordinates)?.len(), before.len());
                    Ok(())
                },
            )
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn identity_window_chords_keep_exact_containment_before_joint_noding() {
        use super::super::joint::{JointBuild, JointDrawing};
        use super::super::relation::PairSupportAttempt;
        let origin = 1e15;
        let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let shape = crate::io::parse_wkt(&format!(
            "POLYGON(({origin} -2,{} 1,{origin} 1,{origin} -2))",
            origin + 1.0,
        ))
        .unwrap();
        let captured = CapturedCoverage::capture(
            vec![CoverageBatch {
                rows: ArrayRows::admit(
                    Arc::new(GeometryArrayStorage::Mixed(vec![shape])),
                    None,
                    StorageLayout::LogicalRows,
                )
                .unwrap(),
                space: space.clone(),
            }],
            space,
        )
        .unwrap();
        let group = &captured.groups[0];
        let projection =
            ComparisonProjection::new(group, &captured.target, &captured.runtime).unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "comparison proof");
        projection
            .operation
            .coordinates
            .with_request(|coordinates| {
                coordinates.with_stable_selection(|| {
                    let context = SourceArcContext::<GeodesicMetric>::cartesian();
                    let precision = projection.operation.precision()?;
                    let selected = super::super::super::select_window_sources(
                        group.source.clone(),
                        &[crate::geometry::Bounds::new_raw(
                            origin,
                            0.0,
                            origin + 1.0,
                            0.5,
                        )],
                        CoordinateAxes::XY,
                        coordinates,
                        &context,
                        precision,
                        super::super::super::field_interest::FieldDemand::NodeAttributes,
                        &mut work,
                    )?;
                    let prepared: ProjectionImage<'_, '_, Point> = ProjectionImage::prepare(
                        selected,
                        &context,
                        precision,
                        &RequestedImage::Whole,
                        &mut work,
                    )?;
                    let mut intervals = chords(&prepared, coordinates)?;
                    assert!(
                        intervals.iter().any(|chord| matches!(
                            chord.sides,
                            ComparisonSides::Oriented { inside: [left, right], .. } if left != right
                        )),
                        "an actual areal boundary must retain its admitted target-side labels"
                    );
                    let fraction =
                        ExactRational::from_f64(2.0).try_quotient(&ExactRational::from_f64(3.0))?;
                    let cut = [
                        ExactRational::from_f64(origin).try_add(&fraction)?,
                        ExactRational::zero(),
                    ];
                    assert!(intervals.iter().any(|interval| {
                        matches!(&interval.geometry, NativeInputGeometry::Exact(points)
                        if points.contains(&cut))
                    }));
                    let JointBuild::Drawing(drawing) = JointDrawing::from_projection(
                        &super::super::joint::CarrierCuts::new(group),
                        &intervals,
                        &[],
                        Vec::new(),
                    )?
                    else {
                        panic!("Cartesian source windows require no angular subdivision");
                    };
                    let PairSupportAttempt::Admitted(support) = drawing.support(&[])? else {
                        panic!("the source window remains a coherent subset of its original");
                    };
                    let outside = |support: &super::super::relation::PairSupport| {
                        let [carrier, foreign] = &support.operands;
                        carrier.faces.iter().zip(&foreign.faces).any(|(&a, &b)| {
                            carrier.sets.count(a) == 0 && foreign.sets.count(b) != 0
                        })
                    };
                    assert!(
                        !outside(&support),
                        "a source restriction cannot escape its original polygon"
                    );
                    for interval in &mut intervals {
                        interval.geometry = NativeInputGeometry::Observed(
                            interval
                                .native_points()
                                .expect("the contrast publishes native witnesses"),
                        );
                    }
                    let JointBuild::Drawing(hinted) = JointDrawing::from_projection(
                        &super::super::joint::CarrierCuts::new(group),
                        &intervals,
                        &[],
                        Vec::new(),
                    )?
                    else {
                        panic!("the scalar countercase is still an ordinary planar drawing");
                    };
                    let PairSupportAttempt::Admitted(hinted) = hinted.support(&[])? else {
                        panic!("scalar hints produce a coherent but wrongly widened polygon");
                    };
                    assert!(
                        outside(&hinted),
                        "the countercase must exercise early absolute narrowing"
                    );
                    Ok(())
                })
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn identity_location_keeps_the_exact_original_fraction_across_an_absolute_plateau() {
        use crate::geometry::ExactDyadic;

        let origin = 1e15;
        let space = Space::planar(Frame::Crs(crs_arc_static("EPSG:3857")));
        let shape = crate::io::parse_wkt(&format!(
            "POLYGON(({origin} 0,{} 0,{} 1,{origin} 1,{origin} 0))",
            origin + 1.0,
            origin + 1.0,
        ))
        .unwrap();
        let rows = ArrayRows::admit(
            Arc::new(GeometryArrayStorage::Mixed(vec![shape])),
            None,
            StorageLayout::LogicalRows,
        )
        .unwrap();
        let captured = CapturedCoverage::capture(
            vec![CoverageBatch {
                rows,
                space: space.clone(),
            }],
            space,
        )
        .unwrap();
        let group = &captured.groups[0];
        let projection =
            ComparisonProjection::new(group, &captured.target, &captured.runtime).unwrap();
        let fraction =
            ExactRational::new(ExactDyadic::from_i64(2), ExactDyadic::from_i64(3)).unwrap();
        let point = [
            ExactRational::from_f64(origin).try_add(&fraction).unwrap(),
            ExactRational::zero(),
        ];
        let mut work = ExpansionBudget::for_input("coverage", "derived comparison");
        projection
            .with_image(
                &RequestedImage::Whole,
                &mut work,
                |prepared, coordinates, _| {
                    let intervals = chords(&prepared, coordinates)?;
                    let chord = intervals
                        .iter()
                        .find(|chord| {
                            chord_has_original_root(&prepared, group, chord, |root| {
                                matches!(root, RootSourceData::PlanarEdge(points)
                                    if points.map(|point| point.xy()) == [XY::new(origin, 0.0), XY::new(origin + 1.0, 0.0)])
                            })
                            .unwrap()
                        })
                        .expect("the current bottom edge retains its original root");
                    let SourceLocationAttempt::Located(
                        location @ LocatedSource::CartesianIdentity { .. },
                    ) = locate(&prepared, coordinates, chord, &point)?
                    else {
                        panic!("a Cartesian coordinate identity has an exact geometric inverse");
                    };
                    let LocatedSource::CartesianIdentity { point: located, .. } = &location else {
                        unreachable!()
                    };
                    assert!(located[0].try_cmp(&point[0])?.is_eq());
                    assert_eq!(located[0].round()?, origin + 0.625);
                    let roots = original_locations(&prepared, chord, &location)?.roots;
                    assert!(
                        roots.iter().any(|root| root.parameter == fraction),
                        "the independent original Root clock retains its exact two-thirds station"
                    );
                    Ok(())
                },
            )
            .unwrap();
    }

    #[rstest::rstest]
    #[case::identity("EPSG:3857", "EPSG:3857", 1.0)]
    #[case::identity_large("EPSG:3857", "EPSG:3857", 2.0_f64.powi(60))]
    #[case::affine_units(
        "+proj=eqc +R=6371000 +units=ft +type=crs",
        "+proj=eqc +R=6371000 +units=m +type=crs",
        1.0
    )]
    #[case::affine_units_large(
        "+proj=eqc +R=6371000 +units=ft +type=crs",
        "+proj=eqc +R=6371000 +units=m +type=crs",
        2.0_f64.powi(60)
    )]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn exact_restriction_locations_use_paired_endpoints_not_rounded_parameter_limits(
        #[case] source_crs: &'static str,
        #[case] target_crs: &'static str,
        #[case] scale: f64,
    ) {
        let source = Space::planar(Frame::Crs(crs_arc_static(source_crs)));
        let target = Space::planar(Frame::Crs(crs_arc_static(target_crs)));
        let captured = CapturedCoverage::capture(
            vec![CoverageBatch {
                rows: ArrayRows::admit(
                    Arc::new(GeometryArrayStorage::Mixed(vec![
                        crate::io::parse_wkt(&format!(
                            "POLYGON((0 0,{} {scale},0 {},0 0))",
                            3.0 * scale,
                            2.0 * scale,
                        ))
                        .unwrap(),
                    ])),
                    None,
                    StorageLayout::LogicalRows,
                )
                .unwrap(),
                space: source,
            }],
            target,
        )
        .unwrap();
        let group = &captured.groups[0];
        let projection =
            ComparisonProjection::new_cartesian(group, &captured.target, &captured.runtime)
                .unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "comparison proof");
        projection
            .operation
            .coordinates
            .with_request(|coordinates| {
                coordinates.with_stable_selection(|| {
                    let context = SourceArcContext::<GeodesicMetric>::cartesian();
                    let precision = projection.operation.precision()?;
                    let OriginalSource::Planar(source) = &group.source else {
                        unreachable!("the fixture uses a Cartesian original");
                    };
                    let window = super::super::super::window::WindowSource::build_windows(
                        std::sync::Arc::clone(source),
                        &[crate::geometry::Bounds::new_raw(
                            0.0,
                            0.0,
                            scale,
                            2.0 * scale,
                        )],
                        &source.conversion_selection(),
                    )?;
                    let layout = window.selected_layout();
                    let selected = super::super::super::SelectedRegionSource::PlanarWindow(
                        super::super::super::select_window_source(
                            window,
                            layout,
                            CoordinateAxes::XY,
                            coordinates,
                            super::super::super::field_interest::FieldDemand::NodeAttributes,
                        )?,
                    );
                    let prepared: ProjectionImage<'_, '_, WorldPosition> =
                        ProjectionImage::prepare(
                            selected,
                            &context,
                            precision,
                            &RequestedImage::Whole,
                            &mut work,
                        )?;
                    let intervals = chords(&prepared, coordinates)?;
                    let chord = intervals
                        .iter()
                        .find(|chord| {
                            chord_has_original_root(&prepared, group, chord, |root| {
                                matches!(root, RootSourceData::PlanarEdge(points)
                                    if points.map(|point| point.xy()) == [XY::new(0.0, 0.0), XY::new(3.0 * scale, scale)])
                            })
                            .unwrap()
                        })
                        .expect("the restricted original sloping edge retains its root");
                    let (source, target) = match &chord.geometry {
                        NativeInputGeometry::Exact(points) => (points, points),
                        NativeInputGeometry::Conditioned { source, exact, .. } => (source, exact),
                        NativeInputGeometry::Observed(_)
                        | NativeInputGeometry::RationalObserved(_) => {
                            panic!("identity and complete affine maps retain exact endpoints")
                        },
                    };
                    let third = ExactRational::one().try_quotient(&ExactRational::from_f64(3.0))?;
                    let source_scale = ExactRational::from_f64(scale);
                    let cut = [source_scale.clone(), source_scale.try_product(&third)?];
                    assert!(source.contains(&cut));
                    let half = ExactRational::from_f64(0.5);
                    let sixth = ExactRational::one().try_quotient(&ExactRational::from_f64(6.0))?;
                    for (near, expected_source, expected_parameter) in [
                        (
                            interpolate_rational_segment(target, &half)?,
                            [
                                source_scale.try_product(&half)?,
                                source_scale.try_product(&sixth)?,
                            ],
                            sixth,
                        ),
                        (
                            target[source.iter().position(|point| point == &cut).unwrap()].clone(),
                            cut,
                            third,
                        ),
                    ] {
                        let SourceLocationAttempt::Located(location) =
                            locate(&prepared, coordinates, chord, &near)?
                        else {
                            panic!("an exact affine restriction needs no numerical inverse");
                        };
                        match &location {
                            LocatedSource::CartesianIdentity { point, .. } => {
                                assert_eq!(point, &expected_source);
                            },
                            LocatedSource::CartesianAffine { source, target, .. } => {
                                assert_eq!(source, &expected_source);
                                assert_eq!(target, &near);
                            },
                            LocatedSource::Observed(_)
                            | LocatedSource::CartesianObserved { .. } => {
                                panic!(
                                    "rounded station labels cannot replace exact source geometry"
                                )
                            },
                        }
                        let fraction = project_rational_segment(source, &expected_source)?;
                        let [start, end] = chord
                            .parameters
                            .each_ref()
                            .map(SourceSampleParameter::parameter);
                        let current =
                            start.try_add(&end.try_subtract(start)?.try_product(&fraction)?)?;
                        assert_eq!(
                            location.parameter(),
                            current,
                            "the location retains its current sampler's own clock"
                        );
                        let originals = original_locations(&prepared, chord, &location)?.roots;
                        assert!(!originals.is_empty());
                        for original in originals {
                            assert_eq!(original.parameter, expected_parameter);
                        }
                    }
                    Ok(())
                })
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn affine_comparison_preserves_a_positive_face_and_original_fraction_on_a_native_plateau() {
        use super::super::joint::{JointBuild, JointDrawing};
        use super::super::relation::PairSupportAttempt;

        let left = 7e19_f64.next_up();
        let right = left.next_up();
        let observed = left * 0.3048;
        assert_eq!(observed, right * 0.3048);
        let source = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=eqc +R=6371000 +units=ft +type=crs",
        )));
        let target = Space::planar(Frame::Crs(crs_arc_static(
            "+proj=eqc +R=6371000 +units=m +type=crs",
        )));
        let rows = |text: &str| {
            ArrayRows::admit(
                Arc::new(GeometryArrayStorage::Mixed(vec![
                    crate::io::parse_wkt(text).unwrap(),
                ])),
                None,
                StorageLayout::LogicalRows,
            )
            .unwrap()
        };
        let captured = CapturedCoverage::capture(
            vec![
                CoverageBatch {
                    rows: rows(&format!(
                        "POLYGON(({} -1,{} -1,{} 1,{} 1,{} -1))",
                        observed - 16384.0,
                        observed + 16384.0,
                        observed + 16384.0,
                        observed - 16384.0,
                        observed - 16384.0,
                    )),
                    space: target.clone(),
                },
                CoverageBatch {
                    rows: rows(&format!(
                        "POLYGON(({left} 0,{right} 0,{right} 1,{left} 1,{left} 0))"
                    )),
                    space: source,
                },
            ],
            target,
        )
        .unwrap();
        let carrier = &captured.groups[0];
        let foreign = &captured.groups[1];
        let projection =
            ComparisonProjection::new_cartesian(foreign, &carrier.space, &captured.runtime)
                .unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "derived comparison");
        projection
            .with_image(
                &RequestedImage::Whole,
                &mut work,
                |prepared, coordinates, _| {
                    assert!(!coordinates.is_coordinate_identity());
                    let intervals = chords(&prepared, coordinates)?;
                    let chord = intervals
                        .iter()
                        .find(|chord| {
                            chord_has_original_root(&prepared, foreign, chord, |root| {
                                matches!(root, RootSourceData::PlanarEdge(points)
                                    if points.map(|point| point.xy()) == [XY::new(left, 0.0), XY::new(right, 0.0)])
                            })
                            .unwrap()
                        })
                        .expect("the original bottom edge retains its source direction");
                    let NativeInputGeometry::Conditioned { exact, .. } = &chord.geometry else {
                        panic!("the complete unit conversion must retain affine ancestry");
                    };
                    let observed = chord
                        .native_points()
                        .expect("the nomination witnesses are finite");
                    assert_eq!(observed[0].x, observed[1].x);
                    assert!(exact[0][0].try_cmp(&exact[1][0])?.is_ne());
                    let half = ExactRational::from_f64(0.5);
                    let near = interpolate_rational_segment(exact, &half)?;
                    let SourceLocationAttempt::Located(
                        location @ LocatedSource::CartesianAffine { .. },
                    ) = locate(&prepared, coordinates, chord, &near)?
                    else {
                        panic!("a nondegenerate affine carrier has exact geometric progress");
                    };
                    assert_eq!(location.parameter(), half);
                    let LocatedSource::CartesianAffine { source, target, .. } = &location else {
                        unreachable!();
                    };
                    assert_ne!(
                        source[0], target[0],
                        "source and target units remain distinct"
                    );
                    assert_eq!(target, &near);
                    let roots = original_locations(&prepared, chord, &location)?.roots;
                    assert!(roots.iter().all(|root| root.parameter == half));
                    assert!(!roots.is_empty());
                    let JointBuild::Drawing(drawing) = JointDrawing::from_projection(
                        &super::super::joint::CarrierCuts::new(carrier),
                        &intervals,
                        &[],
                        Vec::new(),
                    )?
                    else {
                        panic!("Cartesian comparison needs no angular subdivision");
                    };
                    let PairSupportAttempt::Admitted(support) = drawing.support(&[])? else {
                        panic!("nested affine rectangles have coherent source-side support");
                    };
                    let [carrier, foreign] = &support.operands;
                    assert!(
                        carrier.faces.iter().zip(&foreign.faces).any(|(&a, &b)| {
                            carrier.sets.count(a) != 0 && foreign.sets.count(b) != 0
                        }),
                        "positive original overlap cannot disappear on an absolute output plateau",
                    );
                    Ok(())
                },
            )
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn empty_comparison_feedback_preserves_the_actual_source_image() {
        let captured = chart_to_mercator("POLYGON((0 0,10 0,10 10,0 0))");
        let group = &captured.groups[0];
        let projection =
            ComparisonProjection::new(group, &captured.target, &captured.runtime).unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "empty comparison feedback");
        projection
            .with_image(
                &RequestedImage::Whole,
                &mut work,
                |prepared, coordinates, work| {
                    let before = chords(&prepared.region, coordinates)?;
                    let before = before
                        .iter()
                        .map(|chord| (chord.span, chord.ports, chord.rational_points()))
                        .collect::<Vec<_>>();
                    let correction = projection.correct(prepared, Vec::new(), work)?;
                    assert!(!correction.progress.advanced());
                    let after = chords(&correction.prepared.region, coordinates)?;
                    let after = after
                        .iter()
                        .map(|chord| (chord.span, chord.ports, chord.rational_points()))
                        .collect::<Vec<_>>();
                    assert_eq!(
                        after, before,
                        "an empty nomination cannot resample the source"
                    );
                    Ok(())
                },
            )
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn current_chart_interior_contact_lends_its_actual_original_native_uses() {
        let captured = chart_to_mercator("POLYGON((0 0,10 0,10 10,0 0))");
        let group = &captured.groups[0];
        let projection =
            ComparisonProjection::new(group, &captured.target, &captured.runtime).unwrap();
        projection
            .with_image(
                &RequestedImage::Whole,
                &mut ExpansionBudget::for_input("coverage", "Chart contact ancestry"),
                |prepared, coordinates, _| {
                    let intervals = chords(&prepared.region, coordinates)?;
                    let chord = intervals
                        .iter()
                        .find(|chord| {
                            chord_has_original_root(&prepared, group, chord, |root| {
                                matches!(root, RootSourceData::ChartEdge { points, .. }
                                    if oblique(points))
                            })
                            .unwrap()
                        })
                        .expect("the current sampler retains the original diagonal");
                    let parameter = chord.station(0.5)?;
                    let point = sample(&prepared, chord, &parameter)?.point;
                    let near = [
                        ExactRational::from_f64(point.x),
                        ExactRational::from_f64(point.y),
                    ];
                    let SourceLocationAttempt::Located(location) =
                        locate(&prepared, coordinates, chord, &near)?
                    else {
                        panic!("the actual source sample must locate on its own sampler");
                    };
                    let originals = original_chart_sample_locations(
                        &prepared.region,
                        &group.source,
                        chord,
                        &location,
                    )?
                    .expect("the source owner must lend complete original native uses");
                    assert!(originals.iter().any(|address| matches!(
                        address,
                        super::super::super::source_location::OriginalGeometryLocation::NativeSpan {
                            parameter, ..
                        } if !parameter.is_zero() && !parameter.is_one()
                    )));
                    Ok(())
                },
            )
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native CRS construction")]
    fn derived_contact_feedback_samples_the_original_curve_on_the_held_operation() {
        let captured = chart_to_mercator("POLYGON((0 0,10 0,10 10,0 0))");
        let group = &captured.groups[0];
        let projection =
            ComparisonProjection::new(group, &captured.target, &captured.runtime).unwrap();
        let mut work = ExpansionBudget::for_input("coverage", "derived comparison");
        projection
            .with_image(
                &RequestedImage::Whole,
                &mut work,
                |prepared, coordinates, work| {
                    let before = chords(&prepared, coordinates)?;
                    let (edge, chord) = before
                        .iter()
                        .enumerate()
                        .find(|(_, chord)| {
                            chord_has_original_root(&prepared, group, chord, |root| {
                                matches!(root, RootSourceData::ChartEdge { points, .. }
                                    if oblique(points))
                            }).unwrap()
                        })
                        .expect("the original diagonal has a mapped interval");
                    let parameter = chord.station(0.5)?;
                    let near = sample(&prepared, chord, &parameter)?.point;
                    let ends = chord
                        .native_points()
                        .expect("the actual diagonal has finite target endpoints");
                    assert_ne!(
                        near.y,
                        ends[0].y.midpoint(ends[1].y),
                        "the selected source station must distinguish the curved image from its chord"
                    );
                    let corrected = projection.correct(
                        prepared,
                        vec![MappedSampleRequest::Curve { edge, near }],
                        work,
                    )?;
                    assert!(corrected.progress.advanced());
                    assert!(corrected.progress.geometry_changed());
                    let prepared = corrected.prepared;
                    let after = chords(&prepared, coordinates)?;
                    assert!(after.len() > before.len());
                    assert!(
                        after
                            .iter()
                            .flat_map(|chord| chord.native_points().expect("native finite sampler"))
                            .any(|point| point == near),
                        "feedback must use an actual original-curve image, not a chord midpoint"
                    );
                    Ok(())
                },
            )
            .unwrap();
    }
}
