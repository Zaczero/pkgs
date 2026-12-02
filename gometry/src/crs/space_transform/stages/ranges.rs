//! Directional coordinate images and actual-reader native grid-window ranges.
//!
//! A successful range covers finite outputs of this same phase. It does not
//! establish that the complete operation is defined or continuous on selected
//! original support, nor that another source position follows this phase.

use super::grid::{constant_horizontal_field, horizontal_field, unshifted_longitude_copy};
use super::grid_trace::WindowTraces;
use super::linear::source_box_input;
use super::{Backend, Stage, StageProgram};
use crate::crs::{
    CoordinateObservation, GridActivation, GridInterpolation, GridInverseRule, GridLookupFrame,
    GridPhase, GridPhaseState, GridSupportStatus, GridView, InspectionOutcome, NativePhaseMap,
    NativeStage, ProjDirection, SpaceCoordinateRequest, StageEvent, StageFamily,
};
use crate::error::Result;
use crate::geometry::interval::Interval;
use crate::geometry::{Bounds, ExactRational, Point};

/// A complete effective-window range, before native wrapper finalization.
///
/// `image` includes the interpolated field's evaluation noise, ordered addition
/// to the lookup input, and the complete kernel's XY offset. Domain, continuity
/// and contraction remain with the complete kernel facts, not this image.
pub(crate) struct GridWindowRange {
    pub(crate) image: [Interval; 2],
    /// Whether this window's main and auxiliary phases leave Z/time unchanged.
    pub(crate) ancillary_preserved: bool,
}

/// Complete finite-success result of one fixed native grid occurrence.
#[expect(
    clippy::large_enum_variant,
    reason = "range evidence is consumed by the stage walk; boxing it would allocate for each successful window"
)]
pub(super) enum GridKernelFacts {
    /// Every effective stratum is Outside; no reader/resource failure is omitted.
    Empty,
    Range(GridKernelRange),
}

/// Range, backward arithmetic and total-domain evidence have separate authority.
pub(super) struct GridKernelRange {
    pub(super) range: GridWindowRange,
    pub(super) cover: GridPreimage,
    pub(super) domain_admitted: bool,
    pub(super) regular: bool,
    /// Qualified ordinary execution succeeds before native retry/fallback.
    /// Inverse geometric support alone does not establish this.
    pub(super) ordinary_success: bool,
    /// Complete kernel's exact geometric translation, including offset/direction.
    /// Native evaluation/iteration noise remains exclusively in the range.
    pub(super) constant_bank: Option<[ExactRational; 2]>,
}

/// Outer preimage using the actual complete lookup/iteration field enclosure.
pub(super) enum GridPreimage {
    Forward {
        field: [Interval; 2],
        offset: [f64; 2],
    },
    Correction {
        field: [Interval; 2],
        offset: [f64; 2],
    },
    Iterative {
        field: [Interval; 2],
        offset: [f64; 2],
        roundoff: f64,
    },
}

impl GridPreimage {
    /// Retain native addition/subtraction narrowing independently of field noise.
    pub(super) fn source_cover(&self, target: [Interval; 2]) -> [Interval; 2] {
        let unround = |range: Interval| {
            Interval::from_bounds(range.lower().next_down(), range.upper().next_up())
        };
        let [x, y] = target;
        match *self {
            Self::Forward {
                field: [fx, fy],
                offset: [ox, oy],
            } => {
                let cover = |target, field, offset| {
                    unround(unround(target).sub(Interval::exact(offset))).sub(field)
                };
                [cover(x, fx, ox), cover(y, fy, oy)]
            },
            Self::Correction {
                field: [fx, fy],
                offset: [ox, oy],
            } => {
                let cover = |target, field, offset| {
                    unround(unround(target).add(field)).add(Interval::exact(offset))
                };
                [cover(x, fx, ox), cover(y, fy, oy)]
            },
            Self::Iterative {
                field: [fx, fy],
                offset: [ox, oy],
                roundoff,
            } => {
                let margin = Interval::from_bounds(-roundoff, roundoff);
                let cover = |target: Interval, field, offset| {
                    unround(target.add(field).add(margin)).add(Interval::exact(offset))
                };
                [cover(x, fx, ox), cover(y, fy, oy)]
            },
        }
    }
}

/// The same effective-cell fold serves forward maps and inverse lookup fields.
#[derive(Clone, Copy)]
enum GridWindowOutput {
    Forward([f64; 2]),
    Correction,
}

/// Finite-success coverage of the inspected grid window.
#[expect(
    clippy::large_enum_variant,
    reason = "lookup facts are returned once and consumed directly without heap allocation"
)]
enum GridWindowCover {
    Unavailable,
    Empty,
    Bounded(EffectiveGridWindow),
}

/// Copied lookup facts; no native reader or alternate point executor survives.
struct EffectiveGridWindow {
    image: [Interval; 2],
    field: [Interval; 2],
    derivative: [[Interval; 2]; 2],
    lipschitz: Option<f64>,
    ancillary_preserved: bool,
    inverse_rule: Option<GridInverseRule>,
    geographic: bool,
    /// Native inverse iterations translate relative reader coordinates.
    arithmetic_scale: f64,
    /// Infinity-norm interpolation noise, independent of geometric derivatives.
    evaluation_error: f64,
    /// Outside strata invalidate total-domain admission, not finite-success range.
    domain_admitted: bool,
    constant: Option<[ExactRational; 2]>,
}

impl EffectiveGridWindow {
    /// Publish a directly evaluated forward or one-correction lookup range.
    /// The caller admits the inverse family and its longitude window first.
    fn direct_kernel(self, offset: [f64; 2], inverse: bool) -> Result<GridKernelFacts> {
        let constant_bank = constant_translation(self.constant.as_ref(), offset, inverse)?;
        let cover = if inverse {
            GridPreimage::Correction {
                field: self.field,
                offset,
            }
        } else {
            GridPreimage::Forward {
                field: self.field,
                offset,
            }
        };
        let domain_admitted = self.domain_admitted;
        let regular = domain_admitted && self.lipschitz.is_some_and(|bound| bound < 1.0);
        let constant_bank = self.ancillary_preserved.then_some(constant_bank).flatten();
        Ok(GridKernelFacts::Range(GridKernelRange {
            range: self.into_range(),
            cover,
            domain_admitted,
            regular,
            ordinary_success: domain_admitted,
            constant_bank,
        }))
    }

    fn into_range(self) -> GridWindowRange {
        GridWindowRange {
            image: self.image,
            ancillary_preserved: self.ancillary_preserved,
        }
    }
}

/// Fixed-family directional XY support, independent of modeled map handedness.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CoordinateBoxDomain {
    /// The complete box lies in the supported family's directional XY domain.
    /// Native numerical execution remains fallible. Physical-height-dependent
    /// input, original-field execution and target-Space interpretation are
    /// separate boundaries.
    AdmittedXY,
    /// The finite-success range supplies no total-domain conclusion.
    Unresolved,
}

/// Finite-success containment and optional geometric affine/deformation authority.
///
/// Handedness composes nonsingular XY affines with family-owned injective banks:
/// continuous contractive grid displacements, their contained native inverse
/// families, and supported projection branches. It concerns the geometric map,
/// not its binary64 publication or target-Space interpretation.
/// A polar outer image can include a coordinate pole without a literal
/// longitude-bank reversal; physical common-map admission is issued separately.
pub(crate) struct CoordinateBoxImage<'map> {
    pub(crate) image: [Interval; 2],
    pub(crate) geometric_reversed: Option<bool>,
    pub(crate) domain: CoordinateBoxDomain,
    /// Keep the originating query borrow without another unused target copy.
    /// Actual domain/readmission authority remains with the held request.
    _scope: std::marker::PhantomData<&'map ()>,
}

impl CoordinateBoxImage<'_> {
    /// Copy ordinary numerical-domain facts, retaining optional bank handedness.
    /// Original source and target-Space admission remain independent.
    pub(super) fn from_ordinary_path(
        path: &super::path::DirectionalPath<'_>,
    ) -> Result<Option<Self>> {
        if !path.ordinary_success() {
            return Ok(None);
        }
        let Some(super::path::DirectionalImage {
            bounds: image,
            reversed: geometric_reversed,
            domain_admitted: true,
        }) = path.image()?
        else {
            return Ok(None);
        };
        Ok(finite_xy(image).then_some(Self {
            image: [image[0], image[1]],
            geometric_reversed,
            domain: CoordinateBoxDomain::AdmittedXY,
            _scope: std::marker::PhantomData,
        }))
    }
}

/// Full longitude sheet with physical normal latitude bounded at its poles.
/// Sampler ingress-sheet eligibility belongs to the requesting source owner.
fn principal_normal_box(
    frame: crate::geographic::GeographicFrame,
    normal: [f64; 4],
) -> Option<Bounds> {
    let [_, south, _, north] = normal;
    let pole = std::f64::consts::FRAC_PI_2;
    if !normal.iter().all(|value| value.is_finite()) || south > north {
        return None;
    }
    let (south, north) = (south.max(-pole), north.min(pole));
    if south > north {
        return None;
    }
    let latitude = |value: f64| {
        frame.latitude_unit().degrees_to_native(value.to_degrees())
            * frame.latitude_orientation_sign()
    };
    let [first, last] = [latitude(south), latitude(north)];
    Some(Bounds::new_raw(
        -frame.longitude().half_period(),
        first.min(last).next_down().max(-frame.pole()),
        frame.longitude().half_period(),
        first.max(last).next_up().min(frame.pole()),
    ))
}

impl<'request> SpaceCoordinateRequest<'request> {
    /// Express a complete normal-sphere rectangle in one actual input bank.
    ///
    /// Normal coordinates are Greenwich/north-positive radians, not literal
    /// source XY. This adapter uses this operation's resolved geographic frame.
    /// The caller must separately establish that the sampler uses this bank:
    /// physical normal bounds alone do not constrain stored endpoint aliases.
    /// Wide, polar and bank-crossing rectangles remain unavailable here.
    pub(crate) fn normal_sphere_source_box(&self, normal: [f64; 4]) -> Option<Bounds> {
        let crate::geometry::TopologyDomain::Spherical(frame) = self.source_domain() else {
            return None;
        };
        if !self.is_coordinate_identity() && self.source_geographic_frame() != Some(frame) {
            return None;
        }
        let [west, south, east, north] = normal;
        if !normal.iter().all(|coordinate| coordinate.is_finite())
            || south <= -std::f64::consts::FRAC_PI_2
            || north >= std::f64::consts::FRAC_PI_2
            || south > north
        {
            return None;
        }
        let east = if east < west {
            east + std::f64::consts::TAU
        } else {
            east
        };
        if east - west >= std::f64::consts::PI {
            return None;
        }
        let center = frame
            .point_from_geodesic(Point::new_raw_xy(
                west.midpoint(east).to_degrees(),
                south.midpoint(north).to_degrees(),
            ))
            .ok()?;
        let corners = [(west, south), (east, north)].map(|(longitude, latitude)| {
            frame
                .point_from_geodesic_in_lifted_chart(
                    Point::new_raw_xy(longitude.to_degrees(), latitude.to_degrees()),
                    center.x,
                )
                .ok()
        });
        let [Some(first), Some(last)] = corners else {
            return None;
        };
        let lower = |a: f64, b: f64| a.min(b).next_down().next_down();
        let upper = |a: f64, b: f64| a.max(b).next_up().next_up();
        let bounds = Bounds::new_raw(
            lower(first.x, last.x),
            lower(first.y, last.y),
            upper(first.x, last.x),
            upper(first.y, last.y),
        );
        frame
            .bounds_certify_ordinary_support(bounds)
            .then_some(bounds)
    }

    /// Cover a polar normal-sphere piece on this request's complete principal sheet.
    ///
    /// This actual polar-family alternative includes a represented pole or full
    /// longitude band. The source owner must establish that its sampler uses
    /// this ingress sheet; the cover issues no literal alias equality or field
    /// contributor authority. Native inspection errors remain real errors.
    pub(crate) fn polar_normal_source_box(&self, normal: [f64; 4]) -> Result<Option<Bounds>> {
        let crate::geometry::TopologyDomain::Spherical(frame) = self.source_domain() else {
            return Ok(None);
        };
        if self.source_geographic_frame() != Some(frame) || !self.polar_forward_range()? {
            return Ok(None);
        }
        if let Some(bounds) = self.normal_sphere_source_box(normal) {
            return Ok(Some(bounds));
        }
        Ok(principal_normal_box(frame, normal))
    }

    /// Enclose a complete physical normal piece on the source principal sheet,
    /// including its pole and periodic cut.
    ///
    /// The actual selected-source provider must supply a law on this enclosure.
    /// This returns only an outer coordinate cover, never admission of its hull.
    /// The source owner still establishes that its sampler uses this principal
    /// ingress sheet; independent original field spellings need their own covers.
    pub(crate) fn angular_normal_source_box(&self, normal: [f64; 4]) -> Option<Bounds> {
        let crate::geometry::TopologyDomain::Spherical(frame) = self.source_domain() else {
            return None;
        };
        if !self.is_coordinate_identity() && self.source_geographic_frame() != Some(frame) {
            return None;
        }
        if let Some(bounds) = self.normal_sphere_source_box(normal) {
            return Some(bounds);
        }
        principal_normal_box(frame, normal)
    }

    /// Enclose finite coordinate images of a complete source-coordinate box.
    ///
    /// The seed is an authentic source record, retained through actual whole
    /// execution. The box carries only XY: a height-dependent map, unqualified
    /// adaptive selection, an unresolved nonlinear prefix, or an unavailable range
    /// returns `None`. No source point is admitted by this capability.
    ///
    /// Success bounds finite successful images on this held operation. It does
    /// not assert that every source point executes successfully, that the map is
    /// continuous/injective, or that a geometric curve stays in the supplied
    /// box. The original-source controller owns those separate facts.
    pub(crate) fn coordinate_box_image(
        &self,
        source: Bounds,
        seed: Point,
    ) -> Result<Option<crate::crs::CoordinateBoxImage<'_>>> {
        let Some(input) = self.coordinate_box_image_input(source, seed)? else {
            return Ok(None);
        };
        if self.is_coordinate_identity() {
            return Ok(Some(self.identity_box_image(input)));
        }
        let observation = self.observe_sample(seed)?;
        self.box_image_from_observation(source, input, &observation)
    }

    /// Enclose a complete source box using an authentic successful source probe.
    ///
    /// The observation must belong to this exact held request with a live policy
    /// receipt. Its original record supplies the same ingress eligibility as the
    /// seed-based entry. No coordinate execution or trace copy occurs here;
    /// existing family and actual-reader range inspection supplies the image.
    /// Failed source probes cannot enter this successful-observation interface.
    ///
    /// The caller still owns source-curve containment and whole-support/common-
    /// bank admission. A borrowed image is not another source observation or
    /// permission to ignore nodata, native failures or material transitions.
    pub(crate) fn coordinate_box_image_observed<'map>(
        &'map self,
        source: Bounds,
        observation: &CoordinateObservation<'map, 'request>,
    ) -> Result<Option<crate::crs::CoordinateBoxImage<'map>>> {
        if !observation.check_request(self)? {
            return Ok(None);
        }
        let Some(input) = self.coordinate_box_image_input(source, observation.source())? else {
            return Ok(None);
        };
        if self.is_coordinate_identity() {
            return Ok(Some(self.identity_box_image(input)));
        }
        self.box_image_from_observation(source, input, observation)
    }

    /// Shared box/sheet eligibility, before optional seed execution.
    fn coordinate_box_image_input(
        &self,
        source: Bounds,
        seed: Point,
    ) -> Result<Option<[Interval; 4]>> {
        let input = source_box_input(source);
        if !finite_xy(input) {
            return Ok(None);
        }
        if self.is_coordinate_identity() {
            // The actual identity owner has literal ingress. Coordinate
            // transport does not qualify a physical chart or source region.
            return Ok(Some(input));
        }
        if !self.can_observe_subdivision_source(seed)? {
            return Ok(None);
        }
        if !self
            .source_coordinate_sheet()
            .keeps_longitude_endpoints([source.minx(), source.maxx()])?
            && !self.polar_forward_range()?
        {
            return Ok(None);
        }
        Ok(Some(input))
    }

    /// Literal identity transport needs no seed observation or region admission.
    fn identity_box_image(&self, input: [Interval; 4]) -> CoordinateBoxImage<'_> {
        CoordinateBoxImage {
            image: [input[0], input[1]],
            geometric_reversed: self.identity_box_regularity(Bounds::new_raw(
                input[0].lower(),
                input[1].lower(),
                input[0].upper(),
                input[1].upper(),
            )),
            domain: CoordinateBoxDomain::AdmittedXY,
            _scope: std::marker::PhantomData,
        }
    }

    /// Ordinary geometric bank credit remains distinct from literal transport.
    pub(super) fn identity_box_regularity(&self, source: Bounds) -> Option<bool> {
        use crate::geometry::TopologyDomain;
        if matches!(self.source_domain(), TopologyDomain::Cartesian)
            && matches!(self.target_domain(), TopologyDomain::Cartesian)
        {
            return Some(false);
        }
        let frame = match self.source_domain() {
            TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => Some(frame),
            TopologyDomain::Cartesian => self.source_geographic_frame(),
        };
        frame
            .is_none_or(|frame| frame.bounds_certify_ordinary_support(source))
            .then_some(false)
    }

    /// One fixed/native family range owner shared by both request entry points.
    fn box_image_from_observation<'map>(
        &'map self,
        source: Bounds,
        input: [Interval; 4],
        observation: &CoordinateObservation<'map, 'request>,
    ) -> Result<Option<CoordinateBoxImage<'map>>> {
        if let Some(bounds) = self.raw_mercator_box(source) {
            return Ok(Some(CoordinateBoxImage {
                image: [
                    Interval::from_bounds(bounds.minx(), bounds.maxx()),
                    Interval::from_bounds(bounds.miny(), bounds.maxy()),
                ],
                geometric_reversed: Some(false),
                domain: CoordinateBoxDomain::AdmittedXY,
                _scope: std::marker::PhantomData,
            }));
        }
        if let Some(bounds) = self
            .in_core_operation()
            .and_then(|operation| operation.regular_inverse_geographic_box(source))
        {
            return Ok(Some(CoordinateBoxImage {
                image: [
                    Interval::from_bounds(bounds.minx(), bounds.maxx()),
                    Interval::from_bounds(bounds.miny(), bounds.maxy()),
                ],
                geometric_reversed: Some(false),
                domain: CoordinateBoxDomain::AdmittedXY,
                _scope: std::marker::PhantomData,
            }));
        }
        if let Some(image) = self.local_box_image(source) {
            return Ok(Some(CoordinateBoxImage {
                image: image.xy,
                geometric_reversed: image.reversed,
                domain: if image.domain_admitted {
                    CoordinateBoxDomain::AdmittedXY
                } else {
                    CoordinateBoxDomain::Unresolved
                },
                _scope: std::marker::PhantomData,
            }));
        }
        let image = StageProgram::capture(self)?.coordinate_box_image(input, observation)?;
        if image
            .as_ref()
            .is_none_or(|image| image.domain == CoordinateBoxDomain::Unresolved)
            && let Some(branch) = self.observed_coordinate_branch(observation)?
        {
            // The shared ingress validator established this complete finite
            // native coordinate product. Nomination and ordinary execution are
            // still proved by the branch owner, not by its seed or this box.
            let product = super::linear::NativeInputProduct::new([
                input[0].lower(),
                input[1].lower(),
                input[0].upper(),
                input[1].upper(),
            ]);
            if let Some(ordinary) = branch.ordinary_image(product)? {
                return Ok(Some(ordinary));
            }
        }
        Ok(image)
    }
}

impl<'map> StageProgram<'map, '_> {
    fn coordinate_box_image(
        &self,
        input: [Interval; 4],
        observation: &CoordinateObservation<'_, '_>,
    ) -> Result<Option<CoordinateBoxImage<'map>>> {
        if !matches!(&self.backend, Backend::Native { .. }) {
            return Ok(match &self.backend {
                Backend::Identity => Some(CoordinateBoxImage {
                    image: [input[0], input[1]],
                    geometric_reversed: Some(false),
                    domain: CoordinateBoxDomain::Unresolved,
                    _scope: std::marker::PhantomData,
                }),
                Backend::Local | Backend::Native { .. } => None,
            });
        }
        let Some(path) = self.directional_path(input, Some(observation))? else {
            return Ok(None);
        };
        let Some(super::path::DirectionalImage {
            bounds,
            reversed,
            domain_admitted,
        }) = path.image()?
        else {
            return Ok(None);
        };
        Ok(finite_xy(bounds).then_some(CoordinateBoxImage {
            image: [bounds[0], bounds[1]],
            geometric_reversed: reversed,
            domain: if domain_admitted {
                CoordinateBoxDomain::AdmittedXY
            } else {
                CoordinateBoxDomain::Unresolved
            },
            _scope: std::marker::PhantomData,
        }))
    }
}

/// Whether a complete native range has finite, ordered horizontal bounds.
pub(super) fn finite_xy(bounds: [Interval; 4]) -> bool {
    bounds[..2].iter().all(|range| {
        range.lower().is_finite() && range.upper().is_finite() && range.lower() <= range.upper()
    })
}

impl NativePhaseMap<'_, '_> {
    /// Enclose finite forward XY results over an actual main lookup window.
    ///
    /// `window` is in native lookup coordinates after preparation. Every
    /// effective native stratum is visited. Outside strata contribute no finite
    /// image; missing/deferred support remains `None`, including partially valid
    /// vertical stencils. The range supplies no total-domain conclusion.
    /// There is no midpoint-to-domain promotion or inverse-iteration inference.
    ///
    /// This capability concerns one actual stage, not whole-operation success,
    /// source membership, adaptive selection, or geographic image absence.
    #[cfg(test)]
    pub(crate) fn forward_grid_range(&self, window: [f64; 4]) -> Result<Option<GridWindowRange>> {
        if self.direction() < 0 {
            return Ok(None);
        }
        self.grid_kernel_range(window)
    }

    /// Actual forward interpolation or a supported native inverse family.
    ///
    /// Inverse offsets precede lookup, and a biquadratic inverse is the native
    /// single correction, not an inferred exact inverse of the forward field.
    #[cfg(test)]
    pub(super) fn grid_kernel_range(&self, window: [f64; 4]) -> Result<Option<GridWindowRange>> {
        self.check_selection()?;
        let mut range = None;
        let mut matched = false;
        let inspected = self
            .request()
            .visit_stages(ProjDirection::Forward, |stage| {
                if stage.event() == StageEvent::Enter
                    && stage.identity() == self.identity()
                    && stage.direction() == self.direction()
                    && !matched
                {
                    matched = true;
                    range = stage
                        .directional_grid_facts(
                            window,
                            Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY),
                        )?
                        .and_then(|facts| match facts {
                            GridKernelFacts::Empty => None,
                            GridKernelFacts::Range(facts) => Some(facts.range),
                        });
                }
                Ok(())
            })?;
        self.check_selection()?;
        Ok((inspected == InspectionOutcome::Complete)
            .then_some(range)
            .flatten())
    }
}

impl StageProgram<'_, '_> {
    /// Query one unique captured occurrence in a complete conditional program.
    pub(super) fn fixed_grid_facts(
        &self,
        wanted: &Stage,
        input: [Interval; 4],
    ) -> Result<Option<GridKernelFacts>> {
        if self.receipt != self.request.selection_policy_receipt() {
            return Err(crate::error::ErrorKind::SelectionPolicyChanged.into());
        }
        let Some(events) = self.conditional_walk(wanted) else {
            return Ok(None);
        };
        if wanted.family != StageFamily::Grid
            || events
                .stages_in_phase(StageEvent::Kernel)
                .filter(|(_, stage)| std::ptr::eq(*stage, wanted))
                .count()
                != 1
        {
            return Ok(None);
        }
        let mut facts = None;
        let mut matched = false;
        let inspection = self.request.visit_stages(ProjDirection::Forward, |stage| {
            if stage.event() == StageEvent::Enter
                && stage.identity() == wanted.key.identity
                && stage.direction() == wanted.key.direction
                && stage.candidate() == wanted.key.candidate
                && !matched
            {
                matched = true;
                facts = stage.directional_grid_facts(
                    [
                        input[0].lower(),
                        input[1].lower(),
                        input[0].upper(),
                        input[1].upper(),
                    ],
                    input[3],
                )?;
            }
            Ok(())
        })?;
        if self.receipt != self.request.selection_policy_receipt() {
            return Err(crate::error::ErrorKind::SelectionPolicyChanged.into());
        }
        Ok((inspection == InspectionOutcome::Complete)
            .then_some(facts)
            .flatten())
    }
}

impl NativeStage<'_> {
    /// Inspect the actual opened stage; no observed output or alternate reader is required.
    pub(super) fn directional_grid_facts(
        &mut self,
        window: [f64; 4],
        time: Interval,
    ) -> Result<Option<GridKernelFacts>> {
        if !matches!(
            self.method().and_then(|method| method.to_str().ok()),
            Some("gridshift" | "hgridshift" | "vgridshift")
        ) || !window.iter().all(|value| value.is_finite())
            || window[0] > window[2]
            || window[1] > window[3]
        {
            return Ok(None);
        }
        let Some(clock) = self.grid_time_rule(GridPhase::Main) else {
            return Ok(None);
        };
        let Some(active) = clock.bracket_active(time) else {
            return Ok(None);
        };
        if !active {
            let image = [
                Interval::from_bounds(window[0], window[2]),
                Interval::from_bounds(window[1], window[3]),
            ];
            return Ok(Some(GridKernelFacts::Range(GridKernelRange {
                range: GridWindowRange {
                    image,
                    ancillary_preserved: true,
                },
                cover: GridPreimage::Forward {
                    field: [Interval::exact(0.0); 2],
                    offset: [0.0; 2],
                },
                domain_admitted: true,
                regular: true,
                ordinary_success: true,
                constant_bank: Some(std::array::from_fn(|_| ExactRational::zero())),
            })));
        }
        let inverse = self.direction() < 0;
        let GridPhaseState::Available(relation) = self.grid_phase(GridPhase::Main)? else {
            return Ok(None);
        };
        if relation.activation != GridActivation::Always
            || relation.lookup_frame != GridLookupFrame::StageInput
            || !relation.reference_input
            || relation.time.bracket_active(time) != Some(true)
            || !relation.offset.iter().all(|value| value.is_finite())
        {
            return Ok(None);
        }
        let input = [
            Interval::from_bounds(window[0], window[2]),
            Interval::from_bounds(window[1], window[3]),
        ];
        let lookup = if inverse {
            let [x, y] = input;
            let [dx, dy] = relation.offset.map(Interval::exact);
            [x.sub(dx), y.sub(dy)]
        } else {
            input
        };
        let window = [
            lookup[0].lower(),
            lookup[1].lower(),
            lookup[0].upper(),
            lookup[1].upper(),
        ];
        if !window.iter().all(|value| value.is_finite()) {
            return Ok(None);
        }
        let output = if inverse {
            GridWindowOutput::Correction
        } else {
            GridWindowOutput::Forward([relation.offset[0], relation.offset[1]])
        };
        let model = match self.effective_grid_window(window, output)? {
            GridWindowCover::Unavailable => return Ok(None),
            GridWindowCover::Empty => return Ok(Some(GridKernelFacts::Empty)),
            GridWindowCover::Bounded(model) => model,
        };
        if !inverse {
            return model.direct_kernel(relation.offset, false).map(Some);
        }
        if matches!(
            model.inverse_rule,
            None | Some(GridInverseRule::OneCorrection | GridInverseRule::Vertical)
        ) {
            if model.geographic
                && (model.image[0].lower() < -std::f64::consts::PI
                    || model.image[0].upper() > std::f64::consts::PI)
            {
                return Ok(None);
            }
            return model.direct_kernel(relation.offset, true).map(Some);
        }
        self.contained_inverse_grid_range(lookup, &model, relation.offset)
    }

    /// Visit actual effective strata once, retaining both field and map ranges.
    ///
    /// The native direction still owns selection and inverse-rule metadata.
    /// Lookup inspection never executes a pinned reader or a modeled point.
    fn effective_grid_window(
        &mut self,
        window: [f64; 4],
        output: GridWindowOutput,
    ) -> Result<GridWindowCover> {
        let mut range: Option<EffectiveGridWindow> = None;
        let mut complete = true;
        let mut continuous = true;
        let mut trace_eligible = true;
        let mut ancillary_preserved = true;
        let mut reader = None;
        let mut domain_admitted = true;
        let mut seen = false;
        let inspection = self.visit_grid_window(GridPhase::Main, window, |view| {
            let GridView::Support(support) = view else {
                return Ok(());
            };
            seen = true;
            if support.status() == GridSupportStatus::Outside {
                // No selected reader is a complete coverage exclusion. A
                // selected reader's tolerance/stencil mismatch needs its own
                // native fallback law before omission can prove anything.
                complete &= support.reader().is_none();
                domain_admitted = false;
                continuous = false;
                trace_eligible = false;
                return Ok(());
            }
            let Some(field) = horizontal_field(&support) else {
                complete = false;
                return Ok(());
            };
            let constant = constant_horizontal_field(&support)?;
            let null = support.interpolation() == GridInterpolation::Null;
            ancillary_preserved &= null || support.bands()[2] < 0;
            // Unlike adjacent bilinear cells, different quadratic stencils
            // need not agree at their half-cell selection boundary.
            let key = (
                support.reader(),
                support.family(),
                null,
                (matches!(output, GridWindowOutput::Correction)
                    && support.interpolation() == GridInterpolation::Biquadratic)
                    .then_some(*support.indices()),
            );
            if let Some(previous) = reader {
                continuous &= previous == key;
            } else {
                reader = Some(key);
            }
            let regular_stencil = support.interpolation() == GridInterpolation::Bilinear
                || matches!(output, GridWindowOutput::Correction)
                    && support.interpolation() == GridInterpolation::Biquadratic;
            continuous &= null
                || regular_stencil && support.bands()[2] < 0 && unshifted_longitude_copy(&support);
            trace_eligible &= null
                || matches!(
                    support.interpolation(),
                    GridInterpolation::Bilinear | GridInterpolation::Biquadratic
                ) && support.bands()[2] < 0
                    && unshifted_longitude_copy(&support);
            let input = [
                Interval::from_bounds(support.region()[0], support.region()[2]),
                Interval::from_bounds(support.region()[1], support.region()[3]),
            ];
            let [x, y] = input;
            let [dx, dy] = field.value;
            let image = match output {
                GridWindowOutput::Correction => [x.sub(dx), y.sub(dy)],
                GridWindowOutput::Forward([ox, oy]) => [
                    x.add(dx).add(Interval::exact(ox)),
                    y.add(dy).add(Interval::exact(oy)),
                ],
            };
            if image
                .iter()
                .any(|value| !value.lower().is_finite() || !value.upper().is_finite())
            {
                complete = false;
                return Ok(());
            }
            if let Some(range) = &mut range {
                if range.constant != constant {
                    range.constant = None;
                }
                for (current, next) in range.image.iter_mut().zip(image) {
                    *current = hull(*current, next);
                }
                for (current, next) in range.field.iter_mut().zip(field.value) {
                    *current = hull(*current, next);
                }
                for (current, next) in range.derivative.iter_mut().zip(field.derivative) {
                    for (current, next) in current.iter_mut().zip(next) {
                        *current = hull(*current, next);
                    }
                }
                if !null {
                    let rule = support.inverse_rule();
                    range.inverse_rule = Some(match range.inverse_rule {
                        None => rule,
                        Some(previous) if previous == rule => previous,
                        Some(_) => GridInverseRule::Unspecified,
                    });
                }
                range.geographic |= support.is_geographic();
                range.arithmetic_scale = range.arithmetic_scale.max(
                    support
                        .extent()
                        .iter()
                        .copied()
                        .map(f64::abs)
                        .fold(0.0, f64::max),
                );
                range.evaluation_error = range.evaluation_error.max(field.evaluation_error);
            } else {
                range = Some(EffectiveGridWindow {
                    image,
                    field: field.value,
                    derivative: field.derivative,
                    lipschitz: None,
                    ancillary_preserved: false,
                    inverse_rule: (!null).then(|| support.inverse_rule()),
                    geographic: support.is_geographic(),
                    arithmetic_scale: support
                        .extent()
                        .iter()
                        .copied()
                        .map(f64::abs)
                        .fold(0.0, f64::max),
                    evaluation_error: field.evaluation_error,
                    domain_admitted: false,
                    constant,
                });
            }
            Ok(())
        })?;
        if complete && seen && inspection == InspectionOutcome::Complete {
            if let Some(range) = &mut range {
                let ancillary = self.grid_phase(GridPhase::AuxiliaryVertical)?;
                ancillary_preserved &=
                    matches!(ancillary, GridPhaseState::Absent | GridPhaseState::NotGrid);
                range.ancillary_preserved = ancillary_preserved;
                range.domain_admitted = domain_admitted && ancillary_preserved;
                if !continuous && ancillary_preserved && trace_eligible {
                    let mut traces = WindowTraces::new();
                    let mut available = true;
                    let inspected = self.visit_grid_window(GridPhase::Main, window, |view| {
                        if available && let GridView::Support(support) = view {
                            available = traces.include(&support)?;
                        }
                        Ok(())
                    })?;
                    continuous = available
                        && inspected == InspectionOutcome::Complete
                        && traces.consistent()?;
                }
                if continuous && ancillary_preserved {
                    range.lipschitz = Some(
                        range
                            .derivative
                            .iter()
                            .map(|row| {
                                Interval::exact(row[0].abs_upper())
                                    .add(Interval::exact(row[1].abs_upper()))
                                    .upper()
                            })
                            .fold(0.0, f64::max),
                    );
                }
            }
            Ok(range.map_or(GridWindowCover::Empty, GridWindowCover::Bounded))
        } else {
            Ok(GridWindowCover::Unavailable)
        }
    }

    /// Admit a contraction on one contained native inverse-iteration window.
    ///
    /// This proves directional geometric support and finite-success containment,
    /// not successful convergence at every binary64 input. Ordinary numerical
    /// success additionally requires residual margin within the native budget.
    /// Actual execution, stopping rules and errors stay native. Reader interfaces,
    /// longitude-copy changes and unsupported inverse rules remain unresolved.
    fn contained_inverse_grid_range(
        &mut self,
        target: [Interval; 2],
        initial: &EffectiveGridWindow,
        offset: [f64; 2],
    ) -> Result<Option<GridKernelFacts>> {
        if !initial.domain_admitted {
            return Ok(None);
        }
        let iterations = match initial.inverse_rule {
            Some(GridInverseRule::FixedPoint {
                iterations,
                tolerance,
            }) if iterations > 0 && tolerance.is_finite() && tolerance > 0.0 => iterations,
            Some(GridInverseRule::CartesianResidual {
                iterations,
                squared_tolerance,
            }) if iterations > 0 && squared_tolerance.is_finite() && squared_tolerance > 0.0 => {
                iterations
            },
            Some(
                GridInverseRule::Unspecified
                | GridInverseRule::OneCorrection
                | GridInverseRule::Vertical
                | GridInverseRule::DeformationResidual { .. }
                | GridInverseRule::FixedPoint { .. }
                | GridInverseRule::CartesianResidual { .. },
            )
            | None => return Ok(None),
        };
        // Relative-origin translations can accumulate between native iterations.
        // The bound uses the actual native stopping budget, not an imposed cap.
        let operations = Interval::exact(f64::from(iterations))
            .add(Interval::exact(2.0))
            .mul(Interval::exact(64.0));
        let rounding = operations.mul(Interval::exact(f64::EPSILON));
        let gamma = rounding.div(Interval::exact(1.0).sub(rounding));
        let rule = initial.inverse_rule;
        let [x, y] = target;
        let [initial_x, initial_y] = initial.image;
        let mut window = [hull(x, initial_x), hull(y, initial_y)];
        let baseline = window;
        let ancillary = initial.ancillary_preserved;
        loop {
            if !window
                .iter()
                .all(|axis| axis.lower().is_finite() && axis.upper().is_finite())
            {
                return Ok(None);
            }
            let GridWindowCover::Bounded(model) = self.effective_grid_window(
                [
                    window[0].lower(),
                    window[1].lower(),
                    window[0].upper(),
                    window[1].upper(),
                ],
                GridWindowOutput::Correction,
            )?
            else {
                return Ok(None);
            };
            if model
                .inverse_rule
                .is_some_and(|current| Some(current) != rule)
                || !model.lipschitz.is_some_and(|bound| bound < 1.0)
                || !ancillary
                || !model.ancillary_preserved
                || !model.domain_admitted
                || model.geographic
                    && (window[0].lower() < -std::f64::consts::PI
                        || window[0].upper() > std::f64::consts::PI)
            {
                return Ok(None);
            }
            // Both inverse families subtract a residual from the estimate.
            // Relative-reader origin changes also round. Keep that arithmetic
            // margin separate from the field's already-enclosed evaluation noise.
            let magnitude = target
                .iter()
                .chain(&window)
                .chain(&model.field)
                .map(|axis| axis.abs_upper())
                .fold(model.arithmetic_scale, f64::max)
                .max(std::f64::consts::TAU);
            let roundoff = Interval::exact(magnitude)
                .mul(gamma)
                .add(operations.mul(Interval::exact(f64::from_bits(1))))
                .upper();
            if !roundoff.is_finite() {
                return Ok(None);
            }
            let margin = Interval::from_bounds(-roundoff, roundoff);
            let [dx, dy] = model.field;
            let next = [x.sub(dx).add(margin), y.sub(dy).add(margin)];
            if next.iter().zip(&window).all(|(next, current)| {
                current.lower() <= next.lower() && next.upper() <= current.upper()
            }) {
                let one = Interval::exact(1.0);
                let [a, b] = [one.add(model.derivative[0][0]), model.derivative[0][1]];
                let [c, d] = [model.derivative[1][0], one.add(model.derivative[1][1])];
                let determinant = a.mul(d).sub(b.mul(c));
                if determinant.lower() <= 0.0 {
                    return Ok(None);
                }
                return Ok(Some(GridKernelFacts::Range(GridKernelRange {
                    range: GridWindowRange {
                        image: window,
                        ancillary_preserved: true,
                    },
                    cover: GridPreimage::Iterative {
                        field: model.field,
                        offset,
                        roundoff,
                    },
                    domain_admitted: true,
                    regular: true,
                    ordinary_success: ordinary_inverse_success(&model, target, window),
                    constant_bank: constant_translation(model.constant.as_ref(), offset, true)?,
                })));
            }
            // Geometric enlargement avoids a one-ULP-at-a-time fixed-point
            // search. Unsupported surrounding strata remain Unknown above.
            let mut enlarged = window;
            for ((current, base), next) in enlarged.iter_mut().zip(baseline).zip(next) {
                let lower = if next.lower() < current.lower() {
                    let old = base.lower() - current.lower();
                    let missing = current.lower() - next.lower();
                    (base.lower() - old.max(missing) * 2.0).next_down()
                } else {
                    current.lower()
                };
                let upper = if next.upper() > current.upper() {
                    let old = current.upper() - base.upper();
                    let missing = next.upper() - current.upper();
                    (base.upper() + old.max(missing) * 2.0).next_up()
                } else {
                    current.upper()
                };
                *current = Interval::from_bounds(lower, upper);
            }
            if enlarged == window {
                return Ok(None);
            }
            window = enlarged;
        }
    }
}

/// Qualify the native bilinear residual iteration in its ordinary numerical range.
///
/// The contained window separately admits every effective lookup and reader
/// interface. Here the displacement contraction bounds successive infinity-norm
/// residuals; interpolation and relative-origin arithmetic contribute a separate
/// margin. Convert to native's squared Euclidean stopping norm and require a
/// factor-two margin before the last iteration, whose exhausted counter fails
/// even if its residual is small. This is not an all-binary64 termination proof.
fn ordinary_inverse_success(
    model: &EffectiveGridWindow,
    target: [Interval; 2],
    window: [Interval; 2],
) -> bool {
    let (iterations, squared_tolerance) = match model.inverse_rule {
        Some(GridInverseRule::FixedPoint {
            iterations,
            tolerance,
        }) => (
            iterations,
            Interval::exact(tolerance).mul(Interval::exact(tolerance)),
        ),
        Some(GridInverseRule::CartesianResidual {
            iterations,
            squared_tolerance,
        }) => (iterations, Interval::exact(squared_tolerance)),
        _ => return false,
    };
    let Some(q) = model
        .lipschitz
        .filter(|bound| bound.is_finite() && *bound < 1.0)
    else {
        return false;
    };
    let magnitude = target
        .iter()
        .chain(&window)
        .chain(&model.field)
        .map(|axis| axis.abs_upper())
        .fold(model.arithmetic_scale, f64::max);
    // One residual/update, rather than the deliberately looser accumulated
    // whole-iteration containment margin. This covers relative-origin frame
    // arithmetic; the actual node/weight evaluation margin is retained above.
    let epsilon = Interval::exact(magnitude)
        .mul(Interval::exact(64.0 * f64::EPSILON))
        .add(Interval::exact(model.evaluation_error))
        .add(Interval::exact(64.0 * f64::from_bits(1)));
    let noise = epsilon.mul(Interval::exact(4.0));
    let q = Interval::exact(q);
    let displacement = model
        .field
        .iter()
        .map(|axis| axis.abs_upper())
        .fold(0.0, f64::max);
    let mut residual = q.mul(Interval::exact(displacement)).add(noise);
    let margin = squared_tolerance.div(Interval::exact(4.0)).lower();
    for _ in 0..iterations.saturating_sub(1) {
        let squared = residual.mul(residual).mul(Interval::exact(2.0)).upper();
        if squared.is_finite() && squared < margin {
            return true;
        }
        residual = q.mul(residual).add(noise);
    }
    false
}

const fn hull(a: Interval, b: Interval) -> Interval {
    Interval::from_bounds(a.lower().min(b.lower()), a.upper().max(b.upper()))
}

/// The same exact constant-field owner supports forward and inverse model maps.
fn constant_translation(
    field: Option<&[ExactRational; 2]>,
    offset: [f64; 2],
    inverse: bool,
) -> Result<Option<[ExactRational; 2]>> {
    let Some([fx, fy]) = field else {
        return Ok(None);
    };
    let [ox, oy] = offset;
    let translate = |field: &ExactRational, offset| {
        let forward = field.try_add(&ExactRational::from_f64(offset))?;
        if inverse {
            ExactRational::zero().try_subtract(&forward)
        } else {
            Ok(forward)
        }
    };
    Ok(Some([translate(fx, ox)?, translate(fy, oy)?]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::TransformOptions;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::crs::space_transform::SpaceCoordinateTransform;
    use crate::geometry::space::{GeometryModel, Space};

    #[rstest::rstest]
    #[case::identity(
        "OGC:CRS84",
        "OGC:CRS84",
        Point::new_raw_xy(3.0, 0.0),
        Bounds::new_raw(2.9, -0.1, 3.1, 0.1),
        false,
    )]
    #[case::fixed(
        "OGC:CRS84",
        "EPSG:32631",
        Point::new_raw_xy(3.0, 0.0),
        Bounds::new_raw(2.9, -0.1, 3.1, 0.1),
        false,
    )]
    #[case::native(
        "+proj=merc +R=3 +k=0.8 +type=crs",
        "+proj=gnom +R=3 +type=crs",
        Point::new_raw_xy(0.0, 0.0),
        Bounds::new_raw(-0.01, -0.01, 0.01, 0.01),
        true,
    )]
    #[cfg_attr(miri, ignore = "Miri cannot resolve or execute native CRS operations")]
    fn observed_box_images_reject_an_equal_operation_under_another_held_request(
        #[case] source: &str,
        #[case] target: &str,
        #[case] seed: Point,
        #[case] bounds: Bounds,
        #[case] native: bool,
    ) {
        let source = Space::planar(Frame::Crs(source.into()));
        let target = Space::planar(Frame::Crs(target.into()));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        // Both actual loans may share the same underlying PJ/cache entry. The
        // issuing held request, rather than equal endpoints or that PJ alone,
        // owns the observation association.
        SpaceCoordinateTransform::with_requests(&[&operation, &operation], |held| {
            let [first_held, second_held] = held else {
                unreachable!("one loan per requested fixture operation");
            };
            let observation = match first_held.observe_source_execution(seed)?.into_successful() {
                Ok(observation) => observation,
                Err(failed) => panic!("the ordinary seed must execute: {:?}", failed.outcome()),
            };
            if native {
                assert!(observation.trace().horizontal_stages().next().is_some());
            }
            let image = first_held
                .coordinate_box_image_observed(bounds, &observation)?
                .expect("the authentic issuing request supplies the ordinary image");
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            let actual = observation.mapped();
            for (range, coordinate) in image.image.iter().zip([actual.x, actual.y]) {
                assert!(range.lower() <= coordinate && coordinate <= range.upper());
            }
            assert!(
                second_held
                    .coordinate_box_image_observed(bounds, &observation)?
                    .is_none(),
                "equal coordinate operations cannot exchange authentic held observations",
            );
            assert!(
                first_held
                    .coordinate_box_image_observed(
                        Bounds::new_raw(f64::NAN, 0.0, 1.0, 1.0),
                        &observation,
                    )?
                    .is_none(),
            );
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn inverse_contraction_requires_native_iteration_budget_and_arithmetic_margin() {
        let window = [
            Interval::from_bounds(-1.6, -1.5),
            Interval::from_bounds(0.5, 0.6),
        ];
        let mut model = EffectiveGridWindow {
            image: window,
            field: [Interval::from_bounds(-1e-3, 1e-3); 2],
            derivative: [[Interval::exact(0.0); 2]; 2],
            lipschitz: Some(0.9),
            ancillary_preserved: true,
            inverse_rule: Some(GridInverseRule::FixedPoint {
                iterations: 10,
                tolerance: 1e-12,
            }),
            geographic: true,
            arithmetic_scale: 2.0,
            evaluation_error: 1e-18,
            domain_admitted: true,
            constant: None,
        };
        assert!(
            !ordinary_inverse_success(&model, window, window),
            "a regular contraction can still exhaust the native budget",
        );
        model.lipschitz = Some(1e-5);
        assert!(ordinary_inverse_success(&model, window, window));
        model.evaluation_error = 1e-8;
        assert!(
            !ordinary_inverse_success(&model, window, window),
            "a residual floor above native tolerance cannot be hidden by contraction",
        );
        model.evaluation_error = 0.0;
        model.inverse_rule = Some(GridInverseRule::FixedPoint {
            iterations: 1,
            tolerance: 1e-12,
        });
        assert!(
            !ordinary_inverse_success(&model, window, window),
            "native rejects an exhausted last iteration even if its residual is small",
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ CRS metadata")]
    fn identity_coordinate_family_admits_an_ordinary_spherical_source_bank() {
        let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let source = Space::new(frame.clone(), GeometryModel::Spherical).unwrap();
        let target = Space::planar(frame);
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        operation
            .with_request(|held| {
                assert!(held.is_coordinate_identity());
                let bounds = held
                    .normal_sphere_source_box([0.1, 0.1, 0.2, 0.2])
                    .expect("the actual identity frame retains this ordinary input bank");
                let seed = Point::new_raw_xy(0.15_f64.to_degrees(), 0.15_f64.to_degrees());
                let image = held.coordinate_box_image(bounds, seed)?.unwrap();
                assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
                assert_eq!(image.geometric_reversed, Some(false));
                // An identity box has no seed execution/validation dependency.
                // This input would fail if the wrapper observed it.
                let unusable_seed = Point::new_raw_xy(f64::NAN, f64::NAN);
                assert!(held.coordinate_box_image(bounds, unusable_seed)?.is_some());
                assert!(held.observe_sample(unusable_seed).is_err());
                let observation = held.observe_sample(seed)?;
                assert!(
                    held.coordinate_box_image_observed(bounds, &observation)?
                        .is_some(),
                );
                for x in [0.1_f64, 0.2_f64] {
                    for y in [0.1_f64, 0.2_f64] {
                        let point = Point::new_raw_xy(x.to_degrees(), y.to_degrees());
                        let actual = held.map_sample_xy(point)?;
                        assert_eq!((actual.x, actual.y), (point.x, point.y));
                        assert!(image.image[0].lower() <= actual.x);
                        assert!(actual.x <= image.image[0].upper());
                        assert!(image.image[1].lower() <= actual.y);
                        assert!(actual.y <= image.image[1].upper());
                    }
                }
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ CRS metadata")]
    fn literal_identity_transport_keeps_its_finite_alias_coordinates() {
        let frame = Frame::Crs(crs_arc_static("OGC:CRS84"));
        let source = Space::new(frame.clone(), GeometryModel::Chart).unwrap();
        let target = Space::planar(frame);
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        operation
            .with_request(|held| {
                assert!(held.is_coordinate_identity());
                let input = Point::new_raw_xy(190.0, 0.0);
                let actual = held.map_sample_xy(input)?;
                assert_eq!(
                    actual.x, 190.0,
                    "the actual identity owner retains literal input"
                );
                let bounds = Bounds::new_raw(190.0, 0.0, 191.0, 1.0);
                let image = held.coordinate_box_image(bounds, input)?.unwrap();
                assert_eq!([image.image[0].lower(), image.image[0].upper()], [
                    190.0, 191.0
                ]);
                assert_eq!([image.image[1].lower(), image.image[1].upper()], [0.0, 1.0]);
                assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
                assert_eq!(
                    image.geometric_reversed, None,
                    "finite identity transport does not admit a nonordinary physical chart"
                );
                let observation = held.observe_sample(input)?;
                let observed = held
                    .coordinate_box_image_observed(bounds, &observation)?
                    .unwrap();
                assert_eq!(observed.image[0].lower(), image.image[0].lower());
                assert_eq!(observed.image[0].upper(), image.image[0].upper());
                let cover = held
                    .coordinate_source_cover(bounds, Bounds::new_raw(190.25, 0.25, 190.75, 0.75))?
                    .unwrap()
                    .source_bounds()?
                    .unwrap();
                assert!(cover.minx() <= 190.25 && cover.maxx() >= 190.75);
                assert!(cover.miny() <= 0.25 && cover.maxy() >= 0.75);
                assert!(cover.maxx() - cover.minx() < 0.51);
                let negative = held
                    .coordinate_source_cover(bounds, Bounds::new_raw(-170.0, 0.0, -169.0, 1.0))?
                    .unwrap()
                    .source_bounds()?
                    .unwrap();
                assert!(negative.minx() <= -170.0 && negative.maxx() >= -169.0);
                assert!(negative.maxx() - negative.minx() < 1.01);
                assert!(
                    negative.maxx() < bounds.minx(),
                    "outward input-rounding cells stay on the negative literal sheet, not its alias"
                );
                Ok(())
            })
            .unwrap();
    }
}
