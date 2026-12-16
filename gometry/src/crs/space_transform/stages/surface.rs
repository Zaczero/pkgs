//! Whole geographic quotient and selected polar laws of one held native walk.
//!
//! Longitude circles and collapsed poles are tracked through actual native
//! conventions and resolved rotation kernels. This is separate from local
//! unwrapped affine ancestry, numerical point evaluation and field admission.

use super::affine::longitude::NATIVE_LONGITUDE_LIMIT;
use super::linear::{
    DEGREES, GEOCENTRIC_CARTESIAN, GEOCENTRIC_LATITUDE, LinearRun, NativeInputAxis, OVER, RADIANS,
    SKIP_FINALIZE, SKIP_PREPARE, WHATEVER,
};
use super::path::clip_source_cover;
use super::program::NativePrograms;
use super::{Backend, Kernel, NativeWalk, Projection, Stage, StageProgram};
use crate::crs::in_core::bounds::{SourceCover, polar};
use crate::crs::{
    NativeSurfaceKernel, SelectionPolicyReceipt, SpaceCoordinateRequest, StageEvent, StageFamily,
};
use crate::error::{ErrorKind, Result};
use crate::geographic::{GeodeticPole, GeographicFrame};
use crate::geometry::interval::Interval;
use crate::geometry::{Bounds, TopologyDomain};

mod inverse;
pub(crate) use inverse::InverseDomain;
pub(in crate::crs::space_transform) use inverse::InverseSurface;
mod mercator;
mod normal_basis;
mod polar_plane;
#[cfg(test)]
mod tests;
pub(super) use normal_basis::NormalBasis;

/// A total continuous bijection onto the target geographic physical surface.
///
/// This geometric law admits neither original records/fields, native numerical
/// success nor target curve publication. It grants no local affine/CORE ancestry.
pub(crate) struct CoordinateSurfaceRegularity<'map, 'request> {
    request: &'map SpaceCoordinateRequest<'request>,
    receipt: Option<SelectionPolicyReceipt<'request>>,
    reversed: bool,
    /// Physical normal-sphere reflection, not the native latitude sign.
    reflect_z: Option<bool>,
}

impl CoordinateSurfaceRegularity<'_, '_> {
    /// Orientation reversal on physical normal spheres, not native XY charts.
    pub(crate) fn reversed(&self) -> Result<bool> {
        if self.receipt != self.request.selection_policy_receipt() {
            return Err(ErrorKind::SelectionPolicyChanged.into());
        }
        Ok(self.reversed)
    }

    /// Transport an exact native ray by signs only. A rotated normal or a
    /// nonzero prime-meridian change cannot be inferred from this parity.
    pub(crate) fn normal_map(&self) -> Result<Option<impl Fn([f64; 3]) -> [f64; 3]>> {
        let reversed = self.reversed()?;
        Ok(self.reflect_z.map(|reflect_z| {
            move |[x, y, z]: [f64; 3]| {
                [
                    x,
                    if reversed ^ reflect_z { -y } else { y },
                    if reflect_z { -z } else { z },
                ]
            }
        }))
    }
}

impl<'request> SpaceCoordinateRequest<'request> {
    /// Whether the held forward plane map identifies the physical source seam.
    ///
    /// This recognizes fixed polar and angular/Gnomonic/affine walks. These
    /// are maps of physical normals, unlike a longitude-unwrapped cylindrical
    /// chart. Complete selected-window domain and common-bank admission remain
    /// separate prerequisites; no record, reader or numerical success is granted.
    pub(crate) fn coordinate_spherical_seam_is_continuous(&self) -> Result<bool> {
        let program = StageProgram::capture(self)?;
        let result = program.spherical_seam_is_continuous();
        if program.receipt != self.selection_policy_receipt() {
            return Err(ErrorKind::SelectionPolicyChanged.into());
        }
        result
    }

    /// Prove the complete held map is a geographic quotient-surface bijection.
    ///
    /// Only complete fixed angular convention/rotation walks participate.
    /// Candidate selection, unmodeled motion, missing invocation obligations and
    /// unavailable kernel laws remain `None`. No source seed or Full rectangle
    /// substitutes for a global family law. Receipts are rechecked on absence too.
    /// Nonidentity angular unit steps require their native quanta; plain rounded
    /// scales alone do not certify the geographic quotient.
    pub(crate) fn coordinate_surface_regularity(
        &self,
    ) -> Result<Option<crate::crs::CoordinateSurfaceRegularity<'_, 'request>>> {
        let program = StageProgram::capture(self)?;
        let result = program.surface_regularity();
        if program.receipt != self.selection_policy_receipt() {
            return Err(ErrorKind::SelectionPolicyChanged.into());
        }
        result
    }
}

const fn geographic(domain: TopologyDomain) -> Option<GeographicFrame> {
    match domain {
        TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => Some(frame),
        TopologyDomain::Cartesian => None,
    }
}

const fn frame_reversed(frame: GeographicFrame) -> bool {
    frame.orientation().longitude_east() != frame.orientation().latitude_north()
}

impl<'map, 'request> StageProgram<'map, 'request> {
    fn spherical_seam_is_continuous(&self) -> Result<bool> {
        let TopologyDomain::Spherical(source) = self.request.source_domain() else {
            return Ok(false);
        };
        if self.external_motion
            || !matches!(self.request.target_domain(), TopologyDomain::Cartesian)
        {
            return Ok(false);
        }
        if let Some(operation) = self.request.in_core_operation() {
            return Ok(operation.planar_map_excluded_pole().is_some());
        }
        if self
            .polar_physical_law()?
            .is_some_and(|law| law.direction > 0)
        {
            // Selected-window admission already excludes the omitted pole.
            // The held physical polar law also identifies both longitude ports
            // of its ordinary source seam, including the represented pole.
            return Ok(true);
        }
        let Some(NativePrograms::Fixed(events)) = self.native_programs() else {
            return Ok(false);
        };
        let Some(first) = events.first() else {
            return Ok(false);
        };
        if !first.stage.invocation.is_some_and(|context| {
            !context.requires_input_time || context.coordinate_epoch.or(self.source_epoch).is_some()
        }) {
            return Ok(false);
        }
        let mut projections = projection_events(events)
            .filter(|(_, _, projection)| matches!(projection, Projection::Gnomonic));
        let Some((index, stage, _)) = projections.next() else {
            return Ok(false);
        };
        if projections.next().is_some() || stage.key.direction <= 0 {
            return Ok(false);
        }
        let (before_kernel, after_kernel) = events.split_around(index);
        let mut angular = AngularSurface::new(source);
        let mut plane =
            LinearRun::new([Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY); 4]);
        Ok(angular_walk(&mut angular, before_kernel)?
            && angular.prepare(stage)
            && angular.radian_axes()
            && plane_walk(&mut plane, after_kernel)?
            && plane
                .take_affine_relation()
                .map(|relation| relation.xy_reversed())
                .transpose()?
                .flatten()
                .is_some())
    }

    fn surface_regularity(&self) -> Result<Option<CoordinateSurfaceRegularity<'map, 'request>>> {
        let (Some(source), Some(target)) = (
            geographic(self.request.source_domain()),
            geographic(self.request.target_domain()),
        ) else {
            return Ok(None);
        };
        // Both domain frames already come from this same TransformPlan's
        // resolved endpoint metadata, not a label comparison or fresh CRS query.
        if self.external_motion {
            return Ok(None);
        }
        let mut run = AngularSurface::new(source);
        if !matches!(&self.backend, Backend::Identity) {
            let Some(NativePrograms::Fixed(events)) = self.native_programs() else {
                return Ok(None);
            };
            let Some(first) = events.first() else {
                return Ok(None);
            };
            let root = first.stage;
            if !root.invocation.is_some_and(|context| {
                !context.requires_input_time
                    || context.coordinate_epoch.or(self.source_epoch).is_some()
            }) {
                return Ok(None);
            }
            for event in events.iter() {
                let stage = event.stage;
                let admitted = match event.phase {
                    StageEvent::Enter => {
                        let phase_admitted = if stage.frame.has_identity_phase != 0 {
                            // proj_trans applies this phase at the actual root,
                            // not at every structurally nested pipeline child.
                            event.depth == 0
                                && stage.frame.identity_phase.into_iter().all(|phase| {
                                    run.shift_longitude(phase * f64::from(stage.key.direction))
                                })
                        } else {
                            true
                        };
                        phase_admitted && run.enter(stage)
                    },
                    StageEvent::Kernel => run.prepare(stage) && run.kernel(stage)?,
                    StageEvent::KernelOutput => run.finalize(stage),
                    StageEvent::Leave | StageEvent::Omitted => true,
                    StageEvent::LookupEnter | StageEvent::LookupLeave => false,
                };
                if !admitted {
                    return Ok(None);
                }
            }
        }
        let reversed = run.reversed ^ frame_reversed(source) ^ frame_reversed(target);
        Ok(run.finishes(target).then(|| CoordinateSurfaceRegularity {
            request: self.request,
            receipt: self.receipt,
            reversed,
            // In a centered walk the latitude lane and endpoint conventions
            // fix Z; orientation then fixes the longitude sign. Physical
            // longitude is p_target ± (longitude − p_source), so X is fixed
            // and Y needs only that sign exactly when the primes cancel.
            reflect_z: run.latitude_reversed.and_then(|latitude| {
                let z = latitude
                    ^ source.orientation().latitude_north()
                    ^ target.orientation().latitude_north();
                let prime = source.prime_meridian_radians();
                let expected = if reversed ^ z { -prime } else { prime };
                #[expect(
                    clippy::float_cmp,
                    reason = "only exact cancellation, including signed zeros, preserves the ray"
                )]
                let cancels = target.prime_meridian_radians() == expected;
                (!run.longitude_shifted && cancels).then_some(z)
            }),
        }))
    }
}

/// One actual fixed polar kernel between global angular and affine plane owners.
///
/// This describes the physical map, not injectivity of longitude spellings or
/// native success over an arbitrary source box. Per-piece domain remains separate.
pub(super) struct PolarPhysicalLaw {
    /// Direction of the actual designated kernel within the held request.
    pub(super) direction: i32,
    /// Whole native-coordinate orientation through its angular/plane adapters.
    pub(super) reversed: bool,
    /// Omitted source pole forward, or omitted target pole inverse.
    pub(super) excluded: GeodeticPole,
}

/// Resolve only kernel occurrences, lending the stage and its projection together.
/// The occurrence index still splits the original walk, including non-kernel events.
fn projection_events(events: NativeWalk<'_>) -> impl Iterator<Item = (usize, &Stage, &Projection)> {
    events
        .stages_in_phase(StageEvent::Kernel)
        .filter_map(|(index, stage)| {
            stage
                .kernel
                .projection()
                .map(|projection| (index, stage, projection))
        })
}

/// Polar kernel occurrences in original walk order, with their native coefficients.
fn polar_events(events: NativeWalk<'_>) -> impl Iterator<Item = (usize, &Stage, &[f64; 3])> {
    projection_events(events).filter_map(|(index, stage, projection)| {
        let Projection::Polar(coefficients) = projection else {
            return None;
        };
        Some((index, stage, coefficients))
    })
}

fn angular_walk(run: &mut AngularSurface, events: NativeWalk<'_>) -> Result<bool> {
    for event in events.iter() {
        let stage = event.stage;
        if stage.frame.has_identity_phase != 0
            || stage.surface == Some(NativeSurfaceKernel::SphericalRotation)
        {
            return Ok(false);
        }
        let admitted = match event.phase {
            StageEvent::Enter => run.enter(stage),
            StageEvent::Kernel => run.prepare(stage) && run.kernel(stage)?,
            StageEvent::KernelOutput => run.finalize(stage),
            StageEvent::Leave | StageEvent::Omitted => true,
            StageEvent::LookupEnter | StageEvent::LookupLeave => false,
        };
        if !admitted {
            return Ok(false);
        }
    }
    Ok(true)
}

fn plane_walk(run: &mut LinearRun, events: NativeWalk<'_>) -> Result<bool> {
    for event in events.iter() {
        let stage = event.stage;
        let admitted = match event.phase {
            StageEvent::Enter => run.enter(stage),
            StageEvent::Kernel => run.prepare_kernel(stage)? && run.kernel(stage)?,
            StageEvent::KernelOutput => run.finalize_kernel(stage)?,
            StageEvent::Leave | StageEvent::Omitted => true,
            StageEvent::LookupEnter | StageEvent::LookupLeave => false,
        };
        if !admitted {
            return Ok(false);
        }
    }
    Ok(true)
}

impl StageProgram<'_, '_> {
    fn inverse_polar_origin(
        &self,
        source: Bounds,
    ) -> Result<Option<(GeodeticPole, crate::geometry::Point)>> {
        let Some(NativePrograms::Fixed(events)) = self.native_programs() else {
            return Ok(None);
        };
        let Some((index, stage, _)) = polar_events(events).next() else {
            return Ok(None);
        };
        let Some(law) = self.polar_physical_law()? else {
            return Ok(None);
        };
        let Some(frame) = self.request.target_geographic_frame() else {
            return Ok(None);
        };
        if self.external_motion || law.direction >= 0 || law.reversed != frame_reversed(frame) {
            return Ok(None);
        }
        let input = super::linear::source_box_input(source);
        let mut plane = LinearRun::new(input);
        let (prefix, _) = events.split_around(index);
        if !plane_walk(&mut plane, prefix)?
            || !plane.prepare_kernel(stage)?
            || !plane.native_xy_defined()
            || !self
                .directional_path(input, None)?
                .is_some_and(|path| path.ordinary_success())
        {
            return Ok(None);
        }
        let Some(relation) = plane.take_affine_relation() else {
            return Ok(None);
        };
        Ok(polar_plane::source_origin(&relation)?
            .map(|[x, y]| (law.excluded, crate::geometry::Point::new_raw_xy(x, y))))
    }

    /// Compose the actual single-polar physical map without selecting or executing.
    pub(super) fn polar_physical_law(&self) -> Result<Option<PolarPhysicalLaw>> {
        if self.receipt != self.request.selection_policy_receipt() {
            return Err(ErrorKind::SelectionPolicyChanged.into());
        }
        let Some(NativePrograms::Fixed(events)) = self.native_programs() else {
            return Ok(None);
        };
        let mut polar = polar_events(events);
        let Some((index, stage, coefficients)) = polar.next() else {
            return Ok(None);
        };
        if polar.next().is_some() {
            return Ok(None);
        }
        let Some(represented) =
            polar::represented_pole(*coefficients, stage.frame.eccentricity_squared)
        else {
            return Ok(None);
        };
        let root = events
            .first()
            .expect("polar occurrence implies a root")
            .stage;
        if !root.invocation.is_some_and(|context| {
            !context.requires_input_time || context.coordinate_epoch.or(self.source_epoch).is_some()
        }) {
            return Ok(None);
        }
        let (before_kernel, after_kernel) = events.split_around(index);
        // Unbounded intervals collect affine coefficients only. Domain and
        // finite native arithmetic are established on each real supplied piece.
        let mut plane =
            LinearRun::new([Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY); 4]);
        let (reversed, latitude_reversed, frame) = if stage.key.direction > 0 {
            let (Some(source), None) = (
                self.request.source_geographic_frame(),
                self.request.target_geographic_frame(),
            ) else {
                return Ok(None);
            };
            let mut angular = AngularSurface::new(source);
            if !angular_walk(&mut angular, before_kernel)?
                || !angular.prepare(stage)
                || !angular.radian_axes()
                || !plane_walk(&mut plane, after_kernel)?
            {
                return Ok(None);
            }
            let Some(affine_reversed) = plane
                .take_affine_relation()
                .map(|relation| relation.xy_reversed())
                .transpose()?
                .flatten()
            else {
                return Ok(None);
            };
            (
                angular.reversed ^ affine_reversed,
                angular.latitude_reversed,
                source,
            )
        } else {
            let (None, Some(target)) = (
                self.request.source_geographic_frame(),
                self.request.target_geographic_frame(),
            ) else {
                return Ok(None);
            };
            if !plane_walk(&mut plane, before_kernel)? || !plane.prepare_kernel(stage)? {
                return Ok(None);
            }
            let Some(affine_reversed) = plane
                .take_affine_relation()
                .map(|relation| relation.xy_reversed())
                .transpose()?
                .flatten()
            else {
                return Ok(None);
            };
            let mut angular = AngularSurface::radians();
            if !angular_walk(&mut angular, after_kernel)? || !angular.finishes(target) {
                return Ok(None);
            }
            (
                affine_reversed ^ angular.reversed,
                angular.latitude_reversed,
                target,
            )
        };
        let Some(latitude_reversed) = latitude_reversed else {
            return Ok(None);
        };
        let excluded_north = (represented == GeodeticPole::South)
            ^ latitude_reversed
            ^ !frame.orientation().latitude_north();
        Ok(Some(PolarPhysicalLaw {
            direction: stage.key.direction,
            reversed,
            excluded: if excluded_north {
                GeodeticPole::North
            } else {
                GeodeticPole::South
            },
        }))
    }

    /// Restrict through the actual affine/polar/affine walk even when its
    /// complete source box contains the projection's excluded pole.
    ///
    /// This is finite-success transport, not whole-source domain admission.
    pub(super) fn polar_source_cover(
        &self,
        input: [Interval; 4],
        target: [Interval; 2],
    ) -> Result<Option<SourceCover>> {
        if self.polar_physical_law()?.is_none() {
            return Ok(None);
        }
        let Some(NativePrograms::Fixed(events)) = self.native_programs() else {
            return Ok(None);
        };
        let Some((index, stage, coefficients)) = polar_events(events).next() else {
            return Ok(None);
        };
        let (before_kernel, after_kernel) = events.split_around(index);
        let mut prefix = LinearRun::with_preimage(input);
        if !plane_walk(&mut prefix, before_kernel)? || !prefix.prepare_kernel(stage)? {
            return Ok(None);
        }
        let prepared = prefix.bounds();
        let unbounded = Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY);
        let output = if stage.key.direction > 0 {
            [unbounded; 4]
        } else {
            [
                Interval::from_bounds(-std::f64::consts::PI, std::f64::consts::PI),
                Interval::from_bounds(-std::f64::consts::FRAC_PI_2, std::f64::consts::FRAC_PI_2),
                unbounded,
                unbounded,
            ]
        };
        let mut suffix = LinearRun::with_preimage(output);
        if !plane_walk(&mut suffix, after_kernel)? {
            return Ok(None);
        }
        let Some(target) = suffix
            .into_preimage()
            .and_then(|path| path.source_box(target))
        else {
            return Ok(None);
        };
        let Some(cover) = polar::source_cover(
            stage.key.direction,
            stage.frame.eccentricity_squared,
            *coefficients,
            prepared,
            target,
            polar::PolarExecution::Native,
        ) else {
            return Ok(None);
        };
        let Some(cover) = prefix
            .into_preimage()
            .and_then(|path| path.source_input_box(cover))
        else {
            return Ok(None);
        };
        let [x, y, ..] = input;
        Ok(Some(clip_source_cover(cover, [x, y])))
    }
}

impl SpaceCoordinateRequest<'_> {
    /// Inspect the actual fixed polar forward's omitted pole and physical reversal.
    ///
    /// This is the complete angular/plane constructor law, not a finite image
    /// or successful record execution. The request wrapper owns live guards.
    pub(in crate::crs) fn captured_polar_forward_domain(
        &self,
    ) -> Result<Option<(GeodeticPole, bool)>> {
        let program = StageProgram::capture(self)?;
        if program.external_motion {
            return Ok(None);
        }
        let result = program.polar_physical_law()?.and_then(|law| {
            (law.direction > 0).then(|| {
                let source = self
                    .source_geographic_frame()
                    .expect("a captured forward polar law retains its actual geographic frame");
                (law.excluded, law.reversed ^ frame_reversed(source))
            })
        });
        if program.receipt != self.selection_policy_receipt() {
            return Err(ErrorKind::SelectionPolicyChanged.into());
        }
        Ok(result)
    }

    /// Whether actual selected ownership supplies a periodic polar forward range.
    pub(super) fn polar_forward_range(&self) -> Result<bool> {
        self.polar_forward_domain().map(|domain| domain.is_some())
    }
}

/// Meaning and angular boundary of a current native horizontal lane.
#[derive(Clone, Copy, PartialEq, Eq)]
enum AxisKind {
    /// A periodic circle, collapsed only at the latitude lane's two endpoints.
    Longitude,
    /// The closed pole-to-pole interval that labels those longitude circles.
    Latitude,
}

/// Angular boundary and complete numeric range in one current native lane.
#[derive(Clone, Copy)]
struct AngularAxis {
    /// The represented fiber, retained across intermediate signed permutations.
    kind: AxisKind,
    /// Positive finite half-turn/pole ordinate, admitted by the frame or unit owner.
    quantum: f64,
    /// Complete native values, including intermediate longitude spellings.
    bounds: Interval,
}

impl AngularAxis {
    /// Positive finite quanta have one binary64 spelling; adjacent values
    /// describe different native domains, not tolerance-equivalent units.
    const fn uses_quantum(self, input: f64) -> bool {
        self.quantum.to_bits() == input.to_bits()
    }

    /// With `force_over`, PROJ uses a plain multiply or divide instead of
    /// pinning angular endpoints. Check the actual map of the half-turn or
    /// pole in the declared direction; a scale near 180/π is not evidence.
    fn conventional_quantum(self, stage: &Stage, factor: f64) -> Option<f64> {
        let degrees = match self.kind {
            AxisKind::Longitude => 180.0_f64,
            AxisKind::Latitude => 90.0_f64,
        };
        let radians = degrees.to_radians();
        let (input, output) = match stage.units {
            [RADIANS, DEGREES] => (radians, degrees),
            [DEGREES, RADIANS] => (degrees, radians),
            _ => return None,
        };
        let actual = if stage.key.direction > 0 {
            input * factor
        } else {
            input / factor
        };
        (self.uses_quantum(input) && actual.to_bits() == output.to_bits()).then_some(output)
    }
}

/// One output lane's admitted signed input projection and native translation.
#[derive(Clone, Copy)]
struct AngularLane {
    source: NativeInputAxis,
    reflected: bool,
    offset: f64,
}

impl AngularLane {
    /// An affine row must project exactly one horizontal lane and leave Z/time alone.
    fn affine(
        row: [f64; 4],
        output: NativeInputAxis,
        offsets: [f64; 2],
        forward: bool,
    ) -> Option<Self> {
        use NativeInputAxis::{X, Y};
        let (source, sign) = match row {
            [sign @ (1.0 | -1.0), 0.0, 0.0, 0.0] => (X, sign),
            [0.0, sign @ (1.0 | -1.0), 0.0, 0.0] => (Y, sign),
            _ => return None,
        };
        let offset = if forward {
            output.select(offsets)
        } else {
            -sign * source.select(offsets)
        };
        Some(Self {
            source,
            reflected: sign < 0.0,
            offset,
        })
    }
}

/// Composition of global angular homeomorphisms with native wrapper coverage.
///
/// Numeric bounds enclose a complete representative spelling only for native
/// wrapper limits. Circle degree, pole fibers and surjectivity follow the typed
/// angular transitions, never admission of a fictitious Full source rectangle.
pub(super) struct AngularSurface {
    /// Actual current horizontal order, not an assumed permanent longitude lane.
    axes: [AngularAxis; 2],
    /// Composed native-chart orientation, conjugated by endpoint frames on issue.
    pub(super) reversed: bool,
    /// Latitude endpoint correspondence; a nonaxial rotation makes it unknown.
    latitude_reversed: Option<bool>,
    /// A translation removes the native equatorial axis correspondence.
    longitude_shifted: bool,
    /// Requested only by a correlated source loan; ordinary angular inspection
    /// neither allocates nor composes exact normal coefficients.
    normal_basis: Option<Result<Box<NormalBasis>>>,
}

impl AngularSurface {
    pub(super) fn new(frame: GeographicFrame) -> Self {
        let axis = |kind, quantum: f64| AngularAxis {
            kind,
            quantum,
            bounds: Interval::from_bounds(-quantum, quantum),
        };
        Self {
            axes: [
                axis(AxisKind::Longitude, frame.longitude().half_period()),
                axis(AxisKind::Latitude, frame.pole()),
            ],
            reversed: false,
            latitude_reversed: Some(false),
            longitude_shifted: false,
            normal_basis: None,
        }
    }

    /// Angular kernel-output frame; its omitted polar site is retained separately.
    fn radians() -> Self {
        Self {
            axes: [
                AngularAxis {
                    kind: AxisKind::Longitude,
                    quantum: std::f64::consts::PI,
                    bounds: Interval::from_bounds(-std::f64::consts::PI, std::f64::consts::PI),
                },
                AngularAxis {
                    kind: AxisKind::Latitude,
                    quantum: std::f64::consts::FRAC_PI_2,
                    bounds: Interval::from_bounds(
                        -std::f64::consts::FRAC_PI_2,
                        std::f64::consts::FRAC_PI_2,
                    ),
                },
            ],
            reversed: false,
            latitude_reversed: Some(false),
            longitude_shifted: false,
            normal_basis: None,
        }
    }

    /// Extend this SAME angular convention walk with source-normal algebra.
    pub(super) fn with_normal_basis(mut self, source: GeographicFrame) -> Self {
        self.normal_basis = Some(NormalBasis::source(source).map(Box::new));
        self
    }

    /// Move requested prefix facts to their designated nonlinear occurrence.
    pub(super) const fn take_normal_basis(&mut self) -> Result<Option<Box<NormalBasis>>> {
        self.normal_basis.take().transpose()
    }

    pub(super) const fn radian_axes(&self) -> bool {
        self.has_angular_axes([std::f64::consts::PI, std::f64::consts::FRAC_PI_2])
    }

    /// Check literal units without treating close quanta as the same angular domain.
    const fn has_angular_axes(&self, [half_turn, pole]: [f64; 2]) -> bool {
        let [longitude, latitude] = self.axes;
        matches!(longitude.kind, AxisKind::Longitude)
            && matches!(latitude.kind, AxisKind::Latitude)
            && longitude.uses_quantum(half_turn)
            && latitude.uses_quantum(pole)
    }

    fn shift_longitude(&mut self, offset: f64) -> bool {
        let [longitude, _] = &mut self.axes;
        if longitude.kind != AxisKind::Longitude || !offset.is_finite() {
            return false;
        }
        if offset != 0.0 {
            self.longitude_shifted = true;
            longitude.bounds = longitude.bounds.add(Interval::exact(offset));
            let quantum = longitude.quantum;
            self.normal_basis = self.normal_basis.take().map(|basis| {
                basis.and_then(|mut basis| {
                    basis.shift_native_longitude(offset, quantum)?;
                    Ok(basis)
                })
            });
        }
        self.finite()
    }

    fn wrap(&mut self) {
        // This is the actual native angular reduction, never an invented alias
        // substituted before native input-limit or other wrapper checks.
        let [longitude, _] = &mut self.axes;
        longitude.bounds = Interval::from_bounds(-std::f64::consts::PI, std::f64::consts::PI);
        if let Some(Ok(basis)) = &mut self.normal_basis {
            basis.arithmetic_roundoff();
        }
    }

    fn finite(&self) -> bool {
        self.axes
            .iter()
            .all(|axis| axis.bounds.lower().is_finite() && axis.bounds.upper().is_finite())
    }

    pub(super) fn enter(&mut self, stage: &Stage) -> bool {
        if !matches!(stage.key.direction, -1 | 1)
            || stage.flags & (GEOCENTRIC_CARTESIAN | GEOCENTRIC_LATITUDE) != 0
            || stage.has_longitude_wrap
        {
            return false;
        }
        if stage.flags & SKIP_PREPARE != 0 {
            return true;
        }
        if stage.key.direction > 0 && stage.units[0] == RADIANS {
            let [longitude, latitude] = self.axes;
            if !self.radian_axes()
                || longitude.bounds.abs_upper() > NATIVE_LONGITUDE_LIMIT
                || latitude.bounds.abs_upper() > std::f64::consts::FRAC_PI_2
            {
                return false;
            }
            if stage.flags & OVER == 0 {
                self.wrap();
            }
        }
        true
    }

    pub(super) fn prepare(&mut self, stage: &Stage) -> bool {
        if stage.flags & SKIP_PREPARE != 0 {
            return true;
        }
        match (stage.key.direction > 0, stage.units[0]) {
            (_, WHATEVER) => true,
            // PJ_IO_UNITS_DEGREES has no native wrapper arithmetic. Still
            // require the actual angular unit operation to use degree quanta.
            (_, DEGREES) => self.has_angular_axes([180.0, 90.0]),
            (true, RADIANS) => {
                if !self.radian_axes() {
                    return false;
                }
                if !self.shift_longitude(-stage.frame.prime_meridian)
                    || !self.shift_longitude(-stage.frame.central_meridian)
                {
                    return false;
                }
                if stage.flags & OVER == 0 {
                    self.wrap();
                }
                true
            },
            (false, RADIANS) => {
                self.radian_axes()
                    && matches!(stage.frame.vertical_to_metre, 1.0)
                    && stage.frame.false_z == 0.0
            },
            _ => false,
        }
    }

    pub(super) fn finalize(&mut self, stage: &Stage) -> bool {
        if stage.flags & SKIP_FINALIZE != 0 {
            return self.finite();
        }
        match (stage.key.direction > 0, stage.units[1]) {
            (_, WHATEVER) => self.finite(),
            (_, DEGREES) => self.has_angular_axes([180.0, 90.0]) && self.finite(),
            (true, RADIANS) => {
                self.radian_axes()
                    && matches!(stage.frame.vertical_from_metre, 1.0)
                    && stage.frame.false_z == 0.0
            },
            (false, RADIANS) => {
                if !self.radian_axes()
                    || !self.shift_longitude(stage.frame.prime_meridian)
                    || !self.shift_longitude(stage.frame.central_meridian)
                {
                    return false;
                }
                if stage.flags & OVER == 0 {
                    self.wrap();
                }
                self.finite()
            },
            _ => false,
        }
    }

    pub(super) fn kernel(&mut self, stage: &Stage) -> Result<bool> {
        if stage.surface == Some(NativeSurfaceKernel::SphericalRotation) {
            if !self.radian_axes() {
                return Ok(false);
            }
            // The checked actual kernel is an orientation-preserving sphere
            // rotation; atan2/aasin return these finite angular codomains.
            self.wrap();
            let [_, latitude] = &mut self.axes;
            latitude.bounds =
                Interval::from_bounds(-std::f64::consts::FRAC_PI_2, std::f64::consts::FRAC_PI_2);
            self.latitude_reversed = None;
            // The existing surface law establishes bijectivity, but its current
            // descriptor does not lend the actual three-dimensional coefficients.
            self.normal_basis = None;
            return Ok(true);
        }
        let forward = stage.key.direction > 0;
        match &stage.kernel {
            Kernel::CoordinateSet(set) => Ok(set.active[..2] == [0, 0]
                && set
                    .active
                    .iter()
                    .zip(set.values)
                    .all(|(&active, value)| active == 0 || value.is_finite())),
            Kernel::Common
                if matches!(stage.family, StageFamily::Pipeline | StageFamily::Identity) =>
            {
                Ok(true)
            },
            Kernel::Axis(axis) => {
                use NativeInputAxis::{X, Y};
                let ([source_x, source_y], exchanged) = match axis.order {
                    [0, 1, 2, 3] => ([X, Y], false),
                    [1, 0, 2, 3] => ([Y, X], true),
                    _ => return Ok(false),
                };
                let [x @ (-1 | 1), y @ (-1 | 1), 1, 1] = axis.sign else {
                    return Ok(false);
                };
                let [reflect_x, reflect_y] = if !forward && exchanged {
                    [y < 0, x < 0]
                } else {
                    [x < 0, y < 0]
                };
                let lane = |source, reflected| AngularLane {
                    source,
                    reflected,
                    offset: 0.0,
                };
                Ok(self.permute([lane(source_x, reflect_x), lane(source_y, reflect_y)]))
            },
            Kernel::Units(units) => {
                if !units.time_in.is_empty()
                    || !units.time_out.is_empty()
                    || !matches!(units.vertical_scale, 1.0)
                {
                    return Ok(false);
                }
                let [x, y] = self.axes;
                let mut ranges = LinearRun::new([
                    x.bounds,
                    y.bounds,
                    Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY),
                    Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY),
                ]);
                if !ranges.kernel(stage)? {
                    return Ok(false);
                }
                let [x, y, ..] = ranges.bounds();
                for ((next, lane), bounds) in self.axes.iter_mut().zip(units.horizontal).zip([x, y])
                {
                    let mode = lane.mode;
                    let factor = lane.factor;
                    if mode == 0 && matches!(factor, 1.0) {
                        continue;
                    }
                    let (input, output) = match mode {
                        0 => {
                            let Some(output) = next.conventional_quantum(stage, factor) else {
                                return Ok(false);
                            };
                            (next.quantum, output)
                        },
                        1 | 2 if factor.is_finite() && factor > 0.0 => {
                            lane.directed_quanta(forward)
                        },
                        3 => lane.directed_quanta(forward),
                        _ => return Ok(false),
                    };
                    if !next.uses_quantum(input) || !output.is_finite() || output <= 0.0 {
                        return Ok(false);
                    }
                    let full = next.bounds == Interval::from_bounds(-input, input);
                    next.quantum = output;
                    // Positive native unit operations are monotone; these are
                    // their actual endpoint values, including quantum exceptions.
                    // Do not turn a loose range ULP at the south pole into
                    // fictitious native domain failure.
                    next.bounds = if full {
                        Interval::from_bounds(-output, output)
                    } else {
                        bounds
                    };
                    if let Some(Ok(basis)) = &mut self.normal_basis {
                        basis.arithmetic_roundoff();
                    }
                }
                Ok(self.finite())
            },
            Kernel::Affine(affine) => {
                use NativeInputAxis::{X, Y};

                let matrix = if forward {
                    &affine.forward
                } else {
                    &affine.reverse
                };
                let [x, y, [0.0, 0.0, 1.0, 0.0], [0.0, 0.0, 0.0, 1.0]] = matrix.as_chunks::<4>().0
                else {
                    return Ok(false);
                };
                let [dx, dy, 0.0, 0.0] = affine.offset else {
                    return Ok(false);
                };
                let offsets = [dx, dy];
                let Some(x) = AngularLane::affine(*x, X, offsets, forward) else {
                    return Ok(false);
                };
                let Some(y) = AngularLane::affine(*y, Y, offsets, forward) else {
                    return Ok(false);
                };
                Ok(self.permute([x, y]))
            },
            Kernel::Common
            | Kernel::Projection(_)
            | Kernel::Cartesian
            | Kernel::Helmert(_)
            | Kernel::ZStack { .. } => Ok(false),
        }
    }

    fn permute(&mut self, [first, second]: [AngularLane; 2]) -> bool {
        use NativeInputAxis::{X, Y};
        if matches!((first.source, second.source), (X, X) | (Y, Y)) {
            return false;
        }
        let before = self.axes;
        for (
            slot,
            AngularLane {
                source,
                reflected,
                offset,
            },
        ) in self.axes.iter_mut().zip([first, second])
        {
            let mut axis = source.select(before);
            if !offset.is_finite() || axis.kind == AxisKind::Latitude && offset != 0.0 {
                return false;
            }
            if reflected {
                axis.bounds = Interval::from_bounds(-axis.bounds.upper(), -axis.bounds.lower());
                if axis.kind == AxisKind::Latitude {
                    self.latitude_reversed = self.latitude_reversed.map(|reversed| !reversed);
                }
            }
            if offset != 0.0 {
                self.longitude_shifted = true;
                axis.bounds = axis.bounds.add(Interval::exact(offset));
            }
            self.normal_basis = self.normal_basis.take().map(|basis| {
                basis.and_then(|mut basis| {
                    match axis.kind {
                        AxisKind::Longitude => {
                            basis.reflect_longitude(reflected)?;
                            basis.shift_native_longitude(offset, axis.quantum)?;
                        },
                        AxisKind::Latitude => basis.reflect_latitude(reflected)?,
                    }
                    Ok(basis)
                })
            });
            *slot = axis;
        }
        self.reversed ^= matches!(first.source, Y) ^ (first.reflected != second.reflected);
        self.finite()
    }

    fn finishes(&self, frame: GeographicFrame) -> bool {
        self.finite() && self.has_angular_axes([frame.longitude().half_period(), frame.pole()])
    }
}
