//! Ordered coordinate ranges and affine source-to-phase relations.
//!
//! Preparation, kernel and finalization retain their native order. A bounded
//! nonlinear kernel can continue range transport while ending affine ancestry.
//! Unresolved portions remain controller work, not unsupported-input decisions.

use super::affine::longitude::{NATIVE_LONGITUDE_LIMIT, NATIVE_LONGITUDE_SLACK};
use super::affine::{AffineKernel, ExactAffine, NativeAffinePreimage, RatioUnit};
use super::{Backend, Kernel, Projection, Stage, StageProgram, Units};
use crate::crs::{
    GridActivation, GridLookupFrame, GridPhase, GridPhaseState, GridTimeRule, InspectionOutcome,
    NativePhaseKind, NativePhaseMap, SourceCoordinateSheet, StageEvent, StageFamily,
};
use crate::error::Result;
use crate::geometry::interval::Interval;
use crate::geometry::{Bounds, ExactRational, Point};

#[cfg(test)]
mod tests;

pub(super) const SKIP_PREPARE: i32 = 8;
pub(super) const SKIP_FINALIZE: i32 = 16;
pub(super) const OVER: i32 = 1;
pub(super) const GEOCENTRIC_LATITUDE: i32 = 2;
pub(super) const GEOCENTRIC_CARTESIAN: i32 = 4;

/// Axis of a native XY product, in native input order.
#[derive(Clone, Copy)]
pub(crate) enum NativeInputAxis {
    X,
    Y,
}

impl NativeInputAxis {
    /// Select the value associated with this axis in native XY order.
    pub(super) fn select<T>(self, [x, y]: [T; 2]) -> T {
        match self {
            Self::X => x,
            Self::Y => y,
        }
    }

    /// Borrow the selected interval followed by the transverse interval from
    /// native `[min_x, min_y, max_x, max_y]` storage.
    pub(crate) const fn intervals<T>(self, bounds: &[T; 4]) -> [[&T; 2]; 2] {
        let [min_x, min_y, max_x, max_y] = bounds;
        match self {
            Self::X => [[min_x, max_x], [min_y, max_y]],
            Self::Y => [[min_y, max_y], [min_x, max_x]],
        }
    }

    /// Borrow the selected upper endpoint without changing storage order.
    pub(crate) const fn upper_mut<T>(self, bounds: &mut [T; 4]) -> &mut T {
        let [_, _, max_x, max_y] = bounds;
        match self {
            Self::X => max_x,
            Self::Y => max_y,
        }
    }
}

/// An inclusive finite native source-input product.
///
/// This is membership/guard geometry, not a selected operation or a map-domain
/// certificate. Its partition or validated coordinate query owns completeness;
/// native tie rules and ordinary execution require their separate owners.
#[derive(Clone, Copy)]
pub(crate) struct NativeInputProduct {
    bounds: [f64; 4],
}

impl NativeInputProduct {
    /// The partition producer has established finite ordered source bounds.
    pub(super) const fn new(bounds: [f64; 4]) -> Self {
        Self { bounds }
    }

    /// Inclusive minimum X/Y and maximum X/Y in the request's source frame.
    pub(crate) const fn bounds(&self) -> &[f64; 4] {
        &self.bounds
    }

    /// Unite adjacent products along one axis, without adding a native input.
    ///
    /// The other axis must agree. Consecutive representable scalar intervals
    /// have no intervening input, including the single numeric zero. This lends
    /// membership only; map continuity and bank authority belong to the caller.
    #[expect(
        clippy::float_cmp,
        reason = "native product endpoints have exact numeric identity"
    )]
    pub(crate) fn join(self, other: Self, axis: NativeInputAxis) -> Option<Self> {
        let [[&lower, &upper], [&cross_lower, &cross_upper]] = axis.intervals(&self.bounds);
        let [
            [&other_lower, &other_upper],
            [&other_cross_lower, &other_cross_upper],
        ] = axis.intervals(&other.bounds);
        if cross_lower != other_cross_lower
            || cross_upper != other_cross_upper
            || lower > other_lower
            || upper.next_up() < other_lower
        {
            return None;
        }
        let mut bounds = self.bounds;
        *axis.upper_mut(&mut bounds) = upper.max(other_upper);
        Some(Self::new(bounds))
    }

    /// Numeric native comparisons identify both spellings of zero.
    pub(crate) fn contains(&self, point: Point) -> bool {
        let [min_x, min_y, max_x, max_y] = self.bounds;
        min_x <= point.x && point.x <= max_x && min_y <= point.y && point.y <= max_y
    }

    /// Nearest in-product input for a source-free guard, with no field authority.
    ///
    /// This changes only evaluation. An original carrier approach must retain an
    /// authentic parameter on its own curve instead of clamping its coordinates.
    pub(crate) fn guard_input(&self, point: &[ExactRational; 2]) -> Result<Point> {
        fn clamp(value: &ExactRational, lower: f64, upper: f64) -> Result<f64> {
            if value.try_cmp(&ExactRational::from_f64(lower))?.is_lt() {
                Ok(lower)
            } else if value.try_cmp(&ExactRational::from_f64(upper))?.is_gt() {
                Ok(upper)
            } else {
                value.round()
            }
        }

        let [min_x, min_y, max_x, max_y] = self.bounds;
        let [x, y] = point;
        let x = clamp(x, min_x, max_x)?;
        let y = clamp(y, min_y, max_y)?;
        Ok(Point::new_raw_xy(x, y))
    }
}

// Pinned native pj_io_units values.
const CLASSIC: i32 = 1;
const PROJECTED: i32 = 2;
const CARTESIAN: i32 = 3;
pub(super) const RADIANS: i32 = 4;
pub(super) const DEGREES: i32 = 5;
pub(super) const WHATEVER: i32 = 0;

/// Complete source XY with unprovided ancillary lanes, never fabricated Z/time.
pub(super) const fn source_box_input(source: Bounds) -> [Interval; 4] {
    [
        Interval::from_bounds(source.minx(), source.maxx()),
        Interval::from_bounds(source.miny(), source.maxy()),
        Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY),
        Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY),
    ]
}

/// Affine source-to-phase relation and its outward native coordinate enclosure.
///
/// The exact relation nominates source parameters of primitive boundaries.
/// The enclosure includes native arithmetic; neither proves that this phase's
/// reader or a later stage admits the selected source.
pub(crate) struct AffinePhase {
    pub(super) relation: ExactAffine,
    pub(crate) bounds: [Interval; 4],
    /// Every native affine phase admits XY independently of unprovided lanes.
    /// Independent ancillary changes still propagate in the four-lane relation
    /// and bounds; physical record and later reader admission remain separate.
    pub(super) native_xy_defined: bool,
    /// Every actual native prefix step separates the two horizontal axes.
    /// Final exact coefficient cancellation does not manufacture this property.
    pub(super) native_axis_separable: bool,
    /// Independent scalar native arithmetic is monotone on this input box.
    ///
    /// Canonical unit exceptions and normalized-ratio modes require their own
    /// partition before this stronger source-preimage capability is available.
    pub(super) native_axis_monotone: bool,
}

impl AffinePhase {
    /// Source fractions nominated by coordinate lines in this affine phase.
    ///
    /// Native rounding can move the actual stencil transition. These positions
    /// partition the support queries; the returned native strata remain the
    /// authority for subsequent boundary nominations.
    pub(super) fn coordinate_events(
        &self,
        source: [Point; 2],
        axis: usize,
        values: impl IntoIterator<Item = f64>,
    ) -> Result<Vec<f64>> {
        let [first, last] = source.map(|point| {
            self.relation
                .coordinate(axis, [Some(point.x), Some(point.y), None, None])
        });
        let [Some(first), Some(last)] = [first?, last?] else {
            return Ok(Vec::new());
        };
        let delta = last.try_subtract(&first)?;
        if delta.is_zero() {
            return Ok(Vec::new());
        }
        let mut events = Vec::new();
        for value in values {
            let fraction = ExactRational::from_f64(value)
                .try_subtract(&first)?
                .try_quotient(&delta)?;
            if fraction.try_cmp(&ExactRational::zero())?.is_gt()
                && fraction.try_cmp(&ExactRational::one())?.is_lt()
            {
                events.push(fraction.round()?);
            }
        }
        Ok(events)
    }
}

/// Accumulated affine relation paired with the same ordered interval operations.
pub(super) struct LinearRun {
    relation: Option<ExactAffine>,
    bounds: [Interval; 4],
    geometric_reversed: Option<bool>,
    native_xy_defined: bool,
    native_axis_separable: bool,
    native_axis_monotone: bool,
    /// Optional complete backward arithmetic path for source restriction queries.
    preimage: Option<NativeAffinePreimage>,
    /// Native Z-only push/pop lifetime within this ordered walk.
    z_stack: Vec<Interval>,
}

impl LinearRun {
    pub(super) fn new(bounds: [Interval; 4]) -> Self {
        Self {
            relation: Some(ExactAffine::identity()),
            bounds,
            geometric_reversed: Some(false),
            native_xy_defined: true,
            native_axis_separable: true,
            native_axis_monotone: true,
            preimage: None,
            z_stack: Vec::new(),
        }
    }

    /// Use the same native range walk while retaining its invertible XY operations.
    pub(super) fn with_preimage(bounds: [Interval; 4]) -> Self {
        Self {
            preimage: Some(NativeAffinePreimage::new()),
            ..Self::new(bounds)
        }
    }

    /// End this linear phase and lend no prefix as a complete later-stage map.
    pub(super) fn into_preimage(self) -> Option<NativeAffinePreimage> {
        self.preimage
    }

    /// End the recorded affine portion before one nonlinear kernel.
    pub(super) const fn take_preimage(&mut self) -> Option<NativeAffinePreimage> {
        self.preimage.take()
    }

    /// Record the next affine portion without restoring lost affine ancestry.
    ///
    /// Whole-path domain/orientation remain cumulative; only backward arithmetic
    /// recording restarts after a family-owned nonlinear transition.
    pub(super) fn begin_preimage(&mut self) {
        self.preimage = Some(NativeAffinePreimage::new());
    }

    /// Finish one linear portion for the private geometric common-map owner.
    pub(super) const fn take_affine_relation(&mut self) -> Option<ExactAffine> {
        self.relation.take()
    }

    /// Start a local suffix portion without recovering whole-program ancestry.
    ///
    /// Only the conditional source-path composer uses this. Native affine/CORE
    /// entries never restore their relation across a nonlinear grid or projection.
    pub(super) fn begin_affine_portion(&mut self) {
        self.relation = Some(ExactAffine::identity());
    }

    fn append(&mut self, kernel: AffineKernel) -> Result<()> {
        let axes = kernel.independent_axes();
        let separable = axes.is_some();
        self.preimage = self
            .preimage
            .take()
            .zip(axes)
            .map(|(path, axes)| path.append(axes));
        self.bounds = kernel.map_box(self.bounds);
        self.native_xy_defined &= kernel.xy_independent() && finite_xy(self.bounds);
        self.native_axis_separable &= separable;
        self.native_axis_monotone &= separable && finite_xy(self.bounds);
        self.geometric_reversed = self
            .geometric_reversed
            .zip(kernel.geometric_reversed())
            .map(|(before, next)| before ^ next);
        if let Some(relation) = &mut self.relation {
            relation.append(&kernel)?;
        }
        Ok(())
    }

    fn translate(&mut self, axis: usize, offset: f64) -> Result<bool> {
        if offset == 0.0 {
            return Ok(true);
        }
        let mut translation = [0.0; 4];
        *lane_mut(&mut translation, axis) = offset;
        let Some(kernel) = AffineKernel::new(identity_matrix(), translation) else {
            return Ok(false);
        };
        self.append(kernel)?;
        Ok(true)
    }

    fn ratio(&mut self, axis: usize, numerator: f64, denominator: f64) -> Result<bool> {
        self.ratio_with_unit(axis, numerator, denominator, None)
    }

    #[expect(
        clippy::float_cmp,
        reason = "only exact unit factors may skip directed interval arithmetic"
    )]
    fn ratio_with_unit(
        &mut self,
        axis: usize,
        numerator: f64,
        denominator: f64,
        unit: Option<RatioUnit>,
    ) -> Result<bool> {
        if !numerator.is_finite() || !denominator.is_finite() || denominator == 0.0 {
            return Ok(false);
        }
        let bound = lane_mut(&mut self.bounds, axis);
        if axis < 2
            && unit.as_ref().is_some_and(|unit| {
                unit.normalized
                    || [unit.input, -unit.input]
                        .into_iter()
                        .any(|quantum| bound.lower() <= quantum && quantum <= bound.upper())
            })
        {
            self.native_axis_monotone = false;
        }
        self.preimage = self
            .preimage
            .take()
            .and_then(|path| path.ratio(axis, numerator, denominator, unit));
        if axis < 2 {
            if numerator == 0.0 {
                self.geometric_reversed = None;
                self.native_axis_separable = false;
                self.native_axis_monotone = false;
            } else if numerator.is_sign_negative() != denominator.is_sign_negative() {
                self.geometric_reversed = self.geometric_reversed.map(|reversed| !reversed);
            }
        }
        if numerator != 1.0 {
            *bound = bound.mul(Interval::exact(numerator));
        }
        if denominator != 1.0 {
            *bound = bound.div(Interval::exact(denominator));
        }
        self.native_xy_defined &= finite_xy(self.bounds);
        if let Some(relation) = &mut self.relation {
            relation.append_ratio(axis, numerator, denominator)?;
        }
        Ok(true)
    }

    pub(super) fn into_affine(self) -> Option<AffinePhase> {
        Some(AffinePhase {
            relation: self.relation?,
            bounds: self.bounds,
            native_xy_defined: self.native_xy_defined && self.z_stack.is_empty(),
            native_axis_separable: self.native_axis_separable && self.native_xy_defined,
            native_axis_monotone: self.native_axis_monotone
                && self.native_axis_separable
                && self.native_xy_defined,
        })
    }

    pub(super) const fn bounds(&self) -> [Interval; 4] {
        self.bounds
    }

    pub(super) const fn geometric_reversed(&self) -> Option<bool> {
        self.geometric_reversed
    }

    pub(super) const fn native_xy_defined(&self) -> bool {
        self.native_xy_defined && self.z_stack.is_empty()
    }

    /// Continue one complete geodetic/Helmert/geodetic horizontal family.
    pub(super) fn datum_output(
        &mut self,
        image: [Interval; 3],
        regular: bool,
        domain_admitted: bool,
    ) {
        self.grid_output([image[0], image[1]], regular, domain_admitted, true);
        self.bounds[2] = image[2];
    }

    /// A nonlinear kernel ends exact affine ancestry, while ranges continue.
    pub(super) fn grid_output(
        &mut self,
        image: [Interval; 2],
        regular: bool,
        domain_admitted: bool,
        ancillary_preserved: bool,
    ) {
        [self.bounds[0], self.bounds[1]] = image;
        if !ancillary_preserved {
            self.bounds[2] = Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY);
            self.bounds[3] = Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY);
        }
        self.relation = None;
        self.preimage = None;
        self.native_axis_monotone = false;
        self.native_xy_defined &= domain_admitted && finite_xy(self.bounds);
        if !regular {
            self.geometric_reversed = None;
        }
    }

    /// Continue a family-owned nonlinear XY image without affine ancestry.
    ///
    /// Projection kernels preserve ancillary lanes. A complete physical angular
    /// prefix can identify longitude wraps on the source sphere; a literal
    /// native bank or an earlier nonlinear range cannot supply that authority.
    pub(super) fn projection_output(
        &mut self,
        image: [Interval; 2],
        reversed: Option<bool>,
        physical_prefix: Option<bool>,
    ) {
        [self.bounds[0], self.bounds[1]] = image;
        self.relation = None;
        self.preimage = None;
        self.native_axis_monotone = false;
        // Projection admission is owned by the directional composition. Keep
        // framing safety independently available for a selected-source loan.
        self.native_xy_defined &= finite_xy(self.bounds);
        self.geometric_reversed = physical_prefix
            .or(self.geometric_reversed)
            .zip(reversed)
            .map(|(before, next)| before ^ next);
    }

    pub(super) fn enter(&mut self, stage: &Stage) -> bool {
        // The native compensated identity phase precedes ordinary preparation.
        // It is not interchangeable with a rounded frame translation.
        if stage.frame.has_identity_phase != 0 {
            return false;
        }
        if stage.flags & SKIP_PREPARE != 0 || stage.key.direction < 0 || stage.units[0] != RADIANS {
            return true;
        }
        if stage.flags & GEOCENTRIC_LATITUDE != 0
            || !finite_xy(self.bounds)
            || self.bounds[0].abs_upper() > NATIVE_LONGITUDE_LIMIT
            || self.bounds[1].lower() < -std::f64::consts::FRAC_PI_2
            || self.bounds[1].upper() > std::f64::consts::FRAC_PI_2
        {
            return false;
        }
        // Native normalizes before its auxiliaries, independently of the later
        // prime/central-meridian subtraction. A finite image is not one bank.
        stage.flags & OVER != 0 || self.normalize_longitude()
    }

    /// Ordinary native preparation rejects HUGE_VAL in XYZ, but not omitted T.
    /// Finite-success transport can continue when an ancillary guard is unknown.
    pub(super) fn ordinary_preparation(&self, stage: &Stage) -> bool {
        stage.flags & SKIP_PREPARE != 0
            || self.bounds[..3]
                .iter()
                .all(|axis| axis.upper() != f64::INFINITY)
    }

    /// Enclose native adjlon without restoring ancestry across a mixed cut.
    fn normalize_longitude(&mut self) -> bool {
        let longitude = self.bounds[0];
        if !longitude.lower().is_finite() || !longitude.upper().is_finite() {
            return false;
        }
        let cut = std::f64::consts::PI + NATIVE_LONGITUDE_SLACK;
        if longitude.abs_upper() < cut {
            return true;
        }
        self.preimage = self
            .preimage
            .take()
            .map(|path| path.longitude_wrap(longitude));
        self.relation = None;
        // Local monotonicity of one turn does not identify it with another
        // source use's turn. Keep finite transport and backward arithmetic, but
        // require separate source-bank evidence before any global gluing.
        self.geometric_reversed = None;
        self.native_axis_monotone = false;
        if longitude.abs_upper() > NATIVE_LONGITUDE_LIMIT {
            // Inverse output and meridian offsets do not inherit the forward
            // input guard. Keep native's large cancellation residuals instead
            // of replacing them with an ideal principal-period remainder.
            let Some(image) = super::affine::longitude::image(longitude) else {
                return false;
            };
            self.bounds[0] = image;
            return finite_xy(self.bounds);
        }
        let outside = longitude.upper() < -cut || longitude.lower() > cut;
        let first = ((longitude.lower() + std::f64::consts::PI) / std::f64::consts::TAU).floor();
        let last = ((longitude.upper() + std::f64::consts::PI) / std::f64::consts::TAU).floor();
        #[expect(
            clippy::float_cmp,
            reason = "the computed integral turn must be identical at both ends"
        )]
        if outside && first == last {
            self.bounds[0] = longitude
                .add(Interval::exact(std::f64::consts::PI))
                .sub(Interval::exact(std::f64::consts::TAU * first))
                .sub(Interval::exact(std::f64::consts::PI));
        } else {
            let limit = cut.next_up();
            self.bounds[0] = Interval::from_bounds(-limit, limit);
        }
        finite_xy(self.bounds)
    }

    pub(super) fn prepare_kernel(&mut self, stage: &Stage) -> Result<bool> {
        if stage.flags & SKIP_PREPARE != 0 {
            return Ok(true);
        }
        let frame = stage.frame;
        if stage.key.direction > 0 {
            if stage.units[0] == RADIANS {
                if !self.translate(0, -frame.prime_meridian)?
                    || !self.translate(0, -frame.central_meridian)?
                {
                    return Ok(false);
                }
                return Ok(stage.flags & OVER != 0 || self.normalize_longitude());
            }
            return Ok(true);
        }
        match stage.units[0] {
            CLASSIC | PROJECTED => {
                for (axis, (factor, offset)) in [
                    (frame.to_metre, frame.false_x),
                    (frame.to_metre, frame.false_y),
                    (frame.vertical_to_metre, frame.false_z),
                ]
                .into_iter()
                .enumerate()
                {
                    if !self.ratio(axis, factor, 1.0)? || !self.translate(axis, -offset)? {
                        return Ok(false);
                    }
                }
                if stage.units[0] == CLASSIC {
                    // Native inv_prepare multiplies by its retained ra AFTER
                    // unit conversion and false-origin subtraction. Dividing
                    // by a instead changes rounding and can change the model
                    // when a projection constructor overrides either value.
                    for axis in 0..2 {
                        if !self.ratio(axis, frame.inverse_semi_major, 1.0)? {
                            return Ok(false);
                        }
                    }
                }
                Ok(true)
            },
            CARTESIAN => {
                if stage.flags & GEOCENTRIC_CARTESIAN != 0 {
                    return Ok(false);
                }
                for axis in 0..3 {
                    if !self.ratio(axis, frame.to_metre, 1.0)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            },
            RADIANS => Ok(self.ratio(2, frame.vertical_to_metre, 1.0)?
                && self.translate(2, -frame.false_z)?),
            _ => Ok(true),
        }
    }

    pub(super) fn kernel(&mut self, stage: &Stage) -> Result<bool> {
        let forward = stage.key.direction > 0;
        let kernel = match &stage.kernel {
            Kernel::Affine(value) => {
                let coefficients = if forward {
                    &value.forward
                } else {
                    &value.reverse
                };
                let ([x, y, z, t], []) = coefficients.as_chunks::<4>() else {
                    unreachable!("the native descriptor contains four complete coefficient rows");
                };
                let matrix = [*x, *y, *z, *t];
                if forward {
                    AffineKernel::new(matrix, value.offset)
                } else {
                    AffineKernel::inverse(matrix, value.offset)
                }
            },
            Kernel::Axis(value) => {
                let mut matrix = [[0.0; 4]; 4];
                for (row, (&column, &sign)) in value.order.iter().zip(&value.sign).enumerate() {
                    let column = column as usize;
                    let (row, column) = if forward {
                        (row, column)
                    } else {
                        (column, row)
                    };
                    *lane_mut(lane_mut(&mut matrix, row), column) = f64::from(sign);
                }
                AffineKernel::new(matrix, [0.0; 4])
            },
            Kernel::Units(units) => return self.units(units, forward),
            Kernel::CoordinateSet(set) => return self.coordinate_set(set),
            Kernel::Projection(Some(projection)) => {
                let Projection::Cylindrical(profile) = projection.as_ref() else {
                    return Ok(false);
                };
                let Some(channels) = profile.affine_channels() else {
                    return Ok(false);
                };
                return if forward {
                    Ok(self.ratio(0, channels.longitude_scale, 1.0)?
                        && self.ratio(
                            1,
                            channels.latitude_multiplier,
                            channels.latitude_divisor,
                        )?
                        && self.translate(1, -channels.latitude_origin)?)
                } else {
                    Ok(self.ratio(0, 1.0, channels.longitude_scale)?
                        && self.translate(1, channels.latitude_origin)?
                        && self.ratio(
                            1,
                            channels.latitude_divisor,
                            channels.latitude_multiplier,
                        )?)
                };
            },
            Kernel::ZStack { push: true } => {
                self.z_stack.push(self.bounds[2]);
                return Ok(true);
            },
            Kernel::ZStack { push: false } => {
                let Some(z) = self.z_stack.pop() else {
                    return Ok(false);
                };
                self.bounds[2] = z;
                return Ok(true);
            },
            Kernel::Common
                if matches!(stage.family, StageFamily::Pipeline | StageFamily::Identity) =>
            {
                return Ok(true);
            },
            Kernel::Common | Kernel::Projection(None) | Kernel::Cartesian | Kernel::Helmert(_) => {
                return Ok(false);
            },
        };
        let Some(kernel) = kernel else {
            return Ok(false);
        };
        self.append(kernel)?;
        Ok(true)
    }

    /// Native set callbacks overwrite prescribed lanes in BOTH directions.
    ///
    /// The exact relation and all four ranges retain that overwrite. Ancillary
    /// sets preserve XY capabilities but do not supply missing source records or
    /// time admission. Nonfinite ancillary values carry no exact affine law.
    fn coordinate_set(&mut self, set: &proj_sys::GometryProjCoordinateSet) -> Result<bool> {
        for (axis, (&active, &value)) in set.active.iter().zip(&set.values).enumerate() {
            if active == 0 {
                continue;
            }
            if !value.is_finite() {
                if axis < 2 {
                    return Ok(false);
                }
                *lane_mut(&mut self.bounds, axis) = Interval::exact(value);
                self.relation = None;
                continue;
            }
            let mut matrix = identity_matrix();
            *lane_mut(&mut matrix, axis) = [0.0; 4];
            let mut offset = [0.0; 4];
            *lane_mut(&mut offset, axis) = value;
            self.append(
                AffineKernel::new(matrix, offset)
                    .expect("finite coordinate overwrite is an affine forward relation"),
            )?;
        }
        Ok(true)
    }

    #[expect(
        clippy::float_cmp,
        reason = "exact unit factors and angular quanta preserve the native closed boundary"
    )]
    fn units(&mut self, units: &Units, forward: bool) -> Result<bool> {
        if !units.time_in.is_empty() || !units.time_out.is_empty() {
            self.geometric_reversed = None;
            self.native_xy_defined = false;
            self.relation = None;
            self.preimage = None;
        }
        if units.time_in != units.time_out {
            return Ok(false);
        }
        for (axis, lane) in units.horizontal.into_iter().enumerate() {
            let input = *lane_mut(&mut self.bounds, axis);
            let factor = lane.factor;
            let mode = lane.mode;
            let (input_quantum, output_quantum) = lane.directed_quanta(forward);
            let (numerator, denominator) = match (mode, forward) {
                (0 | 1, true) | (2, false) => (factor, 1.0),
                (0 | 1, false) | (2, true) => (1.0, factor),
                (3, _) => (output_quantum, input_quantum),
                _ => return Ok(false),
            };
            let unit = (mode != 0).then_some(RatioUnit {
                input: input_quantum,
                output: output_quantum,
                normalized: mode == 3,
            });
            if !self.ratio_with_unit(axis, numerator, denominator, unit)? {
                return Ok(false);
            }
            let bound = lane_mut(&mut self.bounds, axis);
            if mode == 3 {
                // Native normalizes exponents, then divides and multiplies the
                // mantissas before scalbn. Include its final subnormal rounding
                // as well as the alternate order's two ordinary roundings.
                *bound = Interval::from_bounds(
                    bound.lower().next_down().next_down(),
                    bound.upper().next_up().next_up(),
                );
            }
            if mode != 0 {
                for (from, to) in [
                    (input_quantum, output_quantum),
                    (-input_quantum, -output_quantum),
                ] {
                    if input.lower() <= from && from <= input.upper() {
                        *bound =
                            Interval::from_bounds(bound.lower().min(to), bound.upper().max(to));
                    }
                }
                // Modes 1 and 2 execute one monotone multiply or divide,
                // with the admitted angular quantum mapped exactly. Preserve
                // that closed bank instead of widening its extrema past the
                // native longitude or latitude boundary.
                let quantum_image = if numerator == 1.0 {
                    input_quantum / denominator
                } else {
                    input_quantum * numerator
                };
                if matches!(mode, 1 | 2)
                    && numerator > 0.0
                    && denominator > 0.0
                    && input_quantum > 0.0
                    && quantum_image == output_quantum
                    && input.lower() >= -input_quantum
                    && input.upper() <= input_quantum
                {
                    *bound = Interval::from_bounds(
                        bound.lower().max(-output_quantum),
                        bound.upper().min(output_quantum),
                    );
                }
            }
        }
        if forward {
            self.ratio(2, units.vertical_scale, 1.0)
        } else {
            self.ratio(2, 1.0, units.vertical_scale)
        }
    }

    pub(super) fn finalize_kernel(&mut self, stage: &Stage) -> Result<bool> {
        if stage.flags & SKIP_FINALIZE != 0 {
            return Ok(true);
        }
        let frame = stage.frame;
        if stage.key.direction < 0 {
            if stage.units[1] != RADIANS {
                return Ok(true);
            }
            if stage.flags & GEOCENTRIC_LATITUDE != 0
                || !self.translate(0, frame.prime_meridian)?
                || !self.translate(0, frame.central_meridian)?
            {
                return Ok(false);
            }
            return Ok(stage.flags & OVER != 0 || self.normalize_longitude());
        }
        match stage.units[1] {
            CLASSIC | PROJECTED => {
                if stage.units[1] == CLASSIC
                    && (!self.ratio(0, frame.semi_major, 1.0)?
                        || !self.ratio(1, frame.semi_major, 1.0)?)
                {
                    return Ok(false);
                }
                for (axis, (offset, factor)) in [
                    (frame.false_x, frame.from_metre),
                    (frame.false_y, frame.from_metre),
                    (frame.false_z, frame.vertical_from_metre),
                ]
                .into_iter()
                .enumerate()
                {
                    if !self.translate(axis, offset)? || !self.ratio(axis, factor, 1.0)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            },
            CARTESIAN => {
                if stage.flags & GEOCENTRIC_CARTESIAN != 0 {
                    return Ok(false);
                }
                for axis in 0..3 {
                    if !self.ratio(axis, frame.from_metre, 1.0)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            },
            RADIANS => {
                if stage.has_longitude_wrap {
                    return Ok(false);
                }
                Ok(self.translate(2, frame.false_z)?
                    && self.ratio(2, frame.vertical_from_metre, 1.0)?)
            },
            _ => Ok(true),
        }
    }
}

/// Select one axis of the fixed native X/Y/Z/T descriptor or its matching bounds.
#[expect(
    clippy::indexing_slicing,
    reason = "lane ordinals enumerate four native entries or are narrowed by the issuing native axis descriptor"
)]
const fn lane_mut<T>(lanes: &mut [T; 4], axis: usize) -> &mut T {
    &mut lanes[axis]
}

fn identity_matrix() -> [[f64; 4]; 4] {
    std::array::from_fn(|row| std::array::from_fn(|column| if row == column { 1.0 } else { 0.0 }))
}

/// Later cancellation cannot readmit an earlier nonfinite native XY phase.
fn finite_xy(bounds: [Interval; 4]) -> bool {
    bounds[..2]
        .iter()
        .all(|range| range.lower().is_finite() && range.upper().is_finite())
}

impl StageProgram<'_, '_> {
    /// Compose this complete fixed operation, never an observed prefix.
    ///
    /// Unknown kernels, adaptive selection and unresolved coordinate sheets
    /// provide no whole-affine capability. The ordinary executor remains usable.
    pub(super) fn whole_affine(&self, input: [Interval; 4]) -> Result<Option<AffinePhase>> {
        if self.receipt != self.request.selection_policy_receipt() {
            return Err(crate::error::ErrorKind::SelectionPolicyChanged.into());
        }
        if self.external_motion {
            return Ok(None);
        }
        let table = match &self.backend {
            Backend::Identity => return Ok(LinearRun::new(input).into_affine()),
            Backend::Native { table } => table,
            Backend::Local => return Ok(None),
        };
        let Some(walk) = table.complete_walk() else {
            return Ok(None);
        };
        if table
            .stages()
            .iter()
            .any(|stage| stage.family == StageFamily::AdaptiveSelection)
        {
            return Ok(None);
        }
        let sheet = self.request.source_coordinate_sheet();
        if let SourceCoordinateSheet::Geographic(_) = sheet {
            for longitude in [input[0].lower(), input[0].upper()] {
                if !longitude.is_finite() || !sheet.keeps_longitude(longitude)? {
                    return Ok(None);
                }
            }
        }
        let mut run = LinearRun::new(input);
        for event in walk.iter() {
            let stage = event.stage;
            let available = match event.phase {
                StageEvent::Enter => run.enter(stage),
                StageEvent::Kernel => run.prepare_kernel(stage)? && run.kernel(stage)?,
                StageEvent::KernelOutput => run.finalize_kernel(stage)?,
                StageEvent::Leave
                | StageEvent::Omitted
                | StageEvent::LookupEnter
                | StageEvent::LookupLeave => true,
            };
            if !available {
                return Ok(None);
            }
        }
        if self.receipt != self.request.selection_policy_receipt() {
            return Err(crate::error::ErrorKind::SelectionPolicyChanged.into());
        }
        Ok(run.into_affine())
    }

    /// Complete affine suffix after an actually observed raw nonlinear kernel.
    ///
    /// Whole-source affine preparation has its separate owning entry point.
    pub(super) fn raw_affine_suffix(
        &self,
        mapping: &NativePhaseMap<'_, '_>,
        input: [Interval; 4],
    ) -> Result<Option<AffinePhase>> {
        if self.receipt != self.request.selection_policy_receipt() {
            return Err(crate::error::ErrorKind::SelectionPolicyChanged.into());
        }
        if self.external_motion {
            return Ok(None);
        }
        if !mapping.belongs_to(self.request) || mapping.kind() != NativePhaseKind::KernelOutput {
            return Ok(None);
        }
        mapping.check_selection()?;
        let Some(table) = self.backend.complete_table() else {
            return Ok(None);
        };
        let Some(stage) = table.stages().iter().find(|stage| {
            stage.key.identity == mapping.identity() && stage.key.direction == mapping.direction()
        }) else {
            return Ok(None);
        };
        self.affine_suffix_after(stage, input)
    }

    /// Pure affine finalization after one unique captured nonlinear occurrence.
    ///
    /// This issues source/range facts without manufacturing a successful raw
    /// output observation. CORE callers still enter through raw_affine_suffix,
    /// which independently requires their actual same-execution KernelOutput.
    pub(super) fn affine_suffix_after(
        &self,
        wanted: &Stage,
        input: [Interval; 4],
    ) -> Result<Option<AffinePhase>> {
        if self.receipt != self.request.selection_policy_receipt() {
            return Err(crate::error::ErrorKind::SelectionPolicyChanged.into());
        }
        if self.external_motion {
            return Ok(None);
        }
        let Backend::Native { table } = &self.backend else {
            return Ok(None);
        };
        let Some(walk) = table.complete_walk() else {
            return Ok(None);
        };
        if table
            .stages()
            .iter()
            .any(|stage| stage.family == StageFamily::AdaptiveSelection)
            || walk
                .stages_in_phase(StageEvent::KernelOutput)
                .filter(|(_, stage)| std::ptr::eq(*stage, wanted))
                .count()
                != 1
        {
            return Ok(None);
        }
        let stage = wanted;
        // A container or later linear stage already contains its child's
        // finalized coordinates. It cannot recover that child's narrowing.
        if !matches!(
            &stage.kernel,
            Kernel::Common | Kernel::Projection(_) | Kernel::Cartesian | Kernel::Helmert(_)
        ) || matches!(stage.family, StageFamily::Pipeline | StageFamily::Identity)
            || stage.frame.has_identity_phase != 0
        {
            return Ok(None);
        }
        let mut active = false;
        let mut run = LinearRun::new(input);
        for event in walk.iter() {
            let stage = event.stage;
            if !active {
                active = event.phase == StageEvent::KernelOutput && std::ptr::eq(stage, wanted);
                if !active {
                    continue;
                }
            }
            let available = match event.phase {
                StageEvent::Enter => run.enter(stage),
                StageEvent::Kernel => run.prepare_kernel(stage)? && run.kernel(stage)?,
                StageEvent::KernelOutput => run.finalize_kernel(stage)?,
                StageEvent::Leave
                | StageEvent::Omitted
                | StageEvent::LookupEnter
                | StageEvent::LookupLeave => true,
            };
            if !available {
                return Ok(None);
            }
        }
        if self.receipt != self.request.selection_policy_receipt() {
            return Err(crate::error::ErrorKind::SelectionPolicyChanged.into());
        }
        Ok(if active { run.into_affine() } else { None })
    }

    /// Enclose an affine source-to-phase portion of this same held operation.
    ///
    /// Unknown nonlinear portions and wrap crossings return `None`. They do
    /// not authorize rejection or admission of the source interval.
    pub(crate) fn affine_phase(
        &self,
        mapping: &NativePhaseMap<'_, '_>,
        input: [Interval; 4],
    ) -> Result<Option<AffinePhase>> {
        if !mapping.belongs_to(self.request)
            || self.receipt != self.request.selection_policy_receipt()
        {
            return Ok(None);
        }
        if self.external_motion {
            return Ok(None);
        }
        let Backend::Native { table } = &self.backend else {
            return Ok(None);
        };
        let Some(walk) = table.complete_walk() else {
            return Ok(None);
        };
        if table
            .stages()
            .iter()
            .any(|stage| stage.family == StageFamily::AdaptiveSelection)
        {
            return Ok(None);
        }
        let sheet = self.request.source_coordinate_sheet();
        if let SourceCoordinateSheet::Geographic(_) = sheet {
            for longitude in [input[0].lower(), input[0].upper()] {
                if !longitude.is_finite() || !sheet.keeps_longitude(longitude)? {
                    return Ok(None);
                }
            }
        }
        let mut run = LinearRun::new(input);
        for event in walk.iter() {
            let stage = event.stage;
            let target = stage.key.identity == mapping.identity()
                && stage.key.direction == mapping.direction();
            match event.phase {
                StageEvent::Enter => {
                    if !run.enter(stage) {
                        return Ok(None);
                    }
                },
                StageEvent::Kernel => {
                    if !run.prepare_kernel(stage)? {
                        return Ok(None);
                    }
                    if target {
                        match mapping.kind() {
                            NativePhaseKind::PreparedInput => {
                                return Ok(run.into_affine());
                            },
                            NativePhaseKind::Lookup {
                                phase: 0,
                                iteration: 0,
                            } => {
                                let (
                                    InspectionOutcome::Complete,
                                    Some(GridPhaseState::Available(relation)),
                                ) = mapping.grid_phase(GridPhase::Main)?
                                else {
                                    return Ok(None);
                                };
                                if relation.activation != GridActivation::Always
                                    || relation.lookup_frame != GridLookupFrame::StageInput
                                    || !matches!(relation.time, GridTimeRule::None)
                                {
                                    return Ok(None);
                                }
                                if stage.key.direction < 0
                                    && (!run.translate(0, -relation.offset[0])?
                                        || !run.translate(1, -relation.offset[1])?)
                                {
                                    return Ok(None);
                                }
                                return Ok(run.into_affine());
                            },
                            NativePhaseKind::Lookup { .. } => return Ok(None),
                            NativePhaseKind::KernelOutput => {},
                        }
                    }
                    if !run.kernel(stage)? {
                        return Ok(None);
                    }
                },
                StageEvent::KernelOutput => {
                    if target && mapping.kind() == NativePhaseKind::KernelOutput {
                        return Ok(run.into_affine());
                    }
                    if !run.finalize_kernel(stage)? {
                        return Ok(None);
                    }
                },
                StageEvent::Leave
                | StageEvent::Omitted
                | StageEvent::LookupEnter
                | StageEvent::LookupLeave => {},
            }
        }
        Ok(None)
    }
}
