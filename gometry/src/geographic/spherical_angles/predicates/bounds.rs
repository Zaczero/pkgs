//! Outward fixed-point bounds for finite original angular predicates.
//!
//! Each invocation uses integer endpoint arithmetic at one fractional precision.
//! The existing source-angle owner supplies pi; range reduction retains the
//! correlated pi coefficient instead of reducing a rounded scalar phase.

mod quarter;

use super::scalar::Phase;
use super::{Direction, ExactSign, OriginalDirection, SourceAngles};
use crate::error::{ResourceError, Result};
use crate::geographic::cube_basis::{CubeBasis, SignedAxis};
use crate::geometry::interval::Interval;
use crate::geometry::{ExactDyadic, ExactRational};

/// Integer endpoints scaled by the current fixed-point unit.
#[derive(Clone)]
pub(super) struct Bounds {
    lower: ExactDyadic,
    upper: ExactDyadic,
}

/// The two lanes contributing to each X/Y/Z cross-product component.
const fn cyclic_lanes<T>([x, y, z]: &[T; 3]) -> [[&T; 2]; 3] {
    [[y, z], [z, x], [x, y]]
}

/// One predicate precision and its strict pi enclosure.
pub(super) struct Fixed {
    bits: i64,
    unit: ExactDyadic,
    pi: Bounds,
}

impl Fixed {
    pub(super) fn new(bits: i64, angles: &SourceAngles) -> Result<Self> {
        Self::new_with_work(bits, angles, &mut crate::work::Unmetered)
    }

    /// Debit precision-scaled storage before extending pi or creating the grid.
    pub(super) fn new_with_work(
        bits: i64,
        angles: &SourceAngles,
        work: &mut impl crate::work::Work,
    ) -> Result<Self> {
        work.charge_product_into_error(Self::limbs(bits)?, 1)?;
        let mut unit = ExactDyadic::one();
        unit.exponent = bits;
        // SourceAngles::prepare adds 256 guard bits. Request 64 beyond this
        // fixed grid so its strict pi radius narrows with every refinement.
        let extended = angles.prepare_with_work(
            bits.checked_sub(192).ok_or(ResourceError::SizeOverflow)?,
            work,
        )?;
        let angles = extended.as_ref().unwrap_or(angles);
        let two = ExactDyadic::from_i64(2);
        let pi = angles.quarter.try_product(&two)?;
        let error = angles.quarter_error.try_product(&two)?;
        let mut result = Self {
            bits,
            unit,
            pi: Bounds {
                lower: ExactDyadic::zero(),
                upper: ExactDyadic::zero(),
            },
        };
        let lower = result.dyadic(&pi.try_subtract_ref(&error)?)?;
        let upper = result.dyadic(&ExactDyadic::try_add_refs(&pi, &error)?)?;
        result.pi = Bounds {
            lower: lower.lower,
            upper: upper.upper,
        };
        Ok(result)
    }

    fn limbs(bits: i64) -> Result<usize> {
        Ok(usize::try_from(bits)
            .map_err(|_| ResourceError::SizeOverflow)?
            .div_ceil(64)
            .max(1))
    }

    pub(super) fn charge_block(&self, work: &mut impl crate::work::Work) -> Result<()> {
        work.charge_product_into_error(Self::limbs(self.bits)?, 1)
    }

    pub(super) const fn zero(&self) -> Bounds {
        Bounds {
            lower: ExactDyadic::zero(),
            upper: ExactDyadic::zero(),
        }
    }

    fn one(&self) -> Bounds {
        Bounds {
            lower: self.unit.clone(),
            upper: self.unit.clone(),
        }
    }

    fn dyadic(&self, value: &ExactDyadic) -> Result<Bounds> {
        self.rational(&ExactRational::from_dyadic(value.clone()))
    }

    pub(super) fn rational(&self, value: &ExactRational) -> Result<Bounds> {
        let (numerator, denominator) = value.components();
        let mut scaled = numerator.clone();
        scaled.exponent = scaled
            .exponent
            .checked_add(self.bits)
            .ok_or(ResourceError::SizeOverflow)?;
        Ok(Bounds {
            lower: integer_quotient(&scaled, denominator, false)?,
            upper: integer_quotient(&scaled, denominator, true)?,
        })
    }

    pub(super) fn add(&self, first: &Bounds, last: &Bounds) -> Result<Bounds> {
        Ok(Bounds {
            lower: ExactDyadic::try_add_refs(&first.lower, &last.lower)?,
            upper: ExactDyadic::try_add_refs(&first.upper, &last.upper)?,
        })
    }

    fn subtract(&self, first: &Bounds, last: &Bounds) -> Result<Bounds> {
        Ok(Bounds {
            lower: first.lower.try_subtract_ref(&last.upper)?,
            upper: first.upper.try_subtract_ref(&last.lower)?,
        })
    }

    fn divide(&self, value: &Bounds, divisor: &ExactDyadic) -> Result<Bounds> {
        Ok(Bounds {
            lower: integer_quotient(&value.lower, divisor, false)?,
            upper: integer_quotient(&value.upper, divisor, true)?,
        })
    }

    pub(super) fn multiply(&self, first: &Bounds, last: &Bounds) -> Result<Bounds> {
        // An interval of one sign is monotone in the other operand. Only
        // two endpoint products can be extrema; both crossing zero need four.
        let ordered = if first.lower.sign() != ExactSign::Negative {
            Some((first, last, false))
        } else if first.upper.sign() != ExactSign::Positive {
            Some((first, last, true))
        } else if last.lower.sign() != ExactSign::Negative {
            Some((last, first, false))
        } else if last.upper.sign() != ExactSign::Positive {
            Some((last, first, true))
        } else {
            None
        };
        let (lower, upper) = if let Some((signed, other, negative)) = ordered {
            let (lower, upper) = if negative {
                (&other.upper, &other.lower)
            } else {
                (&other.lower, &other.upper)
            };
            let near = if negative {
                &signed.upper
            } else {
                &signed.lower
            };
            let far = if negative {
                &signed.lower
            } else {
                &signed.upper
            };
            let lower_factor = if (lower.sign() == ExactSign::Negative) == negative {
                near
            } else {
                far
            };
            let upper_factor = if (upper.sign() == ExactSign::Positive) == negative {
                near
            } else {
                far
            };
            (
                lower_factor.try_product(lower)?,
                upper_factor.try_product(upper)?,
            )
        } else {
            let a = first.lower.try_product(&last.upper)?;
            let b = first.upper.try_product(&last.lower)?;
            let lower = if a.cmp(&b).is_lt() { a } else { b };
            let a = first.lower.try_product(&last.lower)?;
            let b = first.upper.try_product(&last.upper)?;
            let upper = if a.cmp(&b).is_gt() { a } else { b };
            (lower, upper)
        };
        Ok(Bounds {
            lower: integer_quotient(&lower, &self.unit, false)?,
            upper: integer_quotient(&upper, &self.unit, true)?,
        })
    }

    pub(super) fn sign(&self, value: &Bounds) -> Option<ExactSign> {
        if value.lower.sign() == ExactSign::Positive {
            Some(ExactSign::Positive)
        } else if value.upper.sign() == ExactSign::Negative {
            Some(ExactSign::Negative)
        } else {
            None
        }
    }

    /// Strict sign of an enclosed `base + coefficient * sqrt(discriminant)`.
    /// The caller has already admitted a nonnegative discriminant.
    pub(super) fn radical_sign(
        &self,
        base: &Bounds,
        coefficient: &Bounds,
        discriminant: &Bounds,
    ) -> Result<Option<ExactSign>> {
        let positive = |a: &ExactDyadic, b: &ExactDyadic| -> Result<bool> {
            if b.sign() == ExactSign::Zero {
                return Ok(a.sign() == ExactSign::Positive);
            }
            if b.sign() == ExactSign::Positive {
                if a.sign() == ExactSign::Positive {
                    return Ok(true);
                }
                if discriminant.lower.sign() != ExactSign::Positive {
                    return Ok(false);
                }
                let radical_squared = b.try_product(b)?.try_product(&discriminant.lower)?;
                return Ok(radical_squared
                    .cmp(&a.try_product(a)?.try_product(&self.unit)?)
                    .is_gt());
            }
            if a.sign() != ExactSign::Positive {
                return Ok(false);
            }
            let radical_squared = b.try_product(b)?.try_product(&discriminant.upper)?;
            Ok(a.try_product(a)?
                .try_product(&self.unit)?
                .cmp(&radical_squared)
                .is_gt())
        };
        if positive(&base.lower, &coefficient.lower)? {
            Ok(Some(ExactSign::Positive))
        } else if positive(&base.upper.clone().neg(), &coefficient.upper.clone().neg())? {
            Ok(Some(ExactSign::Negative))
        } else {
            Ok(None)
        }
    }

    /// Approximate an admitted nonzero direction at a common positive scale.
    /// Clearing that scale before conversion avoids underflow when the
    /// intersection of two nearly parallel carrier planes is very small.
    pub(super) fn direction_nomination(
        &self,
        direction: Direction<'_>,
    ) -> Result<Option<[ExactDyadic; 3]>> {
        self.direction_nomination_with_work(direction, &mut crate::work::Unmetered)
    }

    pub(super) fn direction_nomination_with_work(
        &self,
        direction: Direction<'_>,
        work: &mut impl crate::work::Work,
    ) -> Result<Option<[ExactDyadic; 3]>> {
        self.nominate_bounds(&self.direction_with_work(direction, work)?)
    }

    /// Outward component bounds for a pair of exact homogeneous recipes.
    /// One scale for both bounds preserves their shared parameterization.
    pub(super) fn carrier_component_bounds(
        &self,
        endpoints: [Direction<'_>; 2],
        work: &mut impl crate::work::Work,
    ) -> Result<Option<[[Interval; 3]; 2]>> {
        let [first, last] = endpoints;
        let bounds = [
            self.direction_with_work(first, work)?,
            self.direction_with_work(last, work)?,
        ];
        let mut largest = &bounds[0][0].lower;
        for value in bounds
            .iter()
            .flatten()
            .flat_map(|bound| [&bound.lower, &bound.upper])
        {
            if value.cmp_magnitude_with_work(largest, work)?.is_gt() {
                largest = value;
            }
        }
        if largest.is_zero() {
            return Ok(None);
        }
        let scale = largest.try_clone_with_work(work)?.abs();
        let mut convert = |bound: Bounds| -> Result<Interval> {
            let lower =
                ExactRational::new_with_work(bound.lower, scale.try_clone_with_work(work)?, work)?
                    .outward_bounds_with_work(work)?
                    .0;
            let upper =
                ExactRational::new_with_work(bound.upper, scale.try_clone_with_work(work)?, work)?
                    .outward_bounds_with_work(work)?
                    .1;
            Ok(Interval::from_bounds(lower, upper))
        };
        let mut endpoint =
            |[x, y, z]: [Bounds; 3]| -> Result<_> { Ok([convert(x)?, convert(y)?, convert(z)?]) };
        let [first, last] = bounds;
        Ok(Some([endpoint(first)?, endpoint(last)?]))
    }

    /// Nominate both endpoints only when their difference in direction is
    /// resolved on this grid as well. Accurate individual rays alone can
    /// collapse a short span or give it an unrelated tangent.
    pub(super) fn span_nomination(
        &self,
        [a, b]: [Direction<'_>; 2],
    ) -> Result<Option<[[ExactDyadic; 3]; 2]>> {
        let [a, b] = [self.direction(a)?, self.direction(b)?];
        // Keep the endpoint midpoints as dyadics. Their cross, after
        // restoring the common scale, lies inside this very enclosure.
        // Independent rounding of the midpoints would lose that guarantee.
        if self.nominate_bounds(&self.cross(&a, &b)?)?.is_none() {
            return Ok(None);
        }
        Ok(self
            .nominate_bounds(&a)?
            .zip(self.nominate_bounds(&b)?)
            .map(Into::into))
    }

    /// Evaluate an execution station before dropping the shared scale of its
    /// endpoint recipes. Independent endpoint nominations may use distinct
    /// fixed grids and would change the projective clock.
    pub(super) fn carrier_nomination(
        &self,
        [first, last]: [Direction<'_>; 2],
        parameter: &ExactRational,
        zero: [bool; 3],
    ) -> Result<Option<[ExactDyadic; 3]>> {
        let first = self.direction(first)?;
        let last = self.direction(last)?;
        let first_weight = self.rational(&ExactRational::one().try_subtract(parameter)?)?;
        let last_weight = self.rational(parameter)?;
        let lane = |first: &Bounds, last: &Bounds, zero| {
            if zero {
                return Ok(self.zero());
            }
            self.add(
                &self.multiply(first, &first_weight)?,
                &self.multiply(last, &last_weight)?,
            )
        };
        let [ax, ay, az] = &first;
        let [bx, by, bz] = &last;
        let [zx, zy, zz] = zero;
        let bounds = [lane(ax, bx, zx)?, lane(ay, by, zy)?, lane(az, bz, zz)?];
        let Some(middle) = self.nominate_bounds(&bounds)? else {
            return Ok(None);
        };
        let scale = middle
            .iter()
            .max_by(|a, b| a.cmp_magnitude(b))
            .expect("three components");
        for (bound, component) in bounds.iter().zip(&middle) {
            let width = bound.upper.try_subtract_ref(&bound.lower)?;
            // A norm-relative bound alone can drown a representable tiny
            // longitude or latitude. Resolve each lane relative to itself,
            // or bound its error below half the least binary64 subnormal
            // after normalization.
            if width
                .cmp_magnitude_scaled_with_work(component, -60, &mut crate::work::Unmetered)?
                .is_gt()
                && width
                    .cmp_magnitude_scaled_with_work(scale, -1075, &mut crate::work::Unmetered)?
                    .is_gt()
            {
                return Ok(None);
            }
        }
        Ok(Some(middle))
    }

    fn nominate_bounds(&self, bounds: &[Bounds; 3]) -> Result<Option<[ExactDyadic; 3]>> {
        let midpoint_twice = |bound: &Bounds| ExactDyadic::try_add_refs(&bound.lower, &bound.upper);
        let [x, y, z] = bounds;
        let middle = [midpoint_twice(x)?, midpoint_twice(y)?, midpoint_twice(z)?];
        let largest = middle
            .iter()
            .max_by(|a, b| a.cmp_magnitude(b))
            .expect("three components");
        let scale = match largest.sign() {
            ExactSign::Zero => return Ok(None),
            ExactSign::Positive => largest.clone(),
            ExactSign::Negative => largest.clone().neg(),
        };
        for bound in bounds {
            let radius_twice = bound.upper.try_subtract_ref(&bound.lower)?;
            if radius_twice
                .cmp_magnitude_scaled_with_work(&scale, -60, &mut crate::work::Unmetered)?
                .is_gt()
            {
                return Ok(None);
            }
        }
        Ok(Some(middle))
    }

    /// Bound the projected in-circle determinant after clearing each chart
    /// denominator by its positive square. An unresolved enclosure cannot
    /// establish equality and must use the exact fallback.
    pub(super) fn projected_circle(
        &self,
        axes: CubeBasis,
        points: [Direction<'_>; 4],
    ) -> Result<Option<ExactSign>> {
        let row = |point| -> Result<[Bounds; 4]> {
            let ray = self.direction(point)?;
            let component = |axis: SignedAxis| -> Result<Bounds> {
                let value = axis.select(&ray);
                if axis.is_negative() {
                    self.subtract(&self.zero(), value)
                } else {
                    Ok(value.clone())
                }
            };
            let [u_axis, v_axis, depth] = axes.axes();
            let [u, v, w] = [component(u_axis)?, component(v_axis)?, component(depth)?];
            Ok([
                self.multiply(&u, &w)?,
                self.multiply(&v, &w)?,
                self.add(&self.multiply(&u, &u)?, &self.multiply(&v, &v)?)?,
                self.multiply(&w, &w)?,
            ])
        };
        let [a, b, c, d] = points;
        let rows = [row(a)?, row(b)?, row(c)?, row(d)?];
        let minor = |[a, b, c, d]: [&Bounds; 4]| {
            self.subtract(&self.multiply(a, d)?, &self.multiply(b, c)?)
        };
        let mut sum = self.zero();
        circle_terms!(&rows, |left, right, positive| -> Result<()> {
            let product = self.multiply(&minor(left)?, &minor(right)?)?;
            sum = if positive { self.add(&sum, &product)? } else { self.subtract(&sum, &product)? };
            Ok(())
        }, ?);
        Ok(self.sign(&sum))
    }

    /// Strict direction filter before building a Fourier determinant.
    ///
    /// Near-parallel crossings and original/codec residuals can be smaller
    /// than a binary64 component's interval width. Evaluate the original
    /// recipes without expanding and sorting their symbolic products. An
    /// unresolved sign, including exact zero, still needs the original resolver.
    #[cfg(test)]
    pub(super) fn orientation(
        &self,
        first: Direction<'_>,
        middle: Direction<'_>,
        last: Direction<'_>,
    ) -> Result<Option<ExactSign>> {
        self.orientation_with_work(first, middle, last, &mut crate::work::Unmetered)
    }

    pub(super) fn orientation_with_work(
        &self,
        first: Direction<'_>,
        middle: Direction<'_>,
        last: Direction<'_>,
        work: &mut impl crate::work::Work,
    ) -> Result<Option<ExactSign>> {
        let [first, middle, last] = [
            self.direction_with_work(first, work)?,
            self.direction_with_work(middle, work)?,
            self.direction_with_work(last, work)?,
        ];
        let mut sum = self.zero();
        for ((component, a), b) in first
            .iter()
            .zip(cyclic_lanes(&middle))
            .zip(cyclic_lanes(&last))
        {
            let normal = self.cross_lane(a, b)?;
            sum = self.add(&sum, &self.multiply(component, &normal)?)?;
        }
        Ok(self.sign(&sum))
    }

    /// Enclose a homogeneous vector product at this fixed precision.
    fn cross(&self, a: &[Bounds; 3], b: &[Bounds; 3]) -> Result<[Bounds; 3]> {
        let [ax, ay, az] = cyclic_lanes(a);
        let [bx, by, bz] = cyclic_lanes(b);
        Ok([
            self.cross_lane(ax, bx)?,
            self.cross_lane(ay, by)?,
            self.cross_lane(az, bz)?,
        ])
    }

    /// One directed difference of products in its admitted cyclic lane order.
    fn cross_lane(&self, [a, b]: [&Bounds; 2], [c, d]: [&Bounds; 2]) -> Result<Bounds> {
        self.subtract(&self.multiply(a, d)?, &self.multiply(b, c)?)
    }

    fn direction(&self, direction: Direction<'_>) -> Result<[Bounds; 3]> {
        self.direction_with_work(direction, &mut crate::work::Unmetered)
    }

    fn direction_with_work(
        &self,
        direction: Direction<'_>,
        work: &mut impl crate::work::Work,
    ) -> Result<[Bounds; 3]> {
        self.charge_block(work)?;
        match direction {
            Direction::Original(original) => self.original_with_work(original, work),
            Direction::Native(ray) => Ok([
                self.dyadic(&ExactDyadic::from_f64(ray[0]))?,
                self.dyadic(&ExactDyadic::from_f64(ray[1]))?,
                self.dyadic(&ExactDyadic::from_f64(ray[2]))?,
            ]),
            Direction::Half([first, last]) => {
                let first = self.original_with_work(first, work)?;
                let last = self.original_with_work(last, work)?;
                Ok([
                    self.add(&first[0], &last[0])?,
                    self.add(&first[1], &last[1])?,
                    self.add(&first[2], &last[2])?,
                ])
            },
            Direction::Crossing { supports, negative } => {
                let mut normal = |[a, b]: [&OriginalDirection; 2]| {
                    self.cross(
                        &self.original_with_work(a, work)?,
                        &self.original_with_work(b, work)?,
                    )
                };
                let ray = self.cross(&normal(supports[0])?, &normal(supports[1])?)?;
                if negative {
                    let [x, y, z] = ray;
                    let zero = self.zero();
                    Ok([
                        self.subtract(&zero, &x)?,
                        self.subtract(&zero, &y)?,
                        self.subtract(&zero, &z)?,
                    ])
                } else {
                    Ok(ray)
                }
            },
            Direction::FixedPlaneCut {
                support: [a, b],
                plane,
                negative,
            } => {
                let normal = self.cross(
                    &self.original_with_work(a, work)?,
                    &self.original_with_work(b, work)?,
                )?;
                let plane = [
                    self.dyadic(&ExactDyadic::from_f64(plane[0]))?,
                    self.dyadic(&ExactDyadic::from_f64(plane[1]))?,
                    self.dyadic(&ExactDyadic::from_f64(plane[2]))?,
                ];
                let ray = self.cross(&normal, &plane)?;
                if negative {
                    let [x, y, z] = ray;
                    let zero = self.zero();
                    Ok([
                        self.subtract(&zero, &x)?,
                        self.subtract(&zero, &y)?,
                        self.subtract(&zero, &z)?,
                    ])
                } else {
                    Ok(ray)
                }
            },
        }
    }

    fn original_with_work(
        &self,
        original: &OriginalDirection,
        work: &mut impl crate::work::Work,
    ) -> Result<[Bounds; 3]> {
        self.charge_block(work)?;
        let mut trigonometric = |angle: &super::OriginalSphericalAngle| -> Result<[Bounds; 2]> {
            if let Some(values) = super::exact_quarter(angle)? {
                let [sine, cosine] = values.map(|value| self.dyadic(&ExactDyadic::from_f64(value)));
                return Ok([sine?, cosine?]);
            }
            let (quarters, radians) = angle.components();
            if radians.is_zero()
                && let Some(pair) = self.quarter_pair(quarters, work)?
            {
                return Ok(pair);
            }
            let turns = quarters.try_product(&ExactRational::from_f64(0.25))?;
            Ok([
                self.cosine_with_work(
                    &Phase {
                        radians: radians.clone(),
                        turns: turns.try_subtract(&ExactRational::from_f64(0.25))?,
                    },
                    work,
                )?,
                self.cosine_with_work(
                    &Phase {
                        radians: radians.clone(),
                        turns,
                    },
                    work,
                )?,
            ])
        };
        let [sine_longitude, cosine_longitude] = trigonometric(original.site.longitude())?;
        let [sine_latitude, cosine_latitude] = trigonometric(original.site.latitude())?;
        Ok([
            self.multiply(&cosine_latitude, &cosine_longitude)?,
            self.multiply(&cosine_latitude, &sine_longitude)?,
            sine_latitude,
        ])
    }

    #[cfg(test)]
    pub(super) fn cosine(&self, phase: &Phase) -> Result<Bounds> {
        self.cosine_with_work(phase, &mut crate::work::Unmetered)
    }

    pub(super) fn cosine_with_work(
        &self,
        phase: &Phase,
        work: &mut impl crate::work::Work,
    ) -> Result<Bounds> {
        self.charge_block(work)?;
        let half = ExactRational::from_f64(0.5);
        let two = ExactRational::from_f64(2.0);
        let mut turns = if phase.turns.try_cmp(&half)?.is_gt() {
            phase.turns.try_subtract(&ExactRational::one())?
        } else {
            phase.turns.clone()
        };
        let radians = self.rational(&phase.radians)?;
        let raw = self.add(
            &radians,
            &self.multiply(&self.pi, &self.rational(&turns.try_product(&two)?)?)?,
        )?;
        // Reduce by a nearest quarter, retaining its exact correlated pi term.
        // Near a quarter, a tiny sine then replaces cancellation of a long
        // cosine Taylor series. Any integer quarter is valid; an imprecise
        // quotient only widens the residual enclosure.
        let sum = ExactDyadic::try_add_refs(&raw.lower, &raw.upper)?;
        let four = ExactDyadic::from_i64(4);
        let pi = ExactDyadic::try_add_refs(&self.pi.lower, &self.pi.upper)?;
        let count = sum
            .try_product(&ExactDyadic::from_i64(2))?
            .nearest_integer_quotient_ties_to_zero(&pi)?;
        let cycles = count.nearest_integer_quotient_ties_to_zero(&four)?;
        let quadrant =
            (ExactRational::from_dyadic(count.try_subtract_ref(&cycles.try_product(&four)?)?)
                .round()? as i32)
                .rem_euclid(4);
        turns = turns.try_subtract(
            &ExactRational::from_dyadic(count).try_product(&ExactRational::from_f64(0.25))?,
        )?;
        let angle = self.add(
            &radians,
            &self.multiply(&self.pi, &self.rational(&turns.try_product(&two)?)?)?,
        )?;
        let lower_abs = angle.lower.clone().abs();
        let upper_abs = angle.upper.clone().abs();
        let absolute = if lower_abs.cmp(&upper_abs).is_gt() {
            lower_abs
        } else {
            upper_abs
        };
        if absolute
            .cmp(&self.unit.try_product(&ExactDyadic::from_i64(4))?)
            .is_gt()
        {
            return Ok(Bounds {
                lower: self.unit.clone().neg(),
                upper: self.unit.clone(),
            });
        }
        let square = if angle.lower.sign() != ExactSign::Positive
            && angle.upper.sign() != ExactSign::Negative
        {
            Bounds {
                lower: ExactDyadic::zero(),
                upper: integer_quotient(&absolute.try_product(&absolute)?, &self.unit, true)?,
            }
        } else {
            self.multiply(&angle, &angle)?
        };
        let mut term = self.one();
        let mut sum = self.one();
        let sine = quadrant % 2 != 0;
        let mut index = 0_usize;
        loop {
            self.charge_block(work)?;
            index = index.checked_add(1).ok_or(ResourceError::SizeOverflow)?;
            let even = index.checked_mul(2).ok_or(ResourceError::SizeOverflow)?;
            let divisor = if sine {
                even.checked_add(1)
            } else {
                even.checked_sub(1)
            }
            .and_then(|adjacent| adjacent.checked_mul(even))
            .and_then(|value| i64::try_from(value).ok())
            .ok_or(ResourceError::SizeOverflow)?;
            term = self.divide(
                &self.multiply(&term, &square)?,
                &ExactDyadic::from_i64(divisor),
            )?;
            sum = if index.is_multiple_of(2) {
                self.add(&sum, &term)?
            } else {
                self.subtract(&sum, &term)?
            };
            let degree = ExactDyadic::from_i64(
                i64::try_from(even).map_err(|_| ResourceError::SizeOverflow)?,
            )
            .try_product(&self.unit)?;
            if !term.upper.cmp(&ExactDyadic::one()).is_gt() && degree.cmp(&absolute).is_gt() {
                // Subsequent absolute terms decrease; the alternating tail is
                // bounded by the first omitted term, itself below this term.
                let series = Bounds {
                    lower: sum.lower.try_subtract_ref(&term.upper)?,
                    upper: ExactDyadic::try_add_refs(&sum.upper, &term.upper)?,
                };
                // For odd quarters the same positive-term recurrence bounds
                // sinc(residual), including zero; multiply by the signed
                // residual only after enclosing the alternating tail.
                let value = if sine {
                    self.multiply(&angle, &series)?
                } else {
                    series
                };
                return Ok(if matches!(quadrant, 1 | 2) {
                    Bounds {
                        lower: value.upper.neg(),
                        upper: value.lower.neg(),
                    }
                } else {
                    value
                });
            }
        }
    }
}

/// Directed integer division by a positive exact denominator.
fn integer_quotient(
    numerator: &ExactDyadic,
    denominator: &ExactDyadic,
    upward: bool,
) -> Result<ExactDyadic> {
    debug_assert_eq!(denominator.sign(), ExactSign::Positive);
    if let Some(quotient) = numerator.directed_power_of_two_quotient(denominator, upward)? {
        return Ok(quotient);
    }
    let quotient = numerator.nearest_integer_quotient_ties_to_zero(denominator)?;
    let order = quotient.try_product(denominator)?.cmp(numerator);
    if upward && order.is_lt() {
        quotient.try_add(ExactDyadic::one())
    } else if !upward && order.is_gt() {
        quotient.try_subtract(ExactDyadic::one())
    } else {
        Ok(quotient)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_grid_quarter_pair_matches_directed_phase_endpoints() {
        let fine = Fixed::new(80, &SourceAngles::new().unwrap()).unwrap();
        let quarter = ExactRational::from_f64(0.25);
        for degrees in [
            -171.25, -93.0, -89.5, -12.0, -1.0e-21, 3.75, 43.5, 91.25, 167.0,
        ] {
            let q = ExactRational::from_f64(degrees)
                .try_quotient(&ExactRational::from_f64(90.0))
                .unwrap();
            let turns = q.try_product(&quarter).unwrap();
            let pair = fine
                .quarter_pair(&q, &mut crate::work::Unmetered)
                .unwrap()
                .unwrap();
            for (fast, phase) in pair
                .into_iter()
                .zip([turns.try_subtract(&quarter).unwrap(), turns])
            {
                let expected = fine
                    .cosine(&Phase {
                        radians: ExactRational::zero(),
                        turns: phase,
                    })
                    .unwrap();
                assert_eq!(fast.lower, expected.lower, "{degrees}");
                assert_eq!(fast.upper, expected.upper, "{degrees}");
            }
        }
        for q in [0.5, -1.5, 3.0] {
            assert!(
                fine.quarter_pair(&ExactRational::from_f64(q), &mut crate::work::Unmetered)
                    .unwrap()
                    .is_none()
            );
        }
        let refined = Fixed::new(160, &SourceAngles::new().unwrap()).unwrap();
        assert!(
            refined
                .quarter_pair(&quarter, &mut crate::work::Unmetered)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn signed_products_match_all_four_endpoint_reference() {
        let grid = Fixed::new(2, &SourceAngles::new().unwrap()).unwrap();
        let edges = [-7, -3, 0, 4, 11];
        for (i, &a) in edges.iter().enumerate() {
            for &b in edges.iter().skip(i) {
                for (j, &c) in edges.iter().enumerate() {
                    for &d in edges.iter().skip(j) {
                        let first = Bounds {
                            lower: ExactDyadic::from_i64(a),
                            upper: ExactDyadic::from_i64(b),
                        };
                        let last = Bounds {
                            lower: ExactDyadic::from_i64(c),
                            upper: ExactDyadic::from_i64(d),
                        };
                        let result = grid.multiply(&first, &last).unwrap();
                        let products = [a * c, a * d, b * c, b * d];
                        let lower = (*products.iter().min().unwrap() as f64 / 4.0).floor();
                        let upper = (*products.iter().max().unwrap() as f64 / 4.0).ceil();
                        assert_eq!(result.lower, ExactDyadic::from_f64(lower));
                        assert_eq!(result.upper, ExactDyadic::from_f64(upper));
                    }
                }
            }
        }
    }

    #[test]
    fn directed_binary_quotient_encloses_signed_and_exact_endpoints() {
        let divisor = ExactDyadic::from_i64(8);
        for (value, lower, upper) in [
            (0, 0, 0),
            (16, 2, 2),
            (-16, -2, -2),
            (17, 2, 3),
            (-17, -3, -2),
            (-1, -1, 0),
        ] {
            let value = ExactDyadic::from_i64(value);
            assert_eq!(
                integer_quotient(&value, &divisor, false).unwrap(),
                ExactDyadic::from_i64(lower)
            );
            assert_eq!(
                integer_quotient(&value, &divisor, true).unwrap(),
                ExactDyadic::from_i64(upper)
            );
        }
        // The fractional bit sits in a completely discarded limb.
        let value = ExactDyadic::from_parts(false, vec![1, 7, 1], 0);
        let unit = ExactDyadic::from_parts(false, vec![1], 64);
        let lower = ExactDyadic::from_parts(false, vec![7, 1], 0);
        assert_eq!(integer_quotient(&value, &unit, false).unwrap(), lower);
        assert_eq!(
            integer_quotient(&value, &unit, true).unwrap(),
            lower.try_add(ExactDyadic::one()).unwrap()
        );
    }

    #[test]
    fn bounded_crs84_series_contains_independent_fixed_point_bounds() {
        let angles = SourceAngles::new().unwrap();
        let quarter = ExactRational::from_f64(0.25);
        for (degrees, bits) in [
            (45.0, 128),
            ((-45.0_f64).next_up(), 128),
            (30.0, 128),
            (-7.125, 128),
            (2.0_f64.powi(-600), 672),
            (-f64::from_bits(1), 1152),
        ] {
            let fixed = Fixed::new(bits, &angles).unwrap();
            let turns =
                ExactRational::new(ExactDyadic::from_f64(degrees), ExactDyadic::from_i64(360))
                    .unwrap();
            let phases = [turns.try_subtract(&quarter).unwrap(), turns];
            let reference = phases.map(|turns| {
                fixed
                    .cosine(&Phase {
                        radians: ExactRational::zero(),
                        turns,
                    })
                    .unwrap()
            });
            for enclosure in [
                super::super::bounded_sin_cos::<5>(degrees),
                super::super::bounded_sin_cos::<9>(degrees),
            ] {
                for (actual, expected) in enclosure.into_iter().zip(&reference) {
                    let scaled = |edge| {
                        ExactDyadic::from_f64(edge)
                            .try_product(&fixed.unit)
                            .unwrap()
                    };
                    assert!(
                        scaled(actual.lower()).cmp(&expected.lower).is_le(),
                        "{degrees}: lower {actual:?}"
                    );
                    assert!(
                        scaled(actual.upper()).cmp(&expected.upper).is_ge(),
                        "{degrees}: upper {actual:?}"
                    );
                }
            }
        }
    }

    #[rstest::rstest]
    #[case::first_positive(0.25, 1.0, ExactSign::Negative)]
    #[case::first_negative(0.25, -1.0, ExactSign::Positive)]
    #[case::third_positive(0.75, 1.0, ExactSign::Positive)]
    #[case::third_negative(0.75, -1.0, ExactSign::Negative)]
    fn microscopic_quarter_residual_keeps_its_strict_sign(
        #[case] turns: f64,
        #[case] direction: f64,
        #[case] expected: ExactSign,
    ) {
        let mut residual = ExactDyadic::from_f64(direction);
        residual.exponent = -1800;
        let arithmetic = Fixed::new(2048, &SourceAngles::new().unwrap()).unwrap();
        let value = arithmetic
            .cosine(&Phase {
                radians: ExactRational::from_dyadic(residual),
                turns: ExactRational::from_f64(turns),
            })
            .unwrap();
        assert_eq!(arithmetic.sign(&value), Some(expected));
    }

    #[test]
    fn near_parallel_crossings_keep_the_meridian_and_its_two_sides() {
        use crate::geographic::GeographicFrame;
        use crate::geometry::Point;

        let predicates = super::super::Predicates::new().unwrap();
        let site = |x, y| {
            predicates
                .original(GeographicFrame::crs84(), Point::new_raw_xy(x, y))
                .unwrap()
        };
        let south = site(45.0, -60.0);
        let north = site(45.0, 60.0);
        let west = site(45.0_f64.next_down(), -15.0);
        let east = site(45.0_f64.next_up(), 15.0);
        let higher = site(45.0_f64.next_up(), 45.0);
        // Both tilted arcs cross 45 E from west to east. The symmetric
        // arc crosses on the equator and the other strictly north of it.
        let crossing = |end| Direction::Crossing {
            supports: [[&south, &north], [&west, end]],
            negative: true,
        };
        let a = crossing(&east);
        let b = crossing(&higher);
        let arithmetic =
            Fixed::new(super::super::CROSSING_ORIENTATION_BITS, &predicates.angles).unwrap();
        for (c, sign) in [
            (Direction::Original(&east), ExactSign::Negative),
            (Direction::Original(&west), ExactSign::Positive),
            (Direction::Original(&north), ExactSign::Zero),
        ] {
            assert_eq!(
                arithmetic.orientation(a, b, c).unwrap(),
                (sign != ExactSign::Zero).then_some(sign)
            );
            assert_eq!(predicates.orientation(a, b, c).unwrap(), sign);
        }
    }

    #[rstest::rstest]
    #[case::below(45.0_f64.next_down(), Some(ExactSign::Positive), ExactSign::Positive)]
    #[case::equal(45.0, None, ExactSign::Zero)]
    #[case::above(45.0_f64.next_up(), Some(ExactSign::Negative), ExactSign::Negative)]
    fn mixed_codec_filter_resolves_adjacent_angles_without_deciding_zero(
        #[case] longitude: f64,
        #[case] filtered: Option<ExactSign>,
        #[case] expected: ExactSign,
    ) {
        let predicates = super::super::Predicates::new().unwrap();
        let original = predicates
            .original(
                crate::geographic::GeographicFrame::crs84(),
                crate::geometry::Point::new_raw_xy(longitude, 0.0),
            )
            .unwrap();
        // This dyadic center is the sum of the actual 0- and 90-degree rays.
        let directions = [
            Direction::Original(&original),
            Direction::Native([1.0, 1.0, 0.0]),
            Direction::Native([0.0, 0.0, 1.0]),
        ];
        let arithmetic = Fixed::new(128, &predicates.angles).unwrap();
        assert_eq!(
            arithmetic
                .orientation(directions[0], directions[1], directions[2])
                .unwrap(),
            filtered
        );
        assert_eq!(
            predicates
                .orientation(directions[0], directions[1], directions[2])
                .unwrap(),
            expected
        );
    }
}
