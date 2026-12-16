//! Linear relations copied from one held operation's resolved stage facts.
//!
//! Prefix transport pairs outward coordinate boxes with exact composition for
//! source-boundary nominations. Nonlinear kernels, coordinate execution and
//! operation selection remain at their existing owners.

use std::borrow::Borrow;

use crate::error::Result;
use crate::geometry::ExactRational;
use crate::geometry::interval::Interval;
use crate::geometry::numerics::product::ExactSign;

pub(super) mod longitude;
mod preimage;
pub(super) use preimage::{NativeAffinePreimage, RatioUnit};

/// A resolved four-coordinate affine relation, in native X/Y/Z/time order.
#[derive(Clone, Copy)]
pub(super) struct AffineKernel {
    matrix: [[f64; 4]; 4],
    translation: Translation,
}

/// Keep native inverse subtraction ahead of multiplication in range transport.
#[derive(Clone, Copy)]
enum Translation {
    Before([f64; 4]),
    After([f64; 4]),
}

/// Test the Z/time coefficients of X and Y, in native row order.
/// Both signed zeros are independent; a nonfinite coefficient is not.
pub(super) fn horizontal_ignores_ancillaries(coefficients: [[f64; 2]; 2]) -> bool {
    coefficients.into_iter().flatten().all(|value| value == 0.0)
}

/// A lane of a native horizontal input or output pair.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum HorizontalAxis {
    X,
    Y,
}

impl HorizontalAxis {
    /// Position in existing XY-ordered arrays.
    pub(super) const fn index(self) -> usize {
        match self {
            Self::X => 0,
            Self::Y => 1,
        }
    }
}

/// Input axes paired to the two native output rows.
#[derive(Clone, Copy, PartialEq)]
enum AxisOrder {
    Forward,
    Swapped,
}

impl AxisOrder {
    const fn apply<T: Copy>(self, [x, y]: [T; 2]) -> [T; 2] {
        match self {
            Self::Forward => [x, y],
            Self::Swapped => [y, x],
        }
    }
}

/// Native translation and its evaluation order, in output-row order.
#[derive(Clone, Copy, PartialEq)]
enum AxisTranslation {
    Before([f64; 2]),
    After([f64; 2]),
}

/// Only the nonzero XY terms of an admitted independent-axis native kernel.
/// Ancillary lanes and the full geometric affine map stay with `AffineKernel`.
#[derive(Clone, Copy, PartialEq)]
pub(super) struct IndependentAxes {
    order: AxisOrder,
    coefficients: [f64; 2],
    translation: AxisTranslation,
}

impl AffineKernel {
    /// Admit a permutation of independent monotone XY operations.
    /// A final diagonal relation alone cannot establish this after mixed-axis cancellation.
    pub(super) fn independent_axes(&self) -> Option<IndependentAxes> {
        if !self.xy_independent() {
            return None;
        }
        let [[xx, xy, ..], [yx, yy, ..], ..] = self.matrix;
        let (order, coefficients) = if xy == 0.0 && yx == 0.0 && xx != 0.0 && yy != 0.0 {
            (AxisOrder::Forward, [xx, yy])
        } else if xx == 0.0 && yy == 0.0 && xy != 0.0 && yx != 0.0 {
            (AxisOrder::Swapped, [xy, yx])
        } else {
            return None;
        };
        let translation = match self.translation {
            Translation::Before([x, y, ..]) => AxisTranslation::Before(order.apply([x, y])),
            Translation::After([x, y, ..]) => AxisTranslation::After([x, y]),
        };
        Some(IndependentAxes {
            order,
            coefficients,
            translation,
        })
    }

    /// Horizontal output does not read the current Z or time lanes.
    ///
    /// Those lanes may still be transformed and must propagate through the full
    /// relation/range for later consumers. This grants no ancillary preservation
    /// or physical-height/time admission.
    pub(super) fn xy_independent(&self) -> bool {
        let [[_, _, xz, xt], [_, _, yz, yt], ..] = self.matrix;
        horizontal_ignores_ancillaries([[xz, xt], [yz, yt]])
    }

    /// Geometric XY handedness when horizontal output is ancillary-independent.
    ///
    /// This concerns the resolved real affine map, not literal coordinate
    /// injectivity after native floating evaluation.
    pub(super) fn geometric_reversed(&self) -> Option<bool> {
        use crate::geometry::{Orientation, Point};

        if !self.xy_independent() {
            return None;
        }
        match crate::geometry::orientation(
            Point::new_raw_xy(0.0, 0.0),
            Point::new_raw_xy(self.matrix[0][0], self.matrix[1][0]),
            Point::new_raw_xy(self.matrix[0][1], self.matrix[1][1]),
        ) {
            Orientation::CounterClockwise => Some(false),
            Orientation::Clockwise => Some(true),
            Orientation::Collinear => None,
        }
    }

    /// Finite coefficients of an admitted native or in-core linear stage.
    ///
    /// Nonfinite metadata supplies no affine conditioning capability. The
    /// coordinate executor still owns its ordinary success or failure.
    pub(super) fn new(matrix: [[f64; 4]; 4], offset: [f64; 4]) -> Option<Self> {
        matrix
            .iter()
            .flatten()
            .chain(&offset)
            .all(|value| value.is_finite())
            .then_some(Self {
                matrix,
                translation: Translation::After(offset),
            })
    }

    /// Preserve independent lanes even when another input lane is unbounded.
    pub(super) fn map_box(&self, input: [Interval; 4]) -> [Interval; 4] {
        let (input, offset) = match self.translation {
            Translation::Before([ox, oy, oz, ot]) => {
                let [x, y, z, t] = input;
                (
                    [
                        x.sub(Interval::exact(ox)),
                        y.sub(Interval::exact(oy)),
                        z.sub(Interval::exact(oz)),
                        t.sub(Interval::exact(ot)),
                    ],
                    [0.0; 4],
                )
            },
            Translation::After(offset) => (input, offset),
        };
        let row_range = |row: &[f64; 4], offset| {
            row.iter()
                .zip(input)
                .fold(
                    Interval::exact(offset),
                    |sum, (&coefficient, value)| match coefficient {
                        0.0 => sum,
                        1.0 => sum.add(value),
                        -1.0 => sum.add(Interval::from_bounds(-value.upper(), -value.lower())),
                        _ => sum.add(Interval::exact(coefficient).mul(value)),
                    },
                )
        };
        let [x, y, z, t] = &self.matrix;
        let [ox, oy, oz, ot] = offset;
        [
            row_range(x, ox),
            row_range(y, oy),
            row_range(z, oz),
            row_range(t, ot),
        ]
    }

    /// Remove a false origin before applying a supplied native inverse matrix.
    pub(super) fn inverse(matrix: [[f64; 4]; 4], offset: [f64; 4]) -> Option<Self> {
        matrix
            .iter()
            .flatten()
            .chain(&offset)
            .all(|value| value.is_finite())
            .then_some(Self {
                matrix,
                translation: Translation::Before(offset),
            })
    }
}

/// Exact composition of finite linear stage coefficients, not a point executor.
///
/// The fifth column is the constant term. A held-operation program owns this
/// relation and establishes where its input coordinates occur in execution.
/// It is not an operation-selection or nonlinear-continuity admission.
#[derive(Clone)]
pub(super) struct ExactAffine {
    rows: [[ExactRational; 5]; 4],
}

/// Borrow one admitted single-source-axis row from the exact affine relation.
/// Every boundary in one grid lookup axis uses this same coefficient and offset.
#[derive(Clone, Copy)]
pub(super) struct ExactAxisPullback<'a> {
    source_axis: HorizontalAxis,
    coefficient: &'a ExactRational,
    offset: &'a ExactRational,
}

impl ExactAxisPullback<'_> {
    /// Source lane determined by the sole nonzero coefficient of this row.
    pub(super) const fn source_axis(self) -> HorizontalAxis {
        self.source_axis
    }

    /// Source position for one finite lookup boundary, preserving exact arithmetic.
    pub(super) fn cut(self, value: f64) -> Result<Option<ExactRational>> {
        if !value.is_finite() {
            return Ok(None);
        }
        let coordinate = ExactRational::from_f64(value)
            .try_subtract(self.offset)?
            .try_quotient(self.coefficient)?;
        Ok(Some(coordinate))
    }

    /// Pull back both endpoints in order, then order them in the source lane.
    pub(super) fn ordered_bounds(self, [min, max]: [f64; 2]) -> Result<Option<[ExactRational; 2]>> {
        let Some(lower) = self.cut(min)? else {
            return Ok(None);
        };
        let Some(upper) = self.cut(max)? else {
            return Ok(None);
        };
        if lower.try_cmp(&upper)?.is_gt() {
            Ok(Some([upper, lower]))
        } else {
            Ok(Some([lower, upper]))
        }
    }
}

impl ExactAffine {
    /// A unit longitude slope and longitude-independent latitude descend to
    /// an injective cylinder map when both native longitude axes agree.
    pub(super) fn preserves_longitude_period(&self) -> Result<bool> {
        let slope = self.rows[0][0].clone();
        Ok(self.rows[..2]
            .iter()
            .all(|row| row[2].is_zero() && row[3].is_zero())
            && self.rows[1][0].is_zero()
            && (slope.is_one() || slope.try_add(&ExactRational::one())?.is_zero()))
    }

    /// Compose resolved geometric affine models without native evaluation claims.
    pub(super) fn append_exact(&mut self, next: &Self) -> Result<()> {
        let mut rows = std::array::from_fn(|_| std::array::from_fn(|_| ExactRational::zero()));
        let [x, y, z, t] = &self.rows;
        let columns = x
            .iter()
            .zip(y)
            .zip(z)
            .zip(t)
            .map(|(((x, y), z), t)| [x, y, z, t]);
        for (coefficients, [a, b, c, d, offset]) in rows.iter_mut().zip(&next.rows) {
            let slopes = [a, b, c, d];
            for (column, (coefficient, inputs)) in
                coefficients.iter_mut().zip(columns.clone()).enumerate()
            {
                let mut value = if column == 4 {
                    offset.clone()
                } else {
                    ExactRational::zero()
                };
                for (slope, input) in slopes.into_iter().zip(inputs) {
                    value = value.try_add(&slope.try_product(input)?)?;
                }
                *coefficient = value;
            }
        }
        self.rows = rows;
        Ok(())
    }

    /// Append an exact geometric field translation, not a native affine kernel.
    pub(super) fn translate_xy(&mut self, translation: &[ExactRational; 2]) -> Result<()> {
        for (row, translation) in self.rows[..2].iter_mut().zip(translation) {
            row[4] = row[4].try_add(translation)?;
        }
        Ok(())
    }

    /// Equality of the complete geometric XY map, excluding unprovided lanes.
    pub(super) fn same_xy_map(&self, other: &Self) -> Result<bool> {
        for (left, right) in self.rows[..2].iter().zip(&other.rows[..2]) {
            if !left[2].is_zero()
                || !left[3].is_zero()
                || !right[2].is_zero()
                || !right[3].is_zero()
            {
                return Ok(false);
            }
            for (left, right) in left.iter().zip(right) {
                if !left.try_cmp(right)?.is_eq() {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    /// One practical affine representation over this complete finite source box.
    ///
    /// Exact equality is the cheap sufficient route. Otherwise all four affine
    /// extreme images must have the same finite binary64 realization and both
    /// maps must retain the same nonsingular orientation. Affine differences
    /// attain their coordinate extrema at these corners. This permits only
    /// representation-scale drift; no drawing tolerance or datum-accuracy budget
    /// is spent, and native coordinate execution remains unchanged.
    pub(super) fn same_xy_representation_on(
        &self,
        other: &Self,
        input: [Interval; 4],
    ) -> Result<bool> {
        if self.same_xy_map(other)? {
            return Ok(true);
        }
        let Some(reversed) = self.xy_reversed()? else {
            return Ok(false);
        };
        let [x, y, ..] = input;
        let horizontal = [x, y];
        if other.xy_reversed()? != Some(reversed)
            || horizontal
                .iter()
                .any(|axis| !axis.lower().is_finite() || !axis.upper().is_finite())
        {
            return Ok(false);
        }
        let Some(left) = self.xy_box_corners(horizontal)? else {
            return Ok(false);
        };
        let Some(right) = other.xy_box_corners(horizontal)? else {
            return Ok(false);
        };
        for (left, right) in left.iter().flatten().zip(right.iter().flatten()) {
            let left = left.round()?;
            let right = right.round()?;
            if !left.is_finite()
                || !right.is_finite()
                || !crate::geometry::same_topological_coordinate(left, right)
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Exact finalized images of a raw XY rectangle's four extreme points.
    ///
    /// The owning stage program qualifies this complete finalizer on the raw
    /// rectangle. Consumers may compose their actual target affine before
    /// absolute narrowing; these extrema do not supply native working floors.
    pub(super) fn xy_box_corners(
        &self,
        bounds: [Interval; 2],
    ) -> Result<Option<[[ExactRational; 2]; 4]>> {
        let lower = bounds.map(|axis| ExactRational::from_f64(axis.lower()));
        let upper = bounds.map(|axis| ExactRational::from_f64(axis.upper()));
        self.xy_box_corners_exact(&lower, &upper, [None, None])
    }

    /// Exact affine image of a rational raw rectangle with pinned ancillary lanes.
    ///
    /// Midpoint construction cells need not have binary64 endpoints, even when
    /// their observed center does. Keeping all four images preserves correlation
    /// under skew/axis changes. The stage owner qualifies whole-cell applicability;
    /// this arithmetic operation grants no movement or coordinate-map authority.
    pub(super) fn xy_box_corners_exact(
        &self,
        lower: &[ExactRational; 2],
        upper: &[ExactRational; 2],
        ancillary: [Option<&ExactRational>; 2],
    ) -> Result<Option<[[ExactRational; 2]; 4]>> {
        let mut output = std::array::from_fn(|_| std::array::from_fn(|_| ExactRational::zero()));
        let [lower_x, lower_y] = lower;
        let [upper_x, upper_y] = upper;
        let [z, t] = ancillary;
        let coordinates = [
            [lower_x, lower_y],
            [upper_x, lower_y],
            [upper_x, upper_y],
            [lower_x, upper_y],
        ];
        for (slot, [x, y]) in output.iter_mut().zip(coordinates) {
            let input = [Some(x), Some(y), z, t];
            let Some(x) = self.coordinate_exact(0, input)? else {
                return Ok(None);
            };
            let Some(y) = self.coordinate_exact(1, input)? else {
                return Ok(None);
            };
            *slot = [x, y];
        }
        Ok(Some(output))
    }

    /// Geometric handedness of the horizontal relation with no unprovided lanes.
    pub(super) fn xy_reversed(&self) -> Result<Option<bool>> {
        if self.rows[..2]
            .iter()
            .any(|row| !row[2].is_zero() || !row[3].is_zero())
        {
            return Ok(None);
        }
        let determinant = self.rows[0][0]
            .try_product(&self.rows[1][1])?
            .try_subtract(&self.rows[0][1].try_product(&self.rows[1][0])?)?;
        if determinant.is_zero() {
            Ok(None)
        } else {
            Ok(Some(determinant.try_cmp(&ExactRational::zero())?.is_lt()))
        }
    }

    /// Invert the complete geometric XY law without supplying Z or time.
    ///
    /// A singular horizontal matrix or a dependency on either ancillary lane
    /// returns `None`. The other two output rows are identities; this inverse
    /// carries no native execution or coordinate-domain admission.
    pub(super) fn inverse_xy(&self) -> Result<Option<Self>> {
        if self.rows[..2]
            .iter()
            .any(|row| !row[2].is_zero() || !row[3].is_zero())
        {
            return Ok(None);
        }
        let [a, b] = [&self.rows[0][0], &self.rows[0][1]];
        let [c, d] = [&self.rows[1][0], &self.rows[1][1]];
        let determinant = a.try_product(d)?.try_subtract(&b.try_product(c)?)?;
        if determinant.is_zero() {
            return Ok(None);
        }
        let negative = |value: &ExactRational| ExactRational::zero().try_subtract(value);
        let mut inverse = Self::identity();
        inverse.rows[0][0] = d.try_quotient(&determinant)?;
        inverse.rows[0][1] = negative(b)?.try_quotient(&determinant)?;
        inverse.rows[1][0] = negative(c)?.try_quotient(&determinant)?;
        inverse.rows[1][1] = a.try_quotient(&determinant)?;
        for row in &mut inverse.rows[..2] {
            row[4] = negative(
                &row[0]
                    .try_product(&self.rows[0][4])?
                    .try_add(&row[1].try_product(&self.rows[1][4])?)?,
            )?;
        }
        Ok(Some(inverse))
    }

    /// Admit a grid lookup axis that depends on exactly one source XY lane.
    /// This identifies an affine nomination, not a native branch or execution law.
    pub(super) const fn source_axis_pullback(
        &self,
        axis: HorizontalAxis,
    ) -> Option<ExactAxisPullback<'_>> {
        let [x, y, ..] = &self.rows;
        let [a, b, z, t, offset] = match axis {
            HorizontalAxis::X => x,
            HorizontalAxis::Y => y,
        };
        if !z.is_zero() || !t.is_zero() {
            return None;
        }
        let (source_axis, coefficient) = match (a.is_zero(), b.is_zero()) {
            (false, true) => (HorizontalAxis::X, a),
            (true, false) => (HorizontalAxis::Y, b),
            (true, true) | (false, false) => return None,
        };
        Some(ExactAxisPullback {
            source_axis,
            coefficient,
            offset,
        })
    }

    pub(super) fn identity() -> Self {
        Self {
            rows: std::array::from_fn(|row| {
                std::array::from_fn(|column| {
                    if row == column {
                        ExactRational::one()
                    } else {
                        ExactRational::zero()
                    }
                })
            }),
        }
    }

    /// Append a resolved affine without rounding its accumulated coefficients.
    pub(super) fn append(&mut self, next: &AffineKernel) -> Result<()> {
        let mut rows = std::array::from_fn(|_| std::array::from_fn(|_| ExactRational::zero()));
        let (offsets, before) = match next.translation {
            Translation::After(offsets) => (offsets, false),
            Translation::Before(offsets) => (offsets, true),
        };
        for ((output, native_row), output_offset) in rows.iter_mut().zip(&next.matrix).zip(offsets)
        {
            if !before {
                output[4] = ExactRational::from_f64(output_offset);
            }
            for ((&coefficient, input), input_offset) in
                native_row.iter().zip(&self.rows).zip(offsets)
            {
                if coefficient == 0.0 {
                    continue;
                }
                let coefficient = ExactRational::from_f64(coefficient);
                for (sum, value) in output.iter_mut().zip(input) {
                    *sum = sum.try_add(&coefficient.try_product(value)?)?;
                }
                if before {
                    output[4] = output[4].try_subtract(
                        &coefficient.try_product(&ExactRational::from_f64(input_offset))?,
                    )?;
                }
            }
        }
        self.rows = rows;
        Ok(())
    }

    /// Append multiplication/division by the actual stored unit constants.
    ///
    /// Native division and quantum-ratio modes must not first become a rounded
    /// reciprocal coefficient. The resolved unit owner admits a nonzero divisor.
    pub(super) fn append_ratio(
        &mut self,
        axis: usize,
        numerator: f64,
        denominator: f64,
    ) -> Result<()> {
        let numerator = ExactRational::from_f64(numerator);
        let denominator = ExactRational::from_f64(denominator);
        #[expect(
            clippy::indexing_slicing,
            reason = "the admitted unit-transform axis names an output row of the four-lane affine relation"
        )]
        let coefficients = &mut self.rows[axis];
        for coefficient in coefficients {
            *coefficient = coefficient
                .try_product(&numerator)?
                .try_quotient(&denominator)?;
        }
        Ok(())
    }

    /// Evaluate only observed lanes actually used by the requested output row.
    ///
    /// `None` means a needed native lane was not observed, not coordinate
    /// failure. Callers cannot fill it with a fabricated zero or a second map.
    pub(super) fn coordinate(
        &self,
        row: usize,
        input: [Option<f64>; 4],
    ) -> Result<Option<ExactRational>> {
        self.coordinate_with(row, input, |lane| {
            lane.filter(|value| value.is_finite())
                .map(ExactRational::from_f64)
        })
    }

    /// Preserve constructed source coordinates through the same affine relation.
    pub(super) fn coordinate_exact(
        &self,
        row: usize,
        input: [Option<&ExactRational>; 4],
    ) -> Result<Option<ExactRational>> {
        self.coordinate_with(row, input, std::convert::identity)
    }

    /// Bound an ordered exact XY box without supplying an unobserved Z/time lane.
    ///
    /// Extrema use each coefficient's sign before any coordinate narrowing.
    /// This is the image of the represented affine relation, not native execution
    /// or a domain, continuity or record-admission certificate.
    pub(super) fn image_xy_box_exact(
        &self,
        lower: &[ExactRational; 2],
        upper: &[ExactRational; 2],
    ) -> Result<Option<([ExactRational; 2], [ExactRational; 2])>> {
        let zero = ExactRational::zero();
        let mut image_lower = std::array::from_fn(|_| zero.clone());
        let mut image_upper = std::array::from_fn(|_| zero.clone());
        for ((row, minimum), maximum) in self.rows[..2]
            .iter()
            .zip(&mut image_lower)
            .zip(&mut image_upper)
        {
            if row[2..4].iter().any(|value| !value.is_zero()) {
                return Ok(None);
            }
            *minimum = row[4].clone();
            *maximum = row[4].clone();
            for ((coefficient, lower), upper) in row[..2].iter().zip(lower).zip(upper) {
                if coefficient.is_zero() {
                    continue;
                }
                let (lower, upper) = if coefficient.try_cmp(&zero)?.is_lt() {
                    (upper, lower)
                } else {
                    (lower, upper)
                };
                *minimum = minimum.try_add(&coefficient.try_product(lower)?)?;
                *maximum = maximum.try_add(&coefficient.try_product(upper)?)?;
            }
        }
        Ok(Some((image_lower, image_upper)))
    }

    /// One output coordinate's four slopes followed by its exact offset.
    #[expect(
        clippy::indexing_slicing,
        reason = "coordinate/resolution callers use admitted affine output lanes"
    )]
    const fn output_row(&self, row: usize) -> &[ExactRational; 5] {
        &self.rows[row]
    }

    /// Evaluate only contributing lanes, borrowing exact inputs when available.
    fn coordinate_with<T, Value: Borrow<ExactRational>>(
        &self,
        row: usize,
        input: [T; 4],
        mut observed: impl FnMut(T) -> Option<Value>,
    ) -> Result<Option<ExactRational>> {
        let [coefficients @ .., offset] = self.output_row(row);
        let mut sum = offset.clone();
        for (coefficient, lane) in coefficients.iter().zip(input) {
            if coefficient.is_zero() {
                continue;
            }
            let Some(value) = observed(lane) else {
                return Ok(None);
            };
            sum = sum.try_add(&coefficient.try_product(value.borrow())?)?;
        }
        Ok(Some(sum))
    }

    /// Transport component working resolutions through the linear part.
    ///
    /// These are resolution scales, not certified nonlinear-kernel errors.
    pub(super) fn resolution(
        &self,
        row: usize,
        input: &[Option<ExactRational>; 4],
    ) -> Result<Option<ExactRational>> {
        let [coefficients @ .., _] = self.output_row(row);
        let mut sum = ExactRational::zero();
        for (coefficient, value) in coefficients.iter().zip(input) {
            if coefficient.is_zero() {
                continue;
            }
            let Some(value) = value else {
                return Ok(None);
            };
            let product = coefficient.try_product(value)?;
            let magnitude = if product.sign() == ExactSign::Negative {
                ExactRational::zero().try_subtract(&product)?
            } else {
                product
            };
            sum = sum.try_add(&magnitude)?;
        }
        Ok(Some(sum))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn common_affine_realization_allows_representation_drift_but_not_datum_displacement() {
        let reference = ExactAffine::identity();
        let input = [
            Interval::from_bounds(31.0, 32.0),
            Interval::from_bounds(7.0, 8.0),
            Interval::exact(0.0),
            Interval::exact(0.0),
        ];
        let mut nearby = ExactAffine::identity();
        nearby
            .translate_xy(&[
                ExactRational::from_f64(2_f64.powi(-60)),
                ExactRational::zero(),
            ])
            .unwrap();
        assert!(!reference.same_xy_map(&nearby).unwrap());
        assert!(reference.same_xy_representation_on(&nearby, input).unwrap());
        nearby
            .translate_xy(&[ExactRational::from_f64(1e-7), ExactRational::zero()])
            .unwrap();
        assert!(!reference.same_xy_representation_on(&nearby, input).unwrap());

        let mut origin = ExactAffine::identity();
        origin
            .translate_xy(&[ExactRational::from_f64(-1e15), ExactRational::zero()])
            .unwrap();
        let mut perturbed = ExactAffine {
            rows: origin.rows.clone(),
        };
        perturbed.rows[0][0] = ExactRational::from_f64(1.0_f64.next_up());
        let local = [
            Interval::from_bounds(1e15, 1e15 + 1.0),
            input[1],
            input[2],
            input[3],
        ];
        assert!(
            !origin.same_xy_representation_on(&perturbed, local).unwrap(),
            "rounding coefficients alone would erase a material false-origin error",
        );
    }

    #[test]
    fn exact_grid_axes_bind_one_source_lane_and_order_reversed_bounds() {
        let mut relation = ExactAffine::identity();
        let kernel = AffineKernel::new(
            [
                [0.0, -2.0, 0.0, 0.0],
                [0.5, 0.0, 0.0, 0.0],
                [0.0, 0.0, 1.0, 0.0],
                [0.0, 0.0, 0.0, 1.0],
            ],
            [10.0, 20.0, 0.0, 0.0],
        )
        .unwrap();
        relation.append(&kernel).unwrap();
        let x = relation.source_axis_pullback(HorizontalAxis::X).unwrap();
        let y = relation.source_axis_pullback(HorizontalAxis::Y).unwrap();
        assert!(x.source_axis() == HorizontalAxis::Y);
        assert!(y.source_axis() == HorizontalAxis::X);
        assert_eq!(
            x.ordered_bounds([-4.0, 2.0]).unwrap(),
            Some([4.0, 7.0].map(ExactRational::from_f64))
        );
        assert_eq!(
            y.ordered_bounds([21.5, 22.0]).unwrap(),
            Some([3.0, 4.0].map(ExactRational::from_f64))
        );
        assert!(x.ordered_bounds([0.0, f64::INFINITY]).unwrap().is_none());

        relation.rows[0][0] = ExactRational::one();
        assert!(relation.source_axis_pullback(HorizontalAxis::X).is_none());
    }

    #[test]
    fn native_offsets_keep_their_lane_through_exact_and_interval_transport() {
        let matrix = [
            [0.0, -2.0, 0.0, 0.0],
            [0.5, 0.0, 0.0, 0.0],
            [0.0, 0.0, 1.0, 0.0],
            [0.0, 0.0, 0.0, 1.0],
        ];
        let offset = [10.0, 20.0, 0.0, 0.0];
        let point = [3.0, 7.0, 0.0, 0.0];
        for (kernel, expected) in [
            (AffineKernel::new(matrix, offset).unwrap(), [-4.0, 21.5]),
            (AffineKernel::inverse(matrix, offset).unwrap(), [26.0, -3.5]),
        ] {
            let mut relation = ExactAffine::identity();
            relation.append(&kernel).unwrap();
            let [x, y, ..] = kernel.map_box(point.map(Interval::exact));
            for (axis, (range, value)) in [x, y].into_iter().zip(expected).enumerate() {
                assert!(range.lower() <= value && value <= range.upper());
                assert_eq!(
                    relation.coordinate(axis, point.map(Some)).unwrap(),
                    Some(ExactRational::from_f64(value))
                );
            }
        }
    }

    #[test]
    fn inverse_range_subtracts_the_origin_before_scaling() {
        let kernel = AffineKernel::inverse(
            [
                [0.1, 0.0, 0.0, 0.0],
                [0.0, 1.0, 0.0, 0.0],
                [0.0, 0.0, 1.0, 0.0],
                [0.0, 0.0, 0.0, 1.0],
            ],
            [1e15, 0.0, 0.0, 0.0],
        )
        .unwrap();
        let unobserved = Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY);
        let [x, _, _, _] = kernel.map_box([
            Interval::exact(1e15 + 1.0),
            Interval::exact(0.0),
            unobserved,
            unobserved,
        ]);
        assert!(x.lower() <= 0.1 && x.upper() >= 0.1);
        // At 256 grid units per native unit, range roundoff stays below the
        // tile's 0.1-grid-unit positional objective.
        assert!((x.upper() - x.lower()) * 256.0 < 0.1);
        let mut exact = ExactAffine::identity();
        exact.append(&kernel).unwrap();
        assert_eq!(
            exact
                .coordinate(0, [Some(1e15 + 1.0), Some(0.0), None, None])
                .unwrap()
                .unwrap()
                .round()
                .unwrap(),
            0.1,
        );
    }

    #[test]
    fn affine_conditioning_cancels_a_large_false_origin_before_rounding() {
        let mut frame = ExactAffine::identity();
        frame
            .append(
                &AffineKernel::new(
                    [
                        [2.0, 0.0, 0.0, 0.0],
                        [0.0, 3.0, 0.0, 0.0],
                        [0.0, 0.0, 1.0, 0.0],
                        [0.0, 0.0, 0.0, 1.0],
                    ],
                    [1e15, -1e15, 0.0, 0.0],
                )
                .unwrap(),
            )
            .unwrap();
        frame
            .append(
                &AffineKernel::new(
                    [
                        [256.0, 0.0, 0.0, 0.0],
                        [0.0, 256.0, 0.0, 0.0],
                        [0.0, 0.0, 1.0, 0.0],
                        [0.0, 0.0, 0.0, 1.0],
                    ],
                    [-256.0 * 1e15, 256.0 * 1e15, 0.0, 0.0],
                )
                .unwrap(),
            )
            .unwrap();
        let x = frame
            .coordinate(0, [Some(1.0 / 3.0), Some(0.0), None, None])
            .unwrap()
            .unwrap();
        assert_eq!(x.round().unwrap().round(), 171.0);
        assert_ne!((((1e15_f64 + 2.0 / 3.0) - 1e15) * 256.0).round(), 171.0);
    }

    #[test]
    fn exact_source_conditioning_preserves_fractions_and_required_height() {
        let mut relation = ExactAffine::identity();
        relation
            .append(
                &AffineKernel::new(
                    [
                        [1.0, 0.0, 1.0, 0.0],
                        [0.0, 1.0, 0.0, 0.0],
                        [0.0, 0.0, 1.0, 0.0],
                        [0.0, 0.0, 0.0, 1.0],
                    ],
                    [-1e15, 0.0, 0.0, 0.0],
                )
                .unwrap(),
            )
            .unwrap();
        let fraction = ExactRational::from_f64(2.0)
            .try_quotient(&ExactRational::from_f64(3.0))
            .unwrap();
        let x = ExactRational::from_f64(1e15).try_add(&fraction).unwrap();
        let y = ExactRational::one();
        assert!(
            relation
                .coordinate_exact(0, [Some(&x), Some(&y), None, None])
                .unwrap()
                .is_none()
        );
        assert!(
            relation
                .image_xy_box_exact(&[x.clone(), y.clone()], &[x.clone(), y.clone()])
                .unwrap()
                .is_none(),
            "an XY enclosure cannot invent the height used by its image",
        );
        let height = ExactRational::from_f64(3.0);
        let image = relation
            .coordinate_exact(0, [Some(&x), Some(&y), Some(&height), None])
            .unwrap()
            .unwrap();
        assert_eq!(
            image,
            ExactRational::from_f64(11.0)
                .try_quotient(&ExactRational::from_f64(3.0))
                .unwrap()
        );
        assert_ne!(image.round().unwrap(), x.round().unwrap() - 1e15 + 3.0);
    }

    #[test]
    fn exact_box_images_preserve_small_extrema_across_a_large_false_origin() {
        let origin = 1e20;
        let mut relation = ExactAffine::identity();
        relation
            .append(
                &AffineKernel::new(
                    [
                        [1.0, 1.0, 0.0, 0.0],
                        [-2.0, 3.0, 0.0, 0.0],
                        [0.0, 0.0, 1.0, 0.0],
                        [0.0, 0.0, 0.0, 1.0],
                    ],
                    [-origin, 2.0 * origin, 0.0, 0.0],
                )
                .unwrap(),
            )
            .unwrap();
        let fraction = |numerator, denominator| {
            ExactRational::from_f64(numerator)
                .try_quotient(&ExactRational::from_f64(denominator))
                .unwrap()
        };
        let lower = [
            ExactRational::from_f64(origin)
                .try_add(&fraction(1.0, 3.0))
                .unwrap(),
            fraction(-1.0, 5.0),
        ];
        let upper = [
            ExactRational::from_f64(origin)
                .try_add(&fraction(2.0, 3.0))
                .unwrap(),
            fraction(2.0, 5.0),
        ];
        assert_eq!(lower[0].round().unwrap(), upper[0].round().unwrap());
        let (minimum, maximum) = relation
            .image_xy_box_exact(&lower, &upper)
            .unwrap()
            .unwrap();
        assert_eq!(minimum, [fraction(2.0, 15.0), fraction(-29.0, 15.0)]);
        assert_eq!(maximum, [fraction(16.0, 15.0), fraction(8.0, 15.0)]);
    }

    #[test]
    fn exact_xy_inverse_preserves_skew_translation_and_constructed_positions() {
        let mut relation = ExactAffine::identity();
        relation
            .append(
                &AffineKernel::new(
                    [
                        [2.0, 1.0, 0.0, 0.0],
                        [1.0, -3.0, 0.0, 0.0],
                        [0.0, 0.0, 1.0, 0.0],
                        [0.0, 0.0, 0.0, 1.0],
                    ],
                    [7.0, -11.0, 0.0, 0.0],
                )
                .unwrap(),
            )
            .unwrap();
        let inverse = relation.inverse_xy().unwrap().unwrap();
        assert_eq!(relation.xy_reversed().unwrap(), Some(true));
        assert_eq!(inverse.xy_reversed().unwrap(), Some(true));
        let point = [
            ExactRational::from_f64(2.0)
                .try_quotient(&ExactRational::from_f64(3.0))
                .unwrap(),
            ExactRational::from_f64(5.0)
                .try_quotient(&ExactRational::from_f64(7.0))
                .unwrap(),
        ];
        let image = relation
            .image_xy_box_exact(&point, &point)
            .unwrap()
            .unwrap()
            .0;
        assert_eq!(image, [
            ExactRational::from_f64(190.0)
                .try_quotient(&ExactRational::from_f64(21.0))
                .unwrap(),
            ExactRational::from_f64(-262.0)
                .try_quotient(&ExactRational::from_f64(21.0))
                .unwrap(),
        ]);
        let (lower, upper) = inverse.image_xy_box_exact(&image, &image).unwrap().unwrap();
        assert_eq!(lower, point);
        assert_eq!(upper, point);
    }

    #[test]
    fn xy_inverse_declines_singular_and_unprovided_ancillary_laws() {
        for matrix in [
            [
                [1.0, 2.0, 0.0, 0.0],
                [2.0, 4.0, 0.0, 0.0],
                [0.0, 0.0, 1.0, 0.0],
                [0.0, 0.0, 0.0, 1.0],
            ],
            [
                [1.0, 0.0, 1.0, 0.0],
                [0.0, 1.0, 0.0, 0.0],
                [0.0, 0.0, 1.0, 0.0],
                [0.0, 0.0, 0.0, 1.0],
            ],
            [
                [1.0, 0.0, 0.0, 1.0],
                [0.0, 1.0, 0.0, 0.0],
                [0.0, 0.0, 1.0, 0.0],
                [0.0, 0.0, 0.0, 1.0],
            ],
        ] {
            let mut relation = ExactAffine::identity();
            relation
                .append(&AffineKernel::new(matrix, [0.0; 4]).unwrap())
                .unwrap();
            assert!(relation.inverse_xy().unwrap().is_none());
            assert!(relation.xy_reversed().unwrap().is_none());
        }
    }
}
