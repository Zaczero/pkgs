//! Backward boxes through captured independent-axis native operations.
//!
//! Each arithmetic rounding cell is enclosed before undoing that operation.
//! The path is source-query preparation, never a coordinate executor or a
//! substitute for projection domain, continuity or source-side admission.

use super::{AxisOrder, AxisTranslation, HorizontalAxis, IndependentAxes};
use crate::geometry::interval::Interval;

/// A complete ordered native source path with independent XY axes.
///
/// Recording is optional at the existing linear-run owner. Unknown kernels,
/// mixed horizontal axes and XY dependencies on ancillary lanes leave no
/// capability. Independent Z/time changes do not affect a horizontal preimage.
#[derive(PartialEq)]
pub(in crate::crs::space_transform::stages) struct NativeAffinePreimage {
    steps: Vec<Step>,
}

/// Preserve the native multiplication/division and inverse-origin order.
#[derive(PartialEq)]
enum Step {
    Kernel(IndependentAxes),
    /// Native longitude normalization, with its complete pre-normalization bank.
    LongitudeWrap(Interval),
    Ratio {
        axis: HorizontalAxis,
        numerator: f64,
        denominator: f64,
        unit: Option<RatioUnit>,
    },
}

/// Native unit conversion's canonical quantum and normalized-arithmetic branch.
#[derive(PartialEq)]
pub(in crate::crs::space_transform::stages) struct RatioUnit {
    pub(in crate::crs::space_transform::stages) input: f64,
    pub(in crate::crs::space_transform::stages) output: f64,
    pub(in crate::crs::space_transform::stages) normalized: bool,
}

impl NativeAffinePreimage {
    /// Handedness of this same recorded independent-axis portion.
    /// Longitude reduction preserves physical circle orientation; literal-bank
    /// compatibility remains a separate prerequisite at the map-domain owner.
    pub(in crate::crs::space_transform::stages) fn reversed(&self) -> bool {
        let mut reversed = false;
        for step in &self.steps {
            match step {
                Step::Kernel(axes) => reversed ^= axes.reversed(),
                Step::Ratio {
                    numerator,
                    denominator,
                    ..
                } => {
                    reversed ^= numerator.is_sign_negative() != denominator.is_sign_negative();
                },
                Step::LongitudeWrap(_) => {},
            }
        }
        reversed
    }

    pub(in crate::crs::space_transform::stages) const fn new() -> Self {
        Self { steps: Vec::new() }
    }

    /// Retain only a complete independent-axis relation, never a final cancellation.
    pub(in crate::crs::space_transform::stages) fn append(mut self, axes: IndependentAxes) -> Self {
        self.steps.push(Step::Kernel(axes));
        self
    }

    /// Record the actual numerator and denominator as separate native operations.
    pub(in crate::crs::space_transform::stages) fn ratio(
        mut self,
        axis: usize,
        numerator: f64,
        denominator: f64,
        unit: Option<RatioUnit>,
    ) -> Option<Self> {
        let axis = match axis {
            0 => HorizontalAxis::X,
            1 => HorizontalAxis::Y,
            // Ancillary lanes still propagate in LinearRun. A later kernel
            // that reads either into XY declines this independent-axis path.
            _ => return Some(self),
        };
        if numerator == 0.0 {
            return None;
        }
        if !matches!((numerator, denominator), (1.0, 1.0)) || unit.is_some() {
            self.steps.push(Step::Ratio {
                axis,
                numerator,
                denominator,
                unit,
            });
        }
        Some(self)
    }

    /// Retain the native longitude bank before its bounded periodic normalization.
    pub(in crate::crs::space_transform::stages) fn longitude_wrap(
        mut self,
        input: Interval,
    ) -> Self {
        self.steps.push(Step::LongitudeWrap(input));
        self
    }

    /// Enclose every real input whose native or unnarrowed path image is in XY.
    ///
    /// Native input rounding, if performed before this path, is a separate
    /// source-coordinate boundary. This method includes the arithmetic inside
    /// the recorded path, including a subtraction before inverse multiplication.
    pub(in crate::crs::space_transform::stages) fn source_box(
        &self,
        xy: [Interval; 2],
    ) -> Option<[Interval; 2]> {
        self.source_box_impl(xy, true)
    }

    /// Nominate one source spelling of a designated angular reference.
    ///
    /// Unlike a source cover, this may leave the current use bank and treats a
    /// longitude wrap as one representative. The caller must choose its actual
    /// source-sheet copy and verify it through the SAME complete captured map;
    /// this supplies neither an inverse/domain law nor an original field value.
    pub(in crate::crs::space_transform::stages) fn nominate_source_point(
        &self,
        xy: [Interval; 2],
    ) -> Option<[Interval; 2]> {
        self.source_box_impl(xy, false)
    }

    fn source_box_impl(
        &self,
        mut xy: [Interval; 2],
        restrict_to_use_bank: bool,
    ) -> Option<[Interval; 2]> {
        for step in self.steps.iter().rev() {
            match step {
                Step::Kernel(kernel) => {
                    xy = kernel.source_box(xy)?;
                },
                Step::LongitudeWrap(input) => {
                    if restrict_to_use_bank {
                        xy[0] = super::longitude::source_cover(xy[0], *input)?;
                    }
                },
                Step::Ratio {
                    axis,
                    numerator,
                    denominator,
                    unit,
                } => {
                    let [x, y] = &mut xy;
                    let value = match axis {
                        HorizontalAxis::X => x,
                        HorizontalAxis::Y => y,
                    };
                    let target = *value;
                    if unit.as_ref().is_some_and(|unit| unit.normalized) {
                        // The same native normalized mantissa path is enclosed
                        // by the range owner with two additional outward steps.
                        *value = unround(unround(*value)?)?;
                    }
                    if !matches!(*denominator, 1.0) {
                        *value = unround(*value)?.mul(Interval::exact(*denominator));
                    }
                    if !matches!(*numerator, 1.0) {
                        *value = unround(*value)?.div(Interval::exact(*numerator));
                    }
                    if let Some(unit) = unit {
                        for sign in [-1.0, 1.0] {
                            let output = sign * unit.output;
                            if target.lower() <= output && output <= target.upper() {
                                let input = sign * unit.input;
                                *value = Interval::from_bounds(
                                    value.lower().min(input),
                                    value.upper().max(input),
                                );
                            }
                        }
                    }
                },
            }
            if !finite(xy) {
                return None;
            }
        }
        Some(xy)
    }

    /// Include narrowing of a constructed source position before native execution.
    pub(in crate::crs::space_transform::stages) fn source_input_box(
        &self,
        target: [Interval; 2],
    ) -> Option<[Interval; 2]> {
        let [x, y] = self.source_box(target)?;
        Some([unround(x)?, unround(y)?])
    }
}

impl IndependentAxes {
    /// A nonzero monomial matrix has the handedness of its signs and axis order.
    const fn reversed(self) -> bool {
        let [x, y] = self.coefficients;
        (x.is_sign_negative() != y.is_sign_negative()) ^ matches!(self.order, AxisOrder::Swapped)
    }

    /// Undo native arithmetic in output-row order, then restore input-axis order.
    fn source_box(self, [x, y]: [Interval; 2]) -> Option<[Interval; 2]> {
        let [cx, cy] = self.coefficients;
        let source = match self.translation {
            AxisTranslation::After([ox, oy]) => {
                // A fused product-plus-offset also lies inside this enclosure.
                let undo = |target, coefficient, offset| {
                    let product = if offset == 0.0 {
                        target
                    } else {
                        unround(target)?.sub(Interval::exact(offset))
                    };
                    Some(unround(product)?.div(Interval::exact(coefficient)))
                };
                [undo(x, cx, ox)?, undo(y, cy, oy)?]
            },
            AxisTranslation::Before([ox, oy]) => {
                let undo = |target, coefficient, offset| {
                    let difference = unround(target)?.div(Interval::exact(coefficient));
                    Some(if offset == 0.0 {
                        difference
                    } else {
                        unround(difference)?.add(Interval::exact(offset))
                    })
                };
                [undo(x, cx, ox)?, undo(y, cy, oy)?]
            },
        };
        let source = self.order.apply(source);
        finite(source).then_some(source)
    }
}

/// One neighboring binary64 on each side encloses the complete rounding cells.
///
/// Directed bounds also contain the unrounded value itself. This assumes
/// ordinary IEEE binary64 arithmetic without subnormal flushing; unavailable
/// finite endpoints keep the source query unresolved.
pub(in crate::crs::space_transform::stages) fn unround(value: Interval) -> Option<Interval> {
    let low = value.lower().next_down();
    let high = value.upper().next_up();
    (low.is_finite() && high.is_finite()).then(|| Interval::from_bounds(low, high))
}

fn finite(xy: [Interval; 2]) -> bool {
    xy.iter()
        .all(|axis| axis.lower().is_finite() && axis.upper().is_finite())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::space_transform::stages::affine::AffineKernel;

    #[test]
    fn source_box_contains_both_inputs_rounded_to_the_same_native_product() {
        let lower = 2.0_f64 / 3.0;
        let upper = lower.next_up();
        assert_eq!(1.5 * lower, 1.0);
        assert_eq!(1.5 * upper, 1.0);
        let kernel = AffineKernel::new(
            [
                [1.5, 0.0, 0.0, 0.0],
                [0.0, 1.0, 0.0, 0.0],
                [0.0, 0.0, 1.0, 0.0],
                [0.0, 0.0, 0.0, 1.0],
            ],
            [0.0; 4],
        )
        .unwrap();
        let path = NativeAffinePreimage::new().append(kernel.independent_axes().unwrap());
        let bounds = path
            .source_box([Interval::exact(1.0), Interval::exact(0.0)])
            .unwrap();
        assert!(bounds[0].lower() <= lower && bounds[0].upper() >= upper);
    }

    #[test]
    fn swapped_source_box_keeps_forward_offsets_in_output_order() {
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
        let path = NativeAffinePreimage::new().append(kernel.independent_axes().unwrap());
        let bounds = path.source_box([-4.0, 21.5].map(Interval::exact)).unwrap();
        for (range, expected) in bounds.into_iter().zip([3.0, 7.0]) {
            assert!(range.lower() <= expected && expected <= range.upper());
        }
        assert_eq!(Some(path.reversed()), kernel.geometric_reversed());
        assert!(!path.reversed());
    }

    #[test]
    fn source_box_retains_inverse_origin_subtraction_and_swapped_negative_axes() {
        let origin: [f64; 4] = [1e20, -1e20, 0.0, 0.0];
        let input = [origin[0].next_up(), origin[1].next_up()];
        let output = [-2.0 * (input[1] - origin[1]), -0.5 * (input[0] - origin[0])];
        let kernel = AffineKernel::inverse(
            [
                [0.0, -2.0, 0.0, 0.0],
                [-0.5, 0.0, 0.0, 0.0],
                [0.0, 0.0, 1.0, 0.0],
                [0.0, 0.0, 0.0, 1.0],
            ],
            origin,
        )
        .unwrap();
        let path = NativeAffinePreimage::new().append(kernel.independent_axes().unwrap());
        let bounds = path.source_box(output.map(Interval::exact)).unwrap();
        for axis in 0..2 {
            assert!(bounds[axis].lower() <= input[axis] && bounds[axis].upper() >= input[axis]);
        }
    }
}
