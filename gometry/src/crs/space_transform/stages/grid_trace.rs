//! Geometric continuity of actual native stencils at a named lookup cut.
//!
//! Reader changes nominate this comparison. Polynomial identity establishes
//! continuity of the modeled horizontal field; native evaluation noise stays
//! with the range owner. Coordinates still execute through the held operation.

use crate::crs::{GridInterpolation, GridSupportStatus, NativeGridSupport};
use crate::error::Result;
use crate::geometry::ExactRational;

/// A horizontal field restricted to a lookup-coordinate boundary.
///
/// Coefficients use the physical offset from `anchor` along the boundary.
/// Keeping that origin local avoids subtracting huge global polynomial terms.
pub(super) struct HorizontalTrace {
    anchor: ExactRational,
    coefficients: [[ExactRational; 3]; 2],
}

impl HorizontalTrace {
    /// Prove geometric field equality in a common boundary coordinate.
    ///
    /// Local origins are translated exactly. A false result remains inconclusive:
    /// different polynomials can coincide at one original source crossing.
    pub(super) fn proves_equal(&self, other: &Self) -> Result<bool> {
        let same_anchor = self.anchor.try_cmp(&other.anchor)?.is_eq();
        let offset = self.anchor.try_subtract(&other.anchor)?;
        for (left, right) in self.coefficients.iter().zip(&other.coefficients) {
            let translated;
            let right = if same_anchor {
                right
            } else {
                translated = shift_scale(right, &ExactRational::one(), &offset, 1.0)?;
                &translated
            };
            for (left, right) in left.iter().zip(right.iter()) {
                if !left.try_cmp(right)?.is_eq() {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    /// Compare the actual meeting point of two adjacent polynomial strata.
    fn agrees_at(&self, other: &Self, coordinate: f64) -> Result<bool> {
        let coordinate = ExactRational::from_f64(coordinate);
        let left = coordinate.try_subtract(&self.anchor)?;
        let right = coordinate.try_subtract(&other.anchor)?;
        for (a, b) in self.coefficients.iter().zip(&other.coefficients) {
            if !evaluate(a, &left)?.try_cmp(&evaluate(b, &right)?)?.is_eq() {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// One raster axis in the native interpolation stencil.
#[derive(Clone, Copy)]
struct StencilAxis {
    limits: [f64; 2],
    spacing: f64,
}

/// Decode the fixed native layout into its horizontal coordinate axes.
const fn stencil_axes([west, south, east, north, dx, dy]: [f64; 6]) -> [StencilAxis; 2] {
    [
        StencilAxis {
            limits: [west, east],
            spacing: dx,
        },
        StencilAxis {
            limits: [south, north],
            spacing: dy,
        },
    ]
}

/// Decode the native region into its closed X and Y bounds.
const fn region_axes([west, south, east, north]: [f64; 4]) -> [[f64; 2]; 2] {
    [[west, east], [south, north]]
}

/// A field trace on one closed edge or lower-dimensional native stratum.
struct WindowTrace {
    axis: usize,
    coordinate: f64,
    lower: f64,
    upper: f64,
    field: HorizontalTrace,
}

/// Owned interface traces of an effective native rectangular partition.
///
/// This checks compatibility only. The caller independently establishes complete
/// coverage, present native stencils, unchanged ancillary lanes and longitude
/// copy. Point and line strata retain the executor's actual boundary choice.
pub(super) struct WindowTraces {
    edges: Vec<WindowTrace>,
}

impl WindowTraces {
    pub(super) const fn new() -> Self {
        Self { edges: Vec::new() }
    }

    /// Copy a present stratum's boundary restrictions while its native loan lives.
    pub(super) fn include(&mut self, support: &NativeGridSupport<'_>) -> Result<bool> {
        let [x, y] = region_axes(support.region().map(canonical_zero));
        let [x_clamp, y_clamp] = if matches!(
            support.interpolation(),
            GridInterpolation::Bilinear | GridInterpolation::Biquadratic
        ) {
            stencil_axes(*support.extent()).map(|axis| Some(axis.limits))
        } else {
            [None; 2]
        };
        for (axis, ([first, last], [lower, upper], clamp)) in
            [(x, y, y_clamp), (y, x, x_clamp)].into_iter().enumerate()
        {
            let cuts = if let Some([from, to]) = clamp {
                if !from.is_finite() || !to.is_finite() {
                    return Ok(false);
                }
                [
                    lower,
                    canonical_zero(from.clamp(lower, upper)),
                    canonical_zero(to.clamp(lower, upper)),
                    upper,
                ]
            } else {
                [lower, lower, upper, upper]
            };
            for (side, coordinate) in [first, last].into_iter().enumerate() {
                if side == 1 && coordinate.to_bits() == first.to_bits() {
                    continue;
                }
                if lower.to_bits() == upper.to_bits() {
                    if !self.include_edge(support, axis, coordinate, [lower, upper])? {
                        return Ok(false);
                    }
                } else {
                    for &[from, to] in cuts.array_windows::<2>() {
                        if from < to && !self.include_edge(support, axis, coordinate, [from, to])? {
                            return Ok(false);
                        }
                    }
                }
            }
        }
        Ok(true)
    }

    /// Keep native edge clamps piecewise rather than extrapolating one polynomial.
    fn include_edge(
        &mut self,
        support: &NativeGridSupport<'_>,
        axis: usize,
        coordinate: f64,
        [lower, upper]: [f64; 2],
    ) -> Result<bool> {
        let Some(field) = horizontal_trace_on(
            support,
            axis,
            &ExactRational::from_f64(coordinate),
            &ExactRational::from_f64(lower),
            [lower, upper],
        )?
        else {
            return Ok(false);
        };
        self.edges.push(WindowTrace {
            axis,
            coordinate,
            lower,
            upper,
            field,
        });
        Ok(true)
    }

    /// Compare one named local interface, without grouping its readers elsewhere.
    ///
    /// `Some(true)` establishes the same modeled field on the ENTIRE requested
    /// closed interface. `Some(false)` means the complete traces differ; it does
    /// not prove a jump at every crossing. Missing coverage remains `None`.
    /// Native evaluation noise and whole-operation finalization are separate.
    pub(super) fn agrees_along(
        &self,
        other: &Self,
        axis: usize,
        coordinate: f64,
        [lower, upper]: [f64; 2],
    ) -> Result<Option<bool>> {
        fn edge_at(
            traces: &WindowTraces,
            axis: usize,
            coordinate: f64,
            cursor: f64,
            point: bool,
        ) -> Option<&WindowTrace> {
            traces.edges.iter().find(move |edge| {
                edge.axis == axis
                    && edge.coordinate.to_bits() == coordinate.to_bits()
                    && edge.lower <= cursor
                    && if point {
                        cursor <= edge.upper
                    } else {
                        cursor < edge.upper
                    }
            })
        }

        debug_assert!(
            axis < 2
                && coordinate.is_finite()
                && lower.is_finite()
                && upper.is_finite()
                && lower <= upper
        );
        let coordinate = canonical_zero(coordinate);
        if lower >= upper {
            let (Some(left), Some(right)) = (
                edge_at(self, axis, coordinate, lower, true),
                edge_at(other, axis, coordinate, lower, true),
            ) else {
                return Ok(None);
            };
            return left.field.agrees_at(&right.field, lower).map(Some);
        }
        let mut cursor = lower;
        let mut same = true;
        #[expect(
            clippy::while_float,
            reason = "the cursor advances to a strictly later issued edge endpoint, never by floating addition"
        )]
        while cursor < upper {
            let (Some(left), Some(right)) = (
                edge_at(self, axis, coordinate, cursor, false),
                edge_at(other, axis, coordinate, cursor, false),
            ) else {
                return Ok(None);
            };
            same &= left.field.proves_equal(&right.field)?;
            cursor = upper.min(left.upper).min(right.upper);
        }
        Ok(Some(same))
    }

    /// Check every shared edge and vertex in one sorted interface sweep.
    ///
    /// A positive overlap compares polynomial identity; a point contact compares
    /// only its value. This permits adjacent bilinear pieces to have different
    /// derivatives and retains child-boundary tie strata. No pairwise cell scan
    /// or sampling agreement substitutes for the field comparison.
    pub(super) fn consistent(mut self) -> Result<bool> {
        if self.edges.is_empty() {
            return Ok(false);
        }
        self.edges.sort_unstable_by(|a, b| {
            a.axis
                .cmp(&b.axis)
                .then(a.coordinate.total_cmp(&b.coordinate))
                .then(a.lower.total_cmp(&b.lower))
                .then(b.upper.total_cmp(&a.upper))
        });
        for line in self
            .edges
            .chunk_by(|a, b| a.axis == b.axis && a.coordinate.to_bits() == b.coordinate.to_bits())
        {
            let mut active: Option<&WindowTrace> = None;
            for edge in line {
                if let Some(previous) = active
                    && edge.lower <= previous.upper
                {
                    let starts_before_active_end = edge.lower < previous.upper;
                    let agrees = if starts_before_active_end && edge.lower < edge.upper {
                        previous.field.proves_equal(&edge.field)?
                    } else {
                        previous.field.agrees_at(&edge.field, edge.lower)?
                    };
                    if !agrees {
                        return Ok(false);
                    }
                    if edge.upper > previous.upper {
                        active = Some(edge);
                    }
                } else {
                    active = Some(edge);
                }
            }
        }
        Ok(true)
    }
}

/// Native grid comparisons identify the two floating spellings of zero.
// Coordinate identity at a native grid boundary.
pub(super) fn canonical_zero(value: f64) -> f64 {
    if value == 0.0 { 0.0 } else { value }
}

/// Restrict one clamp branch along a native boundary.
fn horizontal_trace_on(
    support: &NativeGridSupport<'_>,
    axis: usize,
    coordinate: &ExactRational,
    anchor: &ExactRational,
    along: [f64; 2],
) -> Result<Option<HorizontalTrace>> {
    debug_assert!(axis < 2, "a lookup boundary fixes X or Y");
    if support.status() != GridSupportStatus::Present {
        return Ok(None);
    }
    let mut coefficients = std::array::from_fn(|_| std::array::from_fn(|_| ExactRational::zero()));
    let degree: u32 = match support.interpolation() {
        GridInterpolation::Null | GridInterpolation::VerticalRenormalized => {
            return Ok(Some(HorizontalTrace {
                anchor: anchor.clone(),
                coefficients,
            }));
        },
        GridInterpolation::Bilinear => 1,
        GridInterpolation::Biquadratic => 2,
        GridInterpolation::Outside | GridInterpolation::ThreeSampleBilinear => return Ok(None),
    };
    let [x, y] = region_axes(*support.region());
    let [region_lower, region_upper] = if axis == 0 { x } else { y };
    if coordinate
        .try_cmp(&ExactRational::from_f64(region_lower))?
        .is_lt()
        || coordinate
            .try_cmp(&ExactRational::from_f64(region_upper))?
            .is_gt()
    {
        return Ok(None);
    }
    if support.family() == 3 && (support.bands()[0] < 0 || support.bands()[1] < 0) {
        return Ok(Some(HorizontalTrace {
            anchor: anchor.clone(),
            coefficients,
        }));
    }
    let [x, y] = stencil_axes(*support.extent());
    let &[ix, iy, _, _] = support.indices();
    let ((normal, normal_first), (tangent, first)) = if axis == 0 {
        ((x, ix), (y, iy))
    } else {
        ((y, iy), (x, ix))
    };
    let StencilAxis {
        limits: [lower, upper],
        spacing,
    } = tangent;
    if !spacing.is_finite() || spacing <= 0.0 {
        return Ok(None);
    }
    let Some(fixed) = normalized_fixed_coordinate(normal, normal_first, coordinate, degree)? else {
        return Ok(None);
    };
    if anchor.try_cmp(&ExactRational::from_f64(along[0]))?.is_lt()
        || anchor.try_cmp(&ExactRational::from_f64(along[1]))?.is_gt()
    {
        return Ok(None);
    }
    let (alpha, beta) = if along[1] <= lower {
        (ExactRational::zero(), ExactRational::zero())
    } else if along[0] >= upper {
        (
            ExactRational::zero(),
            ExactRational::from_f64(f64::from(degree)),
        )
    } else if along[0] < lower || along[1] > upper {
        return Ok(None);
    } else {
        (
            ExactRational::one().try_quotient(&ExactRational::from_f64(spacing))?,
            anchor
                .try_subtract(&ExactRational::from_f64(lower))?
                .try_quotient(&ExactRational::from_f64(spacing))?
                .try_subtract(&ExactRational::from_f64(f64::from(first)))?,
        )
    };
    let size = if degree == 1 { 2 } else { 3 };
    let &[x_band, y_band, _] = support.bands();
    let &[x_scale, y_scale, _] = support.scale();
    let (samples, _) = support.values().as_chunks::<3>();
    for (component, (output, (band, scale))) in coefficients
        .iter_mut()
        .zip([(x_band, x_scale), (y_band, y_scale)])
        .enumerate()
    {
        if band < 0 {
            continue;
        }
        if !scale.is_finite() {
            return Ok(None);
        }
        let mut tensor: [[ExactRational; 3]; 3] =
            std::array::from_fn(|_| std::array::from_fn(|_| ExactRational::zero()));
        let active = tensor
            .iter_mut()
            .take(size)
            .flat_map(|row| row.iter_mut().take(size));
        for (value, &[x, y, _]) in active.zip(samples) {
            let stored = f64::from(if component == 0 { x } else { y });
            if !stored.is_finite() {
                return Ok(None);
            }
            *value = ExactRational::from_f64(stored);
        }
        for row in &mut tensor {
            *row = power_coefficients(row, degree)?;
        }
        let mut columns = transpose3(tensor);
        for column in &mut columns {
            *column = power_coefficients(column, degree)?;
        }
        let powers = if axis == 0 {
            transpose3(columns)
        } else {
            columns
        };
        let mut trace = std::array::from_fn(|_| ExactRational::zero());
        for (coefficient, fixed_coefficients) in trace.iter_mut().zip(powers) {
            *coefficient = evaluate(&fixed_coefficients, &fixed)?;
        }
        *output = shift_scale(&trace, &alpha, &beta, scale)?;
    }
    Ok(Some(HorizontalTrace {
        anchor: anchor.clone(),
        coefficients,
    }))
}

/// Transpose native tensor rows into columns without cloning coefficients.
fn transpose3<T>([[a, b, c], [d, e, f], [g, h, i]]: [[T; 3]; 3]) -> [[T; 3]; 3] {
    [[a, d, g], [b, e, h], [c, f, i]]
}

/// Native edge-clamped coordinate inside the captured interpolation stencil.
fn normalized_fixed_coordinate(
    StencilAxis {
        limits: [lower, upper],
        spacing,
    }: StencilAxis,
    first: i32,
    coordinate: &ExactRational,
    degree: u32,
) -> Result<Option<ExactRational>> {
    if !spacing.is_finite() || spacing <= 0.0 {
        return Ok(None);
    }
    if !coordinate.try_cmp(&ExactRational::from_f64(lower))?.is_gt() {
        return Ok(Some(ExactRational::zero()));
    }
    let end = ExactRational::from_f64(f64::from(degree));
    if !coordinate.try_cmp(&ExactRational::from_f64(upper))?.is_lt() {
        return Ok(Some(end));
    }
    let value = coordinate
        .try_subtract(&ExactRational::from_f64(lower))?
        .try_quotient(&ExactRational::from_f64(spacing))?
        .try_subtract(&ExactRational::from_f64(f64::from(first)))?;
    Ok(
        (!value.try_cmp(&ExactRational::zero())?.is_lt() && !value.try_cmp(&end)?.is_gt())
            .then_some(value),
    )
}

/// Convert two/three equally spaced values to local power coefficients.
fn power_coefficients([a, b, c]: &[ExactRational; 3], degree: u32) -> Result<[ExactRational; 3]> {
    let first = b.try_subtract(a)?;
    if degree == 1 {
        return Ok([a.clone(), first, ExactRational::zero()]);
    }
    let second = c
        .try_subtract(b)?
        .try_subtract(&first)?
        .try_product(&ExactRational::from_f64(0.5))?;
    Ok([a.clone(), first.try_subtract(&second)?, second])
}

fn evaluate(
    [constant, linear, quadratic]: &[ExactRational; 3],
    parameter: &ExactRational,
) -> Result<ExactRational> {
    quadratic
        .try_product(parameter)?
        .try_add(linear)?
        .try_product(parameter)?
        .try_add(constant)
}

/// Substitute the common physical boundary offset into a local stencil trace.
fn shift_scale(
    [constant, linear, quadratic]: &[ExactRational; 3],
    alpha: &ExactRational,
    beta: &ExactRational,
    scale: f64,
) -> Result<[ExactRational; 3]> {
    let scale = ExactRational::from_f64(scale);
    let second = quadratic.try_product(alpha)?.try_product(alpha)?;
    let first = quadratic
        .try_product(beta)?
        .try_product(&ExactRational::from_f64(2.0))?
        .try_add(linear)?
        .try_product(alpha)?;
    let zero = evaluate(&[constant.clone(), linear.clone(), quadratic.clone()], beta)?;
    Ok([
        zero.try_product(&scale)?,
        first.try_product(&scale)?,
        second.try_product(&scale)?,
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn edge(lower: f64, upper: f64, anchor: f64, coefficients: [f64; 3]) -> WindowTrace {
        WindowTrace {
            axis: 0,
            coordinate: 0.0,
            lower,
            upper,
            field: HorizontalTrace {
                anchor: ExactRational::from_f64(anchor),
                coefficients: [
                    coefficients.map(ExactRational::from_f64),
                    std::array::from_fn(|_| ExactRational::zero()),
                ],
            },
        }
    }

    #[test]
    fn interface_sweep_distinguishes_overlaps_point_ties_and_derivative_changes() {
        // The long trace is f(y)=y. Both shorter traces use another local
        // origin; the point stratum agrees only at y=1, not as a polynomial.
        let junction = WindowTraces {
            edges: vec![
                edge(0.0, 2.0, 0.0, [0.0, 1.0, 0.0]),
                edge(0.0, 1.0, 1.0, [1.0, 1.0, 0.0]),
                edge(1.0, 2.0, 1.0, [1.0, 1.0, 0.0]),
                edge(1.0, 1.0, 1.0, [1.0, 7.0, 0.0]),
            ],
        };
        assert!(junction.consistent().unwrap());
        let derivative_change = WindowTraces {
            edges: vec![
                edge(0.0, 1.0, 0.0, [0.0, 1.0, 0.0]),
                edge(1.0, 2.0, 1.0, [1.0, 2.0, 0.0]),
            ],
        };
        assert!(derivative_change.consistent().unwrap());
        let jump = WindowTraces {
            edges: vec![
                edge(0.0, 1.0, 0.0, [0.0, 1.0, 0.0]),
                edge(1.0, 2.0, 1.0, [2.0, 1.0, 0.0]),
            ],
        };
        assert!(!jump.consistent().unwrap());
        let wrong_tie = WindowTraces {
            edges: vec![
                edge(0.0, 2.0, 0.0, [0.0, 1.0, 0.0]),
                edge(1.0, 1.0, 1.0, [2.0, 1.0, 0.0]),
            ],
        };
        assert!(!wrong_tie.consistent().unwrap());
    }

    #[test]
    fn local_interfaces_keep_independent_agreement_and_complete_coverage() {
        let mut parent_right = edge(0.0, 2.0, 0.0, [0.0; 3]);
        parent_right.coordinate = 1.0;
        let parent = WindowTraces {
            edges: vec![edge(0.0, 2.0, 0.0, [0.0; 3]), parent_right],
        };
        let mut child_right = edge(0.0, 2.0, 0.0, [0.25, 0.0, 0.0]);
        child_right.coordinate = 1.0;
        let child = WindowTraces {
            edges: vec![
                edge(0.0, 1.0, 0.0, [0.0; 3]),
                edge(1.0, 2.0, 1.0, [0.0; 3]),
                child_right,
            ],
        };
        assert_eq!(
            parent.agrees_along(&child, 0, 0.0, [0.0, 2.0]).unwrap(),
            Some(true),
        );
        assert_eq!(
            parent.agrees_along(&child, 0, 1.0, [0.0, 2.0]).unwrap(),
            Some(false),
        );
        assert_eq!(
            parent.agrees_along(&child, 0, 0.0, [0.0, 3.0]).unwrap(),
            None,
            "an uncovered end does not become an agreeing interface",
        );
        let point_tie = WindowTraces {
            edges: vec![edge(1.0, 1.0, 1.0, [0.0, 7.0, 0.0])],
        };
        assert_eq!(
            parent.agrees_along(&point_tie, 0, 0.0, [1.0, 1.0]).unwrap(),
            Some(true),
            "a point compares its value without claiming equal derivatives",
        );
        assert_eq!(
            parent.agrees_along(&point_tie, 0, 0.0, [0.0, 2.0]).unwrap(),
            None,
        );
    }
}
