//! Horizontal ranges of the effective native interpolation stencil.
//!
//! Native owns reader selection, activation and nodata. These bounds consume a
//! present stencil, separate the mathematical field derivative from evaluation
//! noise, and leave stage offsets to the complete kernel's owner.

use crate::crs::{GridInterpolation, GridSupportStatus, NativeGridSupport};
use crate::error::Result;
use crate::geometry::ExactRational;
use crate::geometry::interval::Interval;

/// Field range including evaluation noise, with geometric lookup derivatives.
///
/// Derivatives describe the clamped interpolation field, not the discontinuous
/// rounding of a native floating computation. Neither component admits source
/// support, proves finite native execution, or qualifies an inverse iteration.
pub(super) struct HorizontalField {
    pub(super) value: [Interval; 2],
    pub(super) derivative: [[Interval; 2]; 2],
    /// Absolute interpolation-evaluation margin in output units, in infinity norm.
    pub(super) evaluation_error: f64,
}

/// Enclose a native-present field; uncertainty remains with the phase controller.
///
/// In particular, vertical `MissingSamples` is not promoted using a midpoint:
/// its actual expanded surviving-weight sum can vanish elsewhere in a stratum.
pub(super) fn horizontal_field(support: &NativeGridSupport<'_>) -> Option<HorizontalField> {
    if support.status() != GridSupportStatus::Present {
        return None;
    }
    match support.interpolation() {
        GridInterpolation::Null | GridInterpolation::VerticalRenormalized => {
            Some(HorizontalField {
                value: [Interval::exact(0.0); 2],
                derivative: [[Interval::exact(0.0); 2]; 2],
                evaluation_error: 0.0,
            })
        },
        GridInterpolation::Bilinear => polynomial_field(support, false),
        GridInterpolation::Biquadratic => polynomial_field(support, true),
        GridInterpolation::Outside | GridInterpolation::ThreeSampleBilinear => None,
    }
}

/// Exact geometric translation of a constant stencil, excluding evaluation noise.
///
/// This can join disconnected defined pieces on one injective translation bank.
/// Different reader constants do not share a bank merely because their local
/// derivatives vanish. Native output ranges still retain their arithmetic noise.
pub(super) fn constant_horizontal_field(
    support: &NativeGridSupport<'_>,
) -> Result<Option<[ExactRational; 2]>> {
    if support.status() != GridSupportStatus::Present {
        return Ok(None);
    }
    if matches!(
        support.interpolation(),
        GridInterpolation::Null | GridInterpolation::VerticalRenormalized
    ) || support.family() == 3 && (support.bands()[0] < 0 || support.bands()[1] < 0)
    {
        return Ok(Some(std::array::from_fn(|_| ExactRational::zero())));
    }
    let count = match support.interpolation() {
        GridInterpolation::Bilinear => 4,
        GridInterpolation::Biquadratic => 9,
        GridInterpolation::Outside
        | GridInterpolation::Null
        | GridInterpolation::VerticalRenormalized
        | GridInterpolation::ThreeSampleBilinear => return Ok(None),
    };
    if !unshifted_longitude_copy(support) {
        return Ok(None);
    }
    let (nodes, _) = support.values().as_chunks::<3>();
    let (nodes, _) = nodes.split_at(count);
    let (first_node, rest) = nodes
        .split_first()
        .expect("a polynomial stencil has at least four nodes");
    let mut constant = std::array::from_fn(|_| ExactRational::zero());
    for (axis, (result, (&band, &scale))) in constant
        .iter_mut()
        .zip(support.bands().iter().zip(support.scale()))
        .enumerate()
    {
        if band < 0 {
            continue;
        }
        let first = horizontal_sample(*first_node, axis);
        if !first.is_finite() || !scale.is_finite() || !is_constant_channel(rest, axis, first) {
            return Ok(None);
        }
        *result = ExactRational::from_f64(first).try_product(&ExactRational::from_f64(scale))?;
    }
    Ok(Some(constant))
}

/// Exact equality is required before a stencil can certify one geometric translation.
#[expect(
    clippy::float_cmp,
    reason = "a tolerance would certify nonconstant stencils as translations"
)]
fn is_constant_channel(nodes: &[[f32; 3]], axis: usize, first: f64) -> bool {
    nodes
        .iter()
        .all(|&node| horizontal_sample(node, axis) == first)
}

/// Read a channel selected by enumeration of a two-element horizontal output.
#[expect(
    clippy::indexing_slicing,
    reason = "both callers enumerate exactly two horizontal outputs"
)]
fn horizontal_sample(node: [f32; 3], axis: usize) -> f64 {
    f64::from(node[axis])
}

fn polynomial_field(support: &NativeGridSupport<'_>, quadratic: bool) -> Option<HorizontalField> {
    let (nodes, _) = support.values().as_chunks::<3>();
    if quadratic {
        polynomial_field_on(
            support,
            nodes.first_chunk::<9>()?,
            quadratic_field,
            quadratic_field_on,
        )
    } else {
        polynomial_field_on(
            support,
            nodes.first_chunk::<4>()?,
            bilinear_field,
            bilinear_field_on,
        )
    }
}

/// Evaluate exactly the active row-major nodes in each native horizontal channel.
fn polynomial_field_on<const N: usize, Full, Restricted>(
    support: &NativeGridSupport<'_>,
    nodes: &[[f32; 3]; N],
    full: Full,
    restricted: Restricted,
) -> Option<HorizontalField>
where
    Full: Fn(&[f64; N]) -> (Interval, [Interval; 2]),
    Restricted: Fn(&[f64; N], [Interval; 2]) -> (Interval, [Interval; 2]),
{
    let mut field = HorizontalField {
        value: [Interval::exact(0.0); 2],
        derivative: [[Interval::exact(0.0); 2]; 2],
        evaluation_error: 0.0,
    };
    if support.family() == 3 && (support.bands()[0] < 0 || support.bands()[1] < 0) {
        // Generic gridshift interpolates its horizontal pair together; its
        // vertical-only branch sets both horizontal values to zero.
        return Some(field);
    }
    if !unshifted_longitude_copy(support) {
        return None;
    }
    let parameters = stencil_parameters(support, N == 9);
    let [_, _, _, _, dx, dy] = *support.extent();
    for (axis, ((value_out, derivatives_out), (&band, &scale))) in field
        .value
        .iter_mut()
        .zip(&mut field.derivative)
        .zip(support.bands().iter().zip(support.scale()))
        .enumerate()
    {
        if band < 0 {
            continue;
        }
        let values = nodes.map(|node| horizontal_sample(node, axis));
        if !values.iter().all(|value| value.is_finite()) || !scale.is_finite() {
            return None;
        }
        let (value, derivative) =
            parameters.map_or_else(|| full(&values), |p| restricted(&values, p.position));
        let magnitude = values.iter().copied().map(f64::abs).fold(0.0, f64::max);
        // Native uses four bilinear terms or two finite-difference quadratic
        // passes. The quadratic's equivalent absolute Lagrange-weight sum is
        // at most 5/4 per axis. This margin includes intermediate cancellation
        // in both passes and subnormal arithmetic, before the native scale.
        // An identically zero field evaluates to zero with finite weights.
        let noise = if magnitude == 0.0 {
            Interval::exact(0.0)
        } else {
            Interval::exact(magnitude)
                .mul(Interval::exact(64.0 * f64::EPSILON))
                .add(Interval::exact(64.0 * f64::from_bits(1)))
        };
        let scale_magnitude = Interval::exact(scale.abs());
        let scale = Interval::exact(scale);
        field.evaluation_error = field
            .evaluation_error
            .max(noise.mul(scale_magnitude).upper());
        *value_out = if noise.upper() == 0.0 {
            value
        } else {
            Interval::from_bounds(
                (value.lower() - noise.upper()).next_down(),
                (value.upper() + noise.upper()).next_up(),
            )
        }
        .mul(scale);
        let slopes = parameters.map_or([Interval::from_bounds(0.0, 1.0); 2], |p| p.slope);
        for (((out, derivative), slope), spacing) in derivatives_out
            .iter_mut()
            .zip(derivative)
            .zip(slopes)
            .zip([dx, dy])
        {
            if !spacing.is_finite() || spacing <= 0.0 {
                return None;
            }
            *out = if slope == Interval::exact(0.0) {
                Interval::exact(0.0)
            } else {
                derivative
                    .mul(slope)
                    .mul(scale)
                    .div(Interval::exact(spacing))
            };
        }
    }
    Some(field)
}

/// Whether finite successful interpolation uses this stratum's unshifted copy.
///
/// Interior coordinates cannot trigger the native one-turn correction. A narrow
/// reader's tolerance halo may trigger it only into missing coverage, leaving
/// its finite-success range unchanged. For a full-world reader that same halo
/// can reach the other edge's valid stencil, so it needs separate copy evidence.
pub(super) fn unshifted_longitude_copy(support: &NativeGridSupport<'_>) -> bool {
    if !support.is_geographic() {
        return true;
    }
    unshifted_longitude_region(support.region(), support.extent())
}

fn unshifted_longitude_region(region: &[f64; 4], extent: &[f64; 6]) -> bool {
    if !extent.iter().all(|value| value.is_finite()) {
        return false;
    }
    let epsilon = (extent[4] + extent[5]) * 1e-5;
    if !epsilon.is_finite() || epsilon <= 0.0 {
        return false;
    }
    if region[0] < extent[0] - epsilon || region[2] > extent[2] + epsilon {
        return false;
    }
    if region[0] >= extent[0] && region[2] <= extent[2] {
        return true;
    }
    let width = Interval::exact(extent[2]).sub(Interval::exact(extent[0]));
    // Coverage tolerance and interpolation-edge tolerance have different native
    // owners. A corrected copy must miss BOTH, including extent arithmetic.
    let stencil_halo = Interval::exact(extent[4])
        .mul(Interval::exact(10.0 * 1e-5))
        .upper();
    let magnitude = extent[0].abs().max(extent[2].abs()).max(extent[4].abs());
    let extent_roundoff = Interval::exact(magnitude)
        .mul(Interval::exact(16.0 * f64::EPSILON))
        .add(Interval::exact(16.0 * f64::from_bits(1)));
    let halo = Interval::exact(epsilon.max(stencil_halo)).add(extent_roundoff);
    width.lower() >= 0.0
        && width.add(halo.mul(Interval::exact(2.0))).upper() < std::f64::consts::TAU
}

/// Normalized stencil positions and the geometric reader-clamp slopes.
#[derive(Clone, Copy)]
struct StencilParameters {
    position: [Interval; 2],
    slope: [Interval; 2],
}

/// Restrict an unshifted native stratum to its actual interpolation rectangle.
///
/// Horizontal/generic successful interpolation clamps to the raster edges
/// before shifting a biquadratic window. This encloses that conditional field;
/// it does not admit the surrounding lookup region or select a reader.
fn stencil_parameters(
    support: &NativeGridSupport<'_>,
    quadratic: bool,
) -> Option<StencilParameters> {
    if !matches!(support.family(), 1 | 3) {
        return None;
    }
    let [min_x, min_y, max_x, max_y] = *support.region();
    let [origin_x, origin_y, _, _, dx, dy] = *support.extent();
    let [ix, iy, ..] = *support.indices();
    let [nx, ny] = *support.raster_size();
    let (u, du) = stencil_axis_parameters(
        Interval::from_bounds(min_x, max_x),
        origin_x,
        dx,
        ix,
        nx,
        quadratic,
    )?;
    let (v, dv) = stencil_axis_parameters(
        Interval::from_bounds(min_y, max_y),
        origin_y,
        dy,
        iy,
        ny,
        quadratic,
    )?;
    let parameters = StencilParameters {
        position: [u, v],
        slope: [du, dv],
    };
    Some(parameters)
}

/// Enclose finite successful interpolation on one selected native stencil.
///
/// The reader's actual node count supplies the upper clamp, not a rounded
/// extent/spacing reconstruction. A closed clamp tie retains both one-sided
/// geometric slopes. Native subtraction/division roundoff belongs to position
/// enclosure; interpolation evaluation noise is accounted separately.
fn stencil_axis_parameters(
    region: Interval,
    origin: f64,
    spacing: f64,
    index: i32,
    nodes: i32,
    quadratic: bool,
) -> Option<(Interval, Interval)> {
    let span = if quadratic { 2 } else { 1 };
    if !origin.is_finite()
        || !spacing.is_finite()
        || spacing <= 0.0
        || !region.lower().is_finite()
        || !region.upper().is_finite()
        || index < 0
        || index.checked_add(span)? >= nodes
    {
        return None;
    }
    let last = f64::from(nodes.checked_sub(1)?);
    let raw = region
        .sub(Interval::exact(origin))
        .div(Interval::exact(spacing));
    let clamped = Interval::from_bounds(raw.lower().clamp(0.0, last), raw.upper().clamp(0.0, last));
    let position = if clamped == Interval::exact(0.0) || clamped == Interval::exact(last) {
        // Native edge assignment and the optional quadratic shift are exact
        // small-integer arithmetic, not another rounded coordinate subtraction.
        Interval::exact((clamped.lower() - f64::from(index)).clamp(0.0, f64::from(span)))
    } else {
        let relative = clamped.sub(Interval::exact(f64::from(index)));
        Interval::from_bounds(
            relative.lower().clamp(0.0, f64::from(span)),
            relative.upper().clamp(0.0, f64::from(span)),
        )
    };
    let slope = if raw.upper() < 0.0 || raw.lower() > last {
        Interval::exact(0.0)
    } else if raw.lower() > 0.0 && raw.upper() < last {
        Interval::exact(1.0)
    } else {
        Interval::from_bounds(0.0, 1.0)
    };
    Some((position, slope))
}

const fn hull(a: Interval, b: Interval) -> Interval {
    Interval::from_bounds(a.lower().min(b.lower()), a.upper().max(b.upper()))
}

fn bilinear_field(values: &[f64; 4]) -> (Interval, [Interval; 2]) {
    let [a, b, c, d] = values.map(Interval::exact);
    (
        Interval::from_bounds(
            values.iter().copied().fold(f64::INFINITY, f64::min),
            values.iter().copied().fold(f64::NEG_INFINITY, f64::max),
        ),
        [
            hull(difference(b, a), difference(d, c)),
            hull(difference(c, a), difference(d, b)),
        ],
    )
}

/// Bilinear value and derivatives on a restricted native stencil rectangle.
fn bilinear_field_on(values: &[f64; 4], [u, v]: [Interval; 2]) -> (Interval, [Interval; 2]) {
    let [a, b, c, d] = values.map(Interval::exact);
    let dx = difference(b, a);
    let dy = difference(c, a);
    let cross = difference(difference(d, c), dx);
    (cross.mul(v).add(dx).mul(u).add(dy.mul(v)).add(a), [
        cross.mul(v).add(dx),
        cross.mul(u).add(dy),
    ])
}

fn quadratic_field(values: &[f64; 9]) -> (Interval, [Interval; 2]) {
    quadratic_field_on(values, [Interval::from_bounds(0.0, 2.0); 2])
}

/// Tensor quadratic value and derivatives on one native stencil rectangle.
fn quadratic_field_on(values: &[f64; 9], [u, v]: [Interval; 2]) -> (Interval, [Interval; 2]) {
    let two = Interval::exact(2.0);
    let (rows, _) = values.as_chunks::<3>();
    let mut coefficients = [[Interval::exact(0.0); 3]; 3];
    for (row, values) in coefficients.iter_mut().zip(rows) {
        *row = quadratic_coefficients(values.map(Interval::exact));
    }
    let [mut south, mut middle, mut north] = coefficients;
    for ((a, b), c) in south.iter_mut().zip(&mut middle).zip(&mut north) {
        [*a, *b, *c] = quadratic_coefficients([*a, *b, *c]);
    }
    let coefficients = [south, middle, north];
    let evaluate = |[constant, linear, quadratic]: [Interval; 3], t: Interval| {
        quadratic.mul(t).add(linear).mul(t).add(constant)
    };
    let rows = coefficients.map(|row| evaluate(row, u));
    let dx = coefficients.map(|[_, linear, quadratic]| quadratic.mul(two).mul(u).add(linear));
    (evaluate(rows, v), [
        evaluate(dx, v),
        rows[2].mul(two).mul(v).add(rows[1]),
    ])
}

/// Power coefficients retain a constant shift's exact derivative cancellation.
fn quadratic_coefficients([a, b, c]: [Interval; 3]) -> [Interval; 3] {
    let first = difference(b, a);
    let second = difference(difference(c, b), first).mul(Interval::exact(0.5));
    [a, first.sub(second), second]
}

/// Equal stored constants have exactly zero geometric difference.
fn difference(a: Interval, b: Interval) -> Interval {
    if a.has_equal_bounds() && a == b {
        Interval::exact(0.0)
    } else {
        a.sub(b)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::TransformOptions;

    #[test]
    fn exterior_singleton_uses_the_clamped_edge_not_neighbor_samples() {
        // Actual B9 mixed-child lookup, whose next column contains 450 arcseconds.
        let spacing = 0.5_f64.to_radians();
        let (u, slope) = stencil_axis_parameters(
            Interval::exact(-1.745_329_251_994_329_7e-7),
            0.0,
            spacing,
            0,
            3,
            false,
        )
        .unwrap();
        let (v, _) = stencil_axis_parameters(
            Interval::exact(0.004_363_323_129_985_823),
            0.0,
            spacing,
            0,
            3,
            false,
        )
        .unwrap();
        assert_eq!(u, Interval::exact(0.0));
        assert_eq!(slope, Interval::exact(0.0));
        let (value, derivative) = bilinear_field_on(&[0.0, 450.0, 0.0, 450.0], [u, v]);
        assert_eq!(value, Interval::exact(0.0));
        assert_eq!(derivative[0].mul(slope), Interval::exact(0.0));
        assert_eq!(derivative[1], Interval::exact(0.0));
    }

    #[test]
    fn halo_to_interior_parameters_include_the_closed_clamp_tie() {
        let (u, slope) =
            stencil_axis_parameters(Interval::from_bounds(-1e-5, 0.25), 0.0, 0.5, 0, 3, false)
                .unwrap();
        assert_eq!(u.lower(), 0.0);
        assert!(u.upper() >= 0.5 && u.upper() < 0.51);
        assert_eq!(slope, Interval::from_bounds(0.0, 1.0));
        let (_, tie_slope) =
            stencil_axis_parameters(Interval::exact(0.0), 0.0, 0.5, 0, 3, false).unwrap();
        assert_eq!(tie_slope, Interval::from_bounds(0.0, 1.0));
        let (value, _) = bilinear_field_on(&[0.0, 450.0, 0.0, 450.0], [
            u,
            Interval::from_bounds(0.25, 0.75),
        ]);
        assert!(value.lower() <= 0.0 && value.upper() >= 225.0);
        assert!(
            value.upper() < 226.0,
            "the whole 450-arcsecond stencil is not the range"
        );
    }

    #[rstest::rstest]
    #[case::bilinear(false, 3, 1.0)]
    #[case::biquadratic(true, 2, 2.0)]
    fn upper_exterior_clamp_uses_native_raster_count_before_window_shift(
        #[case] quadratic: bool,
        #[case] index: i32,
        #[case] expected: f64,
    ) {
        let (position, slope) = stencil_axis_parameters(
            Interval::from_bounds(12.000_001, 12.000_002),
            10.0,
            0.5,
            index,
            5,
            quadratic,
        )
        .unwrap();
        assert_eq!(position, Interval::exact(expected));
        assert_eq!(slope, Interval::exact(0.0));
    }

    #[test]
    fn interior_normalization_keeps_the_unclamped_geometric_slope() {
        for quadratic in [false, true] {
            let (position, slope) = stencil_axis_parameters(
                Interval::from_bounds(10.125, 10.25),
                10.0,
                0.5,
                0,
                5,
                quadratic,
            )
            .unwrap();
            assert!(position.lower() <= 0.25 && position.upper() >= 0.5);
            assert!(position.lower() > 0.24 && position.upper() < 0.51);
            assert_eq!(slope, Interval::exact(1.0));
        }
    }

    #[test]
    fn a_narrow_halo_does_not_authorize_a_periodic_or_shifted_copy() {
        let narrow = [0.0, 0.0, 1.0, 1.0, 0.5, 0.5];
        assert!(unshifted_longitude_region(
            &[-1e-5, 0.25, -1e-5, 0.25],
            &narrow
        ));
        let periodic = [
            0.0,
            0.0,
            std::f64::consts::TAU,
            1.0,
            std::f64::consts::FRAC_PI_2,
            0.5,
        ];
        assert!(!unshifted_longitude_region(
            &[-1e-5, 0.25, -1e-5, 0.25],
            &periodic
        ));
        assert!(unshifted_longitude_region(
            &[0.25, 0.25, 0.5, 0.5],
            &periodic
        ));
        let shifted = std::f64::consts::TAU + 0.25;
        assert!(!unshifted_longitude_region(
            &[shifted, 0.25, shifted, 0.25],
            &narrow
        ));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython grid readers")]
    fn actual_mixed_child_field_retains_exterior_clamp_and_spanning_halo_ranges() {
        use pyo3::Python;

        use crate::crs::frame::{Frame, crs_arc_static};
        use crate::crs::space_transform::stages::subdivision::tests::fixture;
        use crate::crs::{
            GridPhase, GridView, NativePhaseKind, ProjDirection, SpaceCoordinateTransform,
            StageEvent,
        };
        use crate::geometry::Point;
        use crate::geometry::space::Space;

        crate::test_support::initialize_python();
        Python::attach(|py| {
            let (_owner, source) = fixture(py, "mixed_child");
            let target = Space::planar(Frame::Crs(crs_arc_static("OGC:CRS84")));
            let operation =
                SpaceCoordinateTransform::new(&source, target, TransformOptions::default())
                    .unwrap();
            operation
                .with_request(|held| {
                    let parent = held.map_sample_xy(Point::new_raw_xy(-0.25, 0.25))?;
                    let observed = held.observe_sample(Point::new_raw_xy(-1e-5, 0.25))?;
                    let actual = observed.mapped();
                    assert_eq!(
                        actual.y.to_bits(), parent.y.to_bits(),
                        "the actual clamped child retains the parent's zero shift"
                    );
                    // Stay inside the final cell: the exact reader-selection
                    // tie is a separate rule from using the final raster nodes.
                    let near_edge = 0.999_f64;
                    let corner = held.map_sample_xy(Point::new_raw_xy(near_edge, near_edge))?;
                    // The native reader converts the stored arcseconds to float radians.
                    let tolerance_degrees = 1e-8_f64;
                    assert!((corner.y - near_edge * 1.25).abs() < tolerance_degrees, "{corner:?}");
                    let native_shift = (corner.y - near_edge).to_radians();
                    let phases = observed.phases(NativePhaseKind::Lookup {
                        phase: 0,
                        iteration: 0,
                    });
                    let [lookup] = phases.as_slice() else {
                        panic!("the actual sample must execute one grid lookup");
                    };
                    let x = -1.745_329_251_994_329_7e-7;
                    let y = 0.004_363_323_129_985_823;
                    let mut visited = false;
                    held.visit_stages(ProjDirection::Forward, |stage| {
                        if stage.event() != StageEvent::Enter
                            || stage.identity() != lookup.mapping.identity()
                            || stage.direction() != lookup.mapping.direction()
                        {
                            return Ok(());
                        }
                        visited = true;
                        let upper = near_edge.to_radians();
                        let mut final_corner = false;
                        stage.visit_grid_window(GridPhase::Main, [upper; 4], |view| {
                            if let GridView::Support(support) = view {
                                assert_eq!(support.reader(), Some(1));
                                assert_eq!(support.status(), GridSupportStatus::Present);
                                let field = horizontal_field(&support).unwrap();
                                assert_eq!(support.indices(), &[1, 1, 2, 2]);
                                assert_eq!(support.node_indices().first_chunk::<8>(), Some(&[1, 1, 2, 1, 1, 2, 2, 2]));
                                let shift_range = field.value[1];
                                assert!(shift_range.lower() <= native_shift && native_shift <= shift_range.upper(),
                                    "the field must enclose the evaluated shift {native_shift}: {shift_range:?}");
                                final_corner = true;
                            }
                            Ok(())
                        })?;
                        assert!(final_corner);
                        for (window, singleton) in [
                            ([x, y, x, y], true),
                            ([x, y, 0.25_f64.to_radians(), y], false),
                        ] {
                            let mut cells = 0;
                            stage.visit_grid_window(GridPhase::Main, window, |view| {
                                let GridView::Support(support) = view else {
                                    return Ok(());
                                };
                                if support.reader() != Some(1) {
                                    return Ok(());
                                }
                                cells += 1;
                                assert_eq!(support.status(), GridSupportStatus::Present);
                                assert_eq!(support.raster_size(), &[3, 3]);
                                assert_eq!(support.interpolation(), GridInterpolation::Bilinear);
                                assert!(
                                    support.values().as_chunks::<3>().0.iter().take(4).any(|node| {
                                        f64::from(node[1]) * support.scale()[1] > 0.1_f64.to_radians()
                                    }),
                                    "the genuine neighboring column has a nonzero latitude shift"
                                );
                                let field = horizontal_field(&support).unwrap();
                                assert!(constant_horizontal_field(&support)?.is_none());
                                assert!(field.evaluation_error > 0.0);
                                assert!(field.value[1].lower() >= -1e-12);
                                if singleton {
                                    assert_eq!(support.region(), &window);
                                    assert_eq!(support.open_axes(), 0);
                                    assert!(field.value[1].upper() < 1e-12);
                                    assert_eq!(field.derivative[1][0], Interval::exact(0.0));
                                    assert_eq!(field.derivative[1][1], Interval::exact(0.0));
                                } else {
                                    assert!(
                                        field.value[1].upper() < 0.063_f64.to_radians(),
                                        "the issued half-cell stratum cannot use the whole 0.125-degree stencil"
                                    );
                                }
                                Ok(())
                            })?;
                            assert!(cells > 0, "the actual native child must supply the field");
                        }
                        Ok(())
                    })?;
                    assert!(visited, "the actual grid owner must execute");
                    Ok(())
                })
                .unwrap();
        });
    }

    #[test]
    fn constant_quadratic_has_zero_geometric_deformation() {
        let (value, derivative) = quadratic_field(&[1e8; 9]);
        assert_eq!(value, Interval::exact(1e8));
        assert_eq!(derivative, [Interval::exact(0.0); 2]);
    }

    #[test]
    fn quadratic_cross_term_encloses_its_field_and_derivatives() {
        let (value, derivative) = quadratic_field(&[0.0, 0.0, 0.0, 0.0, 1.0, 2.0, 0.0, 2.0, 4.0]);
        assert!(value.lower() <= 0.0 && value.upper() >= 4.0);
        for derivative in derivative {
            assert!(derivative.lower() <= 0.0 && derivative.upper() >= 2.0);
        }
    }

    #[test]
    fn partial_stencil_queries_shrink_bilinear_and_quadratic_images() {
        let quarter_to_half = Interval::from_bounds(0.25, 0.5);
        let (linear, _) = bilinear_field_on(&[0.0, 2.0, 0.0, 2.0], [
            quarter_to_half,
            Interval::from_bounds(0.0, 1.0),
        ]);
        assert!(linear.lower() <= 0.5 && linear.upper() >= 1.0);
        assert!(linear.lower() > 0.0 && linear.upper() < 2.0);
        let (quadratic, _) = quadratic_field_on(
            &[0.0, 1.0, 4.0, 1.0, 2.0, 5.0, 4.0, 5.0, 8.0],
            [quarter_to_half; 2],
        );
        assert!(quadratic.lower() <= 0.125 && quadratic.upper() >= 0.5);
        assert!(quadratic.lower() > 0.0 && quadratic.upper() < 1.0);
    }
}
