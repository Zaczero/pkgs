//! Request-scoped construction cells of same-execution native raw observations.
//!
//! Exact midpoint cells and affine transport own the construction convention.
//! Additional computational freedom requires a separately qualified local native
//! model. Raw spacing, source uncertainty and finite-image bounds grant none.

use super::{Backend, StageFrame, StageProgram};
use crate::crs::NativePhaseMap;
use crate::error::Result;
use crate::geometry::ExactRational;
use crate::geometry::interval::Interval;

/// Native state from ONE observed whole-operation execution. Original source
/// correspondence remains with its issuing source sample. This object neither
/// encloses the ideal projection nor absorbs source-location uncertainty.
#[derive(Clone)]
pub(super) struct RawConstructionObservation<'map, 'request> {
    mapping: NativePhaseMap<'map, 'request>,
    lanes: ObservedConstructionLanes,
    scales: NativeKernelScales,
}

/// The native coefficients the qualified Mercator and Gnomonic core laws read.
#[derive(Clone, Copy)]
struct NativeKernelScales {
    scale: f64,
    flattening: f64,
}

impl NativeKernelScales {
    const fn from_frame(frame: &StageFrame) -> Self {
        Self {
            scale: frame.scale,
            flattening: frame.flattening,
        }
    }
}

/// Prepared kernel input and raw output from the same native execution.
#[derive(Clone, Copy)]
pub(super) struct ObservedConstructionLanes {
    pub(super) prepared: [Option<f64>; 4],
    pub(super) raw: [Option<f64>; 4],
}

impl<'map, 'request> RawConstructionObservation<'map, 'request> {
    /// Prepared and raw native lanes from this unique same-execution phase pair.
    ///
    /// These are factual observations, not construction permission or a kernel
    /// error estimate. Absent ancillary lanes remain absent.
    #[cfg(test)]
    pub(super) fn observed_lanes(&self) -> Result<ObservedConstructionLanes> {
        self.mapping.check_selection()?;
        Ok(self.lanes)
    }

    pub(super) fn cell(&self) -> Result<Option<NativeConstructionCell<'map, 'request>>> {
        self.mapping.check_selection()?;
        let Some(radius) = self.computational_loss()? else {
            return Ok(None);
        };
        let [Some(x), Some(y), z, time] = self.lanes.raw else {
            return Ok(None);
        };
        let [x, y] = [binary64_cell(x)?, binary64_cell(y)?];
        let lower = [
            x[0].try_subtract(&radius[0])?,
            y[0].try_subtract(&radius[1])?,
        ];
        let upper = [x[1].try_add(&radius[0])?, y[1].try_add(&radius[1])?];
        let ancillary = [z, time].map(|value| value.map(ExactRational::from_f64));
        let input = [
            Interval::from_bounds(lower[0].outward_bounds()?.0, upper[0].outward_bounds()?.1),
            Interval::from_bounds(lower[1].outward_bounds()?.0, upper[1].outward_bounds()?.1),
            z.map_or_else(
                || Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY),
                Interval::exact,
            ),
            time.map_or_else(
                || Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY),
                Interval::exact,
            ),
        ];
        let program = StageProgram::capture(self.mapping.request())?;
        let Some(suffix) = program.raw_affine_suffix(&self.mapping, input)? else {
            return Ok(None);
        };
        let Some(vertices) = suffix.relation.xy_box_corners_exact(
            &lower,
            &upper,
            ancillary.each_ref().map(Option::as_ref),
        )?
        else {
            return Ok(None);
        };
        self.mapping.check_selection()?;
        Ok(Some(NativeConstructionCell {
            mapping: self.mapping.clone(),
            vertices,
        }))
    }

    /// Raw-kernel CORE loss, independently of original/prepared-input uncertainty.
    ///
    /// These locally qualified construction scales do not enclose the complete
    /// source conversion or absorb its separate preparation/location effects.
    fn computational_loss(&self) -> Result<Option<[ExactRational; 2]>> {
        self.mapping.check_selection()?;
        qualified_computational_loss(
            self.scales,
            self.mapping.method(),
            self.mapping.direction(),
            &self.lanes.prepared,
            &self.lanes.raw,
        )
    }
}

/// Qualified native raw-core construction scales from the independent M0 corpus.
///
/// Native Mercator's c1 scales covered every evaluated held-out case in both
/// directions. Forward ellipsoidal Gnomonic's c4 scale covered17 held-out cases.
/// The owning evidence manifest is native-resolution-evidence.json in the Space
/// numerical experiment's session directory. This is a declared construction
/// convention with bounded empirical qualification, not universal ideal error.
/// Repaired spherical Gnomonic's c1 terms additionally use the frozen
/// repaired-spherical-gnomonic-model.json:23 forward and15 inverse historically
/// reused held-out cases passed after the native repair. Inverse polar
/// longitude is outside that residual model; an exact-center copy has no core
/// arithmetic loss. Ellipsoidal inverse remains independently unqualified.
fn qualified_computational_loss(
    scales: NativeKernelScales,
    method: Option<&str>,
    direction: i32,
    prepared: &[Option<f64>; 4],
    raw: &[Option<f64>; 4],
) -> Result<Option<[ExactRational; 2]>> {
    let [Some(x), Some(y), ..] = *raw else {
        return Ok(None);
    };
    if ![x, y].iter().all(|value| value.is_finite())
        || !prepared[..2]
            .iter()
            .all(|value| value.is_some_and(f64::is_finite))
    {
        return Ok(None);
    }
    let magnitude = |value: f64| ExactRational::from_f64(value.abs());
    let unit_roundoff = ExactRational::from_f64(f64::EPSILON * 0.5);
    let scale = match (method, direction) {
        (Some("merc"), 1) if scales.scale.is_finite() => [
            magnitude(x),
            magnitude(scales.scale).try_add(&magnitude(y))?,
        ],
        (Some("merc"), -1) => [magnitude(x), ExactRational::one()],
        (Some("gnom"), 1) if scales.flattening == 0.0 => {
            let scale = ExactRational::one()
                .try_add(&magnitude(x).try_product(&magnitude(x))?)?
                .try_add(&magnitude(y).try_product(&magnitude(y))?)?;
            [scale.clone(), scale]
        },
        (Some("gnom"), -1) if scales.flattening == 0.0 => {
            if prepared[0] == Some(0.0) && prepared[1] == Some(0.0) {
                // The repaired native branch returns {0, phi0} directly.
                // Origin declaration/preparation is a separate owner.
                [ExactRational::zero(), ExactRational::zero()]
            } else if y.abs() < std::f64::consts::FRAC_PI_2 {
                [nonpolar_longitude_scale(y)?, ExactRational::one()]
            } else {
                // At a physical pole longitude has no finite conditioning
                // scale. Native point execution and pole incidence continue.
                return Ok(None);
            }
        },
        (Some("gnom"), 1)
            if scales.flattening.is_finite()
                && scales.flattening != 0.0
                && scales.flattening < 1.0 =>
        {
            let polar =
                ExactRational::one().try_subtract(&ExactRational::from_f64(scales.flattening))?;
            let equatorial_meridian = polar.try_product(&polar)?;
            let polar_radius = ExactRational::one().try_quotient(&polar)?;
            let (minimum, maximum) = if equatorial_meridian.try_cmp(&polar_radius)?.is_gt() {
                (polar_radius, equatorial_meridian)
            } else {
                (equatorial_meridian, polar_radius)
            };
            // rho² and the condition scale remain rational: a finite native
            // observation must not overflow an avoidable binary64 intermediate.
            let rho_squared = magnitude(x)
                .try_product(&magnitude(x))?
                .try_add(&magnitude(y).try_product(&magnitude(y))?)?;
            let scale = maximum
                .try_product(
                    &ExactRational::one()
                        .try_add(&rho_squared.try_quotient(&minimum.try_product(&minimum)?)?)?,
                )?
                .try_product(&ExactRational::from_f64(4.0))?;
            [scale.clone(), scale]
        },
        _ => return Ok(None),
    };
    Ok(Some([
        scale[0].try_product(&unit_roundoff)?,
        scale[1].try_product(&unit_roundoff)?,
    ]))
}

/// Conservatively compose `1/cos(latitude)` on the nonpolar native output bank.
///
/// The alternating cosine series through degree22 is a lower bound throughout
/// `|latitude| < binary64(pi/2)`. Its next term is below1e-19, smaller than the
/// cosine at the last admitted binary64 latitude. Exact rational composition
/// retains positivity near the pole without cancellation or a libm error model.
fn nonpolar_longitude_scale(latitude: f64) -> Result<ExactRational> {
    if latitude == 0.0 {
        return Ok(ExactRational::one());
    }
    if latitude.abs() <= f64::EPSILON.sqrt() {
        // A short outward bound suffices here and avoids materializing powers
        // of subnormal angles in a rational sum close to one.
        let angle = Interval::exact(latitude);
        let cosine = Interval::exact(1.0)
            .sub(angle.mul(angle).mul(Interval::exact(0.5)))
            .lower();
        return ExactRational::one().try_quotient(&ExactRational::from_f64(cosine));
    }
    let latitude = ExactRational::from_f64(latitude);
    let square = latitude.try_product(&latitude)?;
    let mut term = ExactRational::one();
    let mut cosine = ExactRational::one();
    for degree in 1_u32..=11 {
        let even = degree.wrapping_mul(2);
        let denominator = even.wrapping_mul(even.wrapping_sub(1));
        term = term
            .try_product(&square)?
            .try_quotient(&ExactRational::from_f64(f64::from(denominator)))?;
        cosine = if degree & 1 == 0 {
            cosine.try_add(&term)?
        } else {
            cosine.try_subtract(&term)?
        };
    }
    ExactRational::one().try_quotient(&cosine)
}

impl<'map, 'request> StageProgram<'map, 'request> {
    /// Retain unique prepared/raw state from the actual successful observation.
    pub(super) fn construction_observation(
        &self,
        mapping: NativePhaseMap<'map, 'request>,
        prepared: Option<[Option<f64>; 4]>,
        raw: [Option<f64>; 4],
    ) -> Option<RawConstructionObservation<'map, 'request>> {
        let Backend::Native { table } = &self.backend else {
            return None;
        };
        let prepared = prepared?;
        let stage = table.stages().iter().find(|stage| {
            stage.key.identity == mapping.identity()
                && stage.key.direction == mapping.direction()
                && stage.key.candidate == mapping.candidate()
        })?;
        Some(RawConstructionObservation {
            mapping,
            lanes: ObservedConstructionLanes { prepared, raw },
            scales: NativeKernelScales::from_frame(&stage.frame),
        })
    }
}

/// Exact affine image of qualified raw-kernel-core construction freedom.
///
/// Vertices remain correlated. Their WORLD bounding box is not the admissible
/// set. This loan belongs to the actual request/policy; replacement/readmission
/// retires it. Original/prepared-input loss and source-location uncertainty remain
/// separate; this core cell does not claim complete source-conversion accuracy.
/// No interval/domain/side/field/endpoint/M/Z authority is included.
#[derive(Clone)]
pub(crate) struct NativeConstructionCell<'map, 'request> {
    mapping: NativePhaseMap<'map, 'request>,
    vertices: [[ExactRational; 2]; 4],
}

impl NativeConstructionCell<'_, '_> {
    /// Native target-WORLD vertices, before any actual tile affine or axis reversal.
    pub(crate) fn vertices(&self) -> Result<&[[ExactRational; 2]; 4]> {
        self.mapping.check_selection()?;
        Ok(&self.vertices)
    }

    /// Membership in the closed exact parallelogram, including degenerate cells.
    #[cfg(test)]
    pub(crate) fn contains(&self, point: &[ExactRational; 2]) -> Result<bool> {
        contains(self.vertices()?, point)
    }
}

/// Closed binary64 midpoint cell, retaining binade/subnormal asymmetry.
///
/// At a finite extreme, the virtual next finite-format value defines the
/// overflow boundary. Closure at shared midpoints is the construction convention,
/// not a claim that round-to-nearest-even maps a midpoint to both neighbors.
pub(crate) fn binary64_cell(value: f64) -> Result<[ExactRational; 2]> {
    debug_assert!(
        value.is_finite(),
        "raw phase admission supplies finite lanes"
    );
    let center = ExactRational::from_f64(value);
    let previous = value.next_down();
    let next = value.next_up();
    let low_step = if previous.is_finite() {
        center.try_subtract(&ExactRational::from_f64(previous))?
    } else {
        ExactRational::from_f64(next).try_subtract(&center)?
    };
    let high_step = if next.is_finite() {
        ExactRational::from_f64(next).try_subtract(&center)?
    } else {
        center.try_subtract(&ExactRational::from_f64(previous))?
    };
    let half = ExactRational::from_f64(0.5);
    Ok([
        center.try_subtract(&low_step.try_product(&half)?)?,
        center.try_add(&high_step.try_product(&half)?)?,
    ])
}

#[cfg(test)]
fn contains(vertices: &[[ExactRational; 2]; 4], point: &[ExactRational; 2]) -> Result<bool> {
    for axis in 0..2 {
        let mut lower = &vertices[0][axis];
        let mut upper = lower;
        for vertex in vertices.iter().skip(1) {
            if vertex[axis].try_cmp(lower)?.is_lt() {
                lower = &vertex[axis];
            }
            if vertex[axis].try_cmp(upper)?.is_gt() {
                upper = &vertex[axis];
            }
        }
        if point[axis].try_cmp(lower)?.is_lt() || point[axis].try_cmp(upper)?.is_gt() {
            return Ok(false);
        }
    }
    let mut positive = false;
    let mut negative = false;
    for (from, to) in vertices.iter().zip(vertices.iter().cycle().skip(1)) {
        let edge = [to[0].try_subtract(&from[0])?, to[1].try_subtract(&from[1])?];
        let offset = [
            point[0].try_subtract(&from[0])?,
            point[1].try_subtract(&from[1])?,
        ];
        let cross = edge[0]
            .try_product(&offset[1])?
            .try_subtract(&edge[1].try_product(&offset[0])?)?;
        let order = cross.try_cmp(&ExactRational::zero())?;
        positive |= order.is_gt();
        negative |= order.is_lt();
        if positive && negative {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::TransformOptions;
    use crate::crs::space_transform::stages::affine::{AffineKernel, ExactAffine};
    use crate::geometry::Point;
    use crate::geometry::space::Space;

    #[test]
    fn inverse_longitude_conditioning_keeps_nonpolar_scale_without_cancellation() {
        assert_eq!(nonpolar_longitude_scale(0.0).unwrap(), ExactRational::one());
        let unit = ExactRational::one();
        let actual = nonpolar_longitude_scale(1.0).unwrap();
        // Independent enclosing decimal values of cos(1 radian).
        let lower = unit
            .try_quotient(&ExactRational::from_f64(0.540_302_305_868_139_8))
            .unwrap();
        let upper = unit
            .try_quotient(&ExactRational::from_f64(0.540_302_305_868_139_6))
            .unwrap();
        assert!(actual.try_cmp(&lower).unwrap().is_gt());
        assert!(actual.try_cmp(&upper).unwrap().is_lt());
        let near_pole = nonpolar_longitude_scale(std::f64::consts::FRAC_PI_2.next_down()).unwrap();
        assert!(
            near_pole
                .try_cmp(&ExactRational::from_f64(1e15))
                .unwrap()
                .is_gt()
        );
        assert_eq!(nonpolar_longitude_scale(-1.0).unwrap(), actual);
        let tiny = nonpolar_longitude_scale(f64::from_bits(1)).unwrap();
        assert!(tiny.try_cmp(&ExactRational::one()).unwrap().is_gt());
        assert!(
            tiny.try_cmp(&ExactRational::from_f64(1.0_f64.next_up()))
                .unwrap()
                .is_lt()
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
    fn repaired_native_spherical_gnomonic_issues_its_directional_core_scales() {
        use crate::crs::frame::Frame;
        use crate::crs::space_transform::SpaceCoordinateTransform;

        let geographic = Space::planar(Frame::Crs("+proj=longlat +R=1 +type=crs".into()));
        let projected = Space::planar(Frame::Crs(
            "+proj=gnom +R=1 +lat_0=0 +lon_0=0 +type=crs".into(),
        ));
        let unit = ExactRational::from_f64(2.0_f64.powi(-53));
        for (source, target, direction) in [
            (&geographic, projected.clone(), 1),
            (&projected, geographic.clone(), -1),
        ] {
            let operation =
                SpaceCoordinateTransform::new(source, target, TransformOptions::default()).unwrap();
            operation
                .with_request(|held| {
                    held.observe_sample(Point::new_raw_xy(0.1, 0.2))?;
                    let program = StageProgram::capture(held)?;
                    let Backend::Native { table } = &program.backend else {
                        panic!("this qualification is for the actual native kernel");
                    };
                    let stage = table
                        .stages()
                        .iter()
                        .find(|stage| {
                            matches!(
                                stage.kernel.projection(),
                                Some(super::super::Projection::Gnomonic)
                            ) && stage.key.direction == direction
                        })
                        .expect("the held operation contains gnomonic");
                    assert_eq!(stage.frame.flattening, 0.0);
                    let scales = NativeKernelScales::from_frame(&stage.frame);
                    let prepared = [Some(1.0), Some(0.0), None, None];
                    if direction == 1 {
                        let raw = [Some(3.0), Some(4.0), None, None];
                        let expected = unit.try_product(&ExactRational::from_f64(26.0))?;
                        assert_eq!(
                            qualified_computational_loss(
                                scales,
                                Some("gnom"),
                                direction,
                                &prepared,
                                &raw
                            )?
                            .unwrap(),
                            [expected.clone(), expected]
                        );
                        let huge = [Some(1e200), Some(-1e200), None, None];
                        let scale = qualified_computational_loss(
                            scales,
                            Some("gnom"),
                            direction,
                            &prepared,
                            &huge,
                        )?
                        .unwrap();
                        assert!(
                            scale[0]
                                .try_cmp(&ExactRational::from_f64(f64::MAX))?
                                .is_gt()
                        );
                    } else {
                        let raw = [Some(0.5), Some(0.0), None, None];
                        assert_eq!(
                            qualified_computational_loss(
                                scales,
                                Some("gnom"),
                                direction,
                                &prepared,
                                &raw
                            )?
                            .unwrap(),
                            [unit.clone(), unit.clone()]
                        );
                        assert_eq!(
                            qualified_computational_loss(
                                scales,
                                Some("gnom"),
                                direction,
                                &[Some(0.0), Some(0.0), None, None],
                                &[Some(0.0), Some(stage.frame.latitude_origin), None, None]
                            )?
                            .unwrap(),
                            [ExactRational::zero(), ExactRational::zero()]
                        );
                        assert!(
                            qualified_computational_loss(
                                scales,
                                Some("gnom"),
                                direction,
                                &prepared,
                                &[Some(0.0), Some(std::f64::consts::FRAC_PI_2), None, None]
                            )?
                            .is_none()
                        );
                    }
                    Ok(())
                })
                .unwrap();
        }
    }

    #[test]
    fn midpoint_cells_preserve_binade_subnormal_and_finite_overflow_boundaries() {
        let one = ExactRational::one();
        let cell = binary64_cell(1.0).unwrap();
        let lower = one.try_subtract(&cell[0]).unwrap();
        let upper = cell[1].try_subtract(&one).unwrap();
        assert_eq!(
            upper,
            lower.try_product(&ExactRational::from_f64(2.0)).unwrap(),
            "the predecessor's gap at a binade is half the successor's gap",
        );
        let next = binary64_cell(1.0_f64.next_up()).unwrap();
        assert_eq!(
            cell[1], next[0],
            "closed construction cells share their exact midpoint",
        );
        let half_subnormal = ExactRational::from_f64(f64::from_bits(1))
            .try_product(&ExactRational::from_f64(0.5))
            .unwrap();
        assert_eq!(binary64_cell(0.0).unwrap(), [
            ExactRational::zero().try_subtract(&half_subnormal).unwrap(),
            half_subnormal,
        ],);
        let maximum = ExactRational::from_f64(f64::MAX);
        let half_gap = maximum
            .try_subtract(&ExactRational::from_f64(f64::MAX.next_down()))
            .unwrap()
            .try_product(&ExactRational::from_f64(0.5))
            .unwrap();
        let maximum_cell = binary64_cell(f64::MAX).unwrap();
        assert_eq!(maximum_cell[1], maximum.try_add(&half_gap).unwrap());
        assert!(maximum_cell[1].try_cmp(&maximum).unwrap().is_gt());
        let minimum_cell = binary64_cell(-f64::MAX).unwrap();
        assert_eq!(
            minimum_cell[0],
            ExactRational::zero()
                .try_subtract(&maximum_cell[1])
                .unwrap(),
        );
    }

    #[test]
    fn affine_cell_membership_preserves_correlation_behind_a_large_origin() {
        let mut affine = ExactAffine::identity();
        let kernel = AffineKernel::new(
            [
                [1.0, 1.0, 0.0, 0.0],
                [0.0, 1.0, 0.0, 0.0],
                [0.0, 0.0, 1.0, 0.0],
                [0.0, 0.0, 0.0, 1.0],
            ],
            [1e20, 0.0, 0.0, 0.0],
        )
        .unwrap();
        affine.append(&kernel).unwrap();
        let vertices = affine
            .xy_box_corners_exact(
                &[-1.0, -1.0].map(ExactRational::from_f64),
                &[1.0, 1.0].map(ExactRational::from_f64),
                [None, None],
            )
            .unwrap()
            .unwrap();
        let origin = ExactRational::from_f64(1e20);
        assert!(contains(&vertices, &[origin.clone(), ExactRational::zero()]).unwrap());
        let outside = [
            origin.try_add(&ExactRational::from_f64(1.5)).unwrap(),
            ExactRational::from_f64(-0.75),
        ];
        assert!(
            !contains(&vertices, &outside).unwrap(),
            "the WORLD bounding box does not grant the skew cell's missing corner",
        );
        assert_eq!(
            outside[0].round().unwrap(),
            1e20,
            "absolute scalar publication would erase this distinction",
        );
    }

    #[test]
    fn degenerate_affine_cells_remain_bounded_segments_or_singletons() {
        let segment = [[-1.0, 0.0], [1.0, 0.0], [1.0, 0.0], [-1.0, 0.0]]
            .map(|point| point.map(ExactRational::from_f64));
        assert!(contains(&segment, &[0.0, 0.0].map(ExactRational::from_f64)).unwrap());
        assert!(!contains(&segment, &[2.0, 0.0].map(ExactRational::from_f64)).unwrap());
        assert!(!contains(&segment, &[0.0, 0.5].map(ExactRational::from_f64)).unwrap());
        let point = std::array::from_fn(|_| [2.0, 3.0].map(ExactRational::from_f64));
        assert!(contains(&point, &[2.0, 3.0].map(ExactRational::from_f64)).unwrap());
        assert!(!contains(&point, &[2.0, 3.5].map(ExactRational::from_f64)).unwrap());
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
    fn a_raw_cell_crossing_a_real_suffix_bank_cannot_borrow_center_applicability() {
        use crate::crs::NativePhaseKind;
        use crate::crs::frame::Frame;
        use crate::crs::space_transform::SpaceCoordinateTransform;

        let source = Space::planar(Frame::Crs("+proj=merc +R=1 +type=crs".into()));
        let target = Space::planar(Frame::Crs("+proj=longlat +R=1 +type=crs".into()));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        operation
            .with_request(|held| {
                let observation =
                    held.observe_sample(Point::new_raw_xy(std::f64::consts::PI - 0.01, 0.0))?;
                let raw = observation
                    .phases(NativePhaseKind::KernelOutput)
                    .into_iter()
                    .find(|phase| {
                        phase.mapping.direction() < 0 && phase.mapping.method() == Some("merc")
                    })
                    .expect("the actual spherical Mercator inverse emits its angular raw phase");
                let program = StageProgram::capture(held)?;
                let mut input = raw.coordinate.map(|value| {
                    value.map_or_else(
                        || Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY),
                        Interval::exact,
                    )
                });
                assert!(
                    program.raw_affine_suffix(&raw.mapping, input)?.is_some(),
                    "this actual observation has a locally affine suffix",
                );
                // This is a candidate applicability rectangle, not an admitted
                // computational-loss model or a fabricated native cell.
                input[0] =
                    Interval::from_bounds(std::f64::consts::PI - 0.02, std::f64::consts::PI + 0.02);
                assert!(
                    program.raw_affine_suffix(&raw.mapping, input)?.is_none(),
                    "the complete cell crosses native inverse longitude wrapping",
                );
                Ok(())
            })
            .unwrap();
    }
}
