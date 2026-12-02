//! Captured Mercator range facts and owned scalar numerical loans.
//!
//! Shared callback mathematics retains the actual scale and scalar framing.
//! Range/preimage facts and post-request scalar geometry remain distinct from
//! source domain, coordinate execution, selection and independent fields.

use super::{ProjectionImage, ordinary_input};
use crate::crs::in_core::bounds::conformal::{evaluation_margin, isometric, latitude};
use crate::crs::in_core::{MercatorScalarStep, MercatorScalarUnit, MercatorScalarWrapper};
use crate::crs::space_transform::stages::linear::{GEOCENTRIC_CARTESIAN, GEOCENTRIC_LATITUDE};
use crate::crs::space_transform::stages::program::NativePrograms;
use crate::crs::space_transform::stages::{Backend, Kernel, Stage, StageProgram};
use crate::crs::{
    FixedMercatorOrdinates, ProjDirection, SpaceCoordinateRequest, StageEvent, StageFamily,
};
use crate::error::{ErrorKind, Result};
use crate::geometry::interval::Interval;

impl SpaceCoordinateRequest<'_> {
    /// Copy actual fixed Mercator scalar mathematics from this fresh held walk.
    ///
    /// Only immutable coefficients and arithmetic survive this call. Native
    /// execution, ancillary admission and source/field proofs remain separate.
    ///
    /// # Errors
    ///
    /// Propagates native inspection failures and a changed selection receipt.
    pub(in crate::crs) fn captured_fixed_mercator_ordinates(
        &self,
    ) -> Result<Option<FixedMercatorOrdinates>> {
        let program = StageProgram::capture(self)?;
        let result = program.mercator_ordinates();
        if program.receipt != self.selection_policy_receipt() {
            return Err(ErrorKind::SelectionPolicyChanged.into());
        }
        Ok(result)
    }
}

impl StageProgram<'_, '_> {
    /// Follow a single actual constructor's separable latitude/northing lineage.
    ///
    /// Scalar wrappers and unit/sign rules retain their original order. Unknown,
    /// mixed or ancillary-coupled kernels and one-way omissions lend no profile.
    fn mercator_ordinates(&self) -> Option<FixedMercatorOrdinates> {
        if self.external_motion {
            return None;
        }
        let NativePrograms::Fixed(events) = self.native_programs()? else {
            return None;
        };
        let Backend::Native { table } = &self.backend else {
            return None;
        };
        let root = events.first()?.stage;
        if !root.invocation.is_some_and(|context| {
            !context.requires_input_time || context.coordinate_epoch.or(self.source_epoch).is_some()
        }) || table.stages().iter().any(|stage| {
            stage.has_directional_omission
                || stage.frame.scalar_auxiliaries_complete != 1
                || stage.flags & (GEOCENTRIC_CARTESIAN | GEOCENTRIC_LATITUDE) != 0
        }) {
            return None;
        }
        let mut before = Vec::new();
        let mut after = Vec::new();
        let mut lane = 1;
        let mut constructor = None;
        for event in events.iter() {
            let stage = event.stage;
            match event.phase {
                StageEvent::Enter | StageEvent::KernelOutput | StageEvent::Leave => {},
                StageEvent::Omitted | StageEvent::LookupEnter | StageEvent::LookupLeave => {
                    return None;
                },
                StageEvent::Kernel => {
                    let forward = stage.key.direction > 0;
                    if !matches!(stage.key.direction, -1 | 1) {
                        return None;
                    }
                    let input_lane = lane;
                    let step = match &stage.kernel {
                        Kernel::Projection(Some(projection)) => {
                            let super::super::Projection::Mercator(math) = projection.as_ref()
                            else {
                                return None;
                            };
                            if constructor.is_some() || lane != 1 {
                                return None;
                            }
                            let direction = if forward {
                                ProjDirection::Forward
                            } else {
                                ProjDirection::Inverse
                            };
                            constructor = Some((*math, direction));
                            continue;
                        },
                        Kernel::Units(units) => {
                            let lane = units.horizontal.get(lane)?;
                            let [input, output] = lane.quanta;
                            let unit =
                                MercatorScalarUnit::capture(lane.factor, input, output, lane.mode)?;
                            Some(MercatorScalarStep::Unit { unit, forward })
                        },
                        Kernel::Axis(axis) => {
                            let [x, y, ..] = axis.order;
                            let [x_sign, y_sign, ..] = axis.sign;
                            if !matches!([x_sign, y_sign], [-1 | 1, -1 | 1]) {
                                return None;
                            }
                            // Identity and XY swap are each their own inverse.
                            let next = match [x, y] {
                                [0, 1] => lane,
                                [1, 0] => lane ^ 1,
                                _ => return None,
                            };
                            let sign = *[x_sign, y_sign].get(if forward { next } else { lane })?;
                            lane = next;
                            Some(MercatorScalarStep::Sign(sign))
                        },
                        Kernel::Common
                            if matches!(
                                stage.family,
                                StageFamily::Pipeline | StageFamily::Identity
                            ) =>
                        {
                            None
                        },
                        Kernel::CoordinateSet(values) if values.active[..2] == [0, 0] => None,
                        Kernel::ZStack { .. } => None,
                        Kernel::Common
                        | Kernel::Affine(_)
                        | Kernel::CoordinateSet(_)
                        | Kernel::Projection(_)
                        | Kernel::Cartesian
                        | Kernel::Helmert(_) => return None,
                    };
                    let [prepare, finalize] = scalar_wrappers(stage, input_lane, lane)?;
                    let rules = if constructor.is_some() {
                        &mut after
                    } else {
                        &mut before
                    };
                    rules.extend(prepare);
                    rules.extend(step);
                    rules.extend(finalize);
                },
            }
        }
        if lane != 1 {
            return None;
        }
        let (math, direction) = constructor?;
        let geographic = match direction {
            ProjDirection::Forward => self.request.source_geographic_frame()?,
            ProjDirection::Inverse => self.request.target_geographic_frame()?,
        };
        Some(FixedMercatorOrdinates::from_native(
            geographic, before, math, after, direction,
        ))
    }
}

/// Retain provided phase arithmetic in both actual numerical directions.
///
/// Native kinds use X/Y pairs in forward prepare/finalize and inverse
/// prepare/finalize order. An axis kernel can move the scalar between lanes;
/// opposite traversal enters its output lane and leaves its input lane.
/// The Mercator body owns its separate latitude guard and plane framing.
fn scalar_wrappers(
    stage: &Stage,
    input_lane: usize,
    output_lane: usize,
) -> Option<[Option<MercatorScalarStep>; 2]> {
    let (pairs, []) = stage.frame.scalar_wrapper_kinds.as_chunks::<2>() else {
        return None;
    };
    let capture = |phase: usize, lane: usize| {
        let kind = *pairs.get(phase)?.get(lane)?;
        MercatorScalarWrapper::capture(kind, &stage.frame, lane)
    };
    let [prepare, finalize, inverse_prepare, inverse_finalize] = if stage.key.direction > 0 {
        [0, 1, 2, 3]
    } else {
        [2, 3, 0, 1]
    };
    Some([
        MercatorScalarStep::wrapper(
            capture(prepare, input_lane)?,
            capture(inverse_finalize, input_lane)?,
        ),
        MercatorScalarStep::wrapper(
            capture(finalize, output_lane)?,
            capture(inverse_prepare, output_lane)?,
        ),
    ])
}

/// Positive scale and the actual constructor's ordinary eccentricity interval.
fn parameters(stage: &Stage) -> Option<(Interval, Interval)> {
    let super::Projection::Mercator(profile) = stage.kernel.projection()? else {
        return None;
    };
    Some((
        Interval::exact(profile.scale()),
        Interval::exact(profile.eccentricity()),
    ))
}

/// Native family input admission, independently of numerical pole saturation.
fn admitted_input(direction: i32, input: [Interval; 4]) -> bool {
    match direction {
        1 => ordinary_input(input),
        -1 => [input[0], input[1]].iter().all(|value| finite(*value)),
        _ => false,
    }
}

/// Directional finite-success image with independently retained domain facts.
pub(in crate::crs::space_transform::stages) fn mercator_image(
    stage: &Stage,
    input: [Interval; 4],
) -> Option<ProjectionImage> {
    let (scale, eccentricity) = parameters(stage)?;
    let admitted = admitted_input(stage.key.direction, input);
    let xy = match stage.key.direction {
        1 => {
            let psi = isometric(input[1], eccentricity);
            [
                scale_lane(input[0], scale, false),
                psi.map_or(
                    Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY),
                    |psi| scale_lane(psi, scale, false),
                ),
            ]
        },
        -1 => [
            scale_lane(input[0], scale, true),
            latitude(scale_lane(input[1], scale, true), eccentricity),
        ],
        _ => return None,
    };
    // Finite native inverse evaluation can saturate at a represented pole.
    // Its scalar value is useful, but does not supply coordinate-XY injection.
    let coordinate_regular =
        admitted && (stage.key.direction > 0 || xy[1].abs_upper() < std::f64::consts::FRAC_PI_2);
    Some(ProjectionImage {
        xy,
        reversed: coordinate_regular.then_some(false),
        domain_admitted: admitted,
    })
}

/// Outer prepared input cover for every finite successful requested output.
///
/// Arithmetic at the projection boundary is widened before applying the
/// monotone opposite relation. This is a family bound, not execution of an
/// inverse PJ. Near a latitude asymptote the original prepared input is retained.
pub(in crate::crs::space_transform::stages) fn mercator_source_cover(
    stage: &Stage,
    input: [Interval; 4],
    target: [Interval; 2],
) -> Option<[Interval; 2]> {
    let (scale, eccentricity) = parameters(stage)?;
    match stage.key.direction {
        1 => {
            let x = scale_source(target[0], scale, false);
            let psi = scale_source(target[1], scale, false);
            Some([x, latitude(psi, eccentricity)])
        },
        -1 => {
            let x = scale_source(target[0], scale, true);
            if eccentricity.upper() * eccentricity.upper() >= 0.5 {
                return Some([x, input[1]]);
            }
            let margin = evaluation_margin(target[1].abs_upper());
            let requested_latitude = target[1].add(Interval::from_bounds(-margin, margin));
            let y = isometric(requested_latitude, eccentricity)
                .map_or(input[1], |psi| scale_source(psi, scale, true));
            Some([x, y])
        },
        _ => None,
    }
}

const fn unround(value: Interval) -> Interval {
    Interval::from_bounds(value.lower().next_down(), value.upper().next_up())
}

const fn finite(value: Interval) -> bool {
    value.lower().is_finite() && value.upper().is_finite()
}

/// Native multiplication/division by an exact unit scale leaves its lane intact.
fn scale_lane(value: Interval, scale: Interval, inverse: bool) -> Interval {
    if scale == Interval::exact(1.0) {
        value
    } else if inverse {
        value.div(scale)
    } else {
        value.mul(scale)
    }
}

/// Reverse only arithmetic the native scalar scale actually performs.
fn scale_source(value: Interval, scale: Interval, inverse: bool) -> Interval {
    if scale == Interval::exact(1.0) {
        value
    } else {
        scale_lane(unround(value), scale, !inverse)
    }
}
