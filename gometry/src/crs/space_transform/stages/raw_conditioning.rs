//! Exact affine finalization of raw coordinates from the same held executor.
//!
//! Whole native execution owns errors and selection. A successful raw kernel
//! lends its complete remaining affine suffix. An unavailable suffix retains the
//! already-executed ordinary observation, rather than executing fallback twice.

use super::StageProgram;
use super::affine::ExactAffine;
use super::raw_construction::{NativeConstructionCell, RawConstructionObservation};
use crate::crs::{NativePhaseKind, SpaceCoordinateRequest};
use crate::error::Result;
use crate::geometry::interval::Interval;
use crate::geometry::{ExactRational, MOrdinate, Point, ZOrdinate};

/// A per-position arithmetic result from the actual held request.
///
/// `xy` is ready for a consumer's exact local affine before absolute narrowing.
/// `working_resolution` is the transported native raw-lane spacing, not a
/// certified kernel error, map-domain admission, continuity fact or target
/// embedding guarantee.
pub(crate) struct ConditionedPosition<'map, 'request> {
    pub(crate) xy: [ExactRational; 2],
    pub(crate) working_resolution: [ExactRational; 2],
    /// Source ERP required rounding before this actual nonlinear execution.
    ///
    /// Raw spacing and its core cell do not bound this separate source effect.
    /// Consumers retain their existing source-narrowing/limited-quality status.
    pub(crate) narrowed_source: bool,
    /// Same-execution construction state, independently of sampling resolution.
    construction: Option<RawConstructionObservation<'map, 'request>>,
}

impl<'map, 'request> ConditionedPosition<'map, 'request> {
    /// Derive a cell only when the actual kernel and its complete affine suffix qualify.
    ///
    /// No cell leaves the ordinary conditioned position usable without granting
    /// construction freedom from coordinate spacing.
    pub(crate) fn construction_cell(
        &self,
    ) -> Result<Option<NativeConstructionCell<'map, 'request>>> {
        self.construction
            .as_ref()
            .map_or(Ok(None), RawConstructionObservation::cell)
    }
}

/// One actual record execution, with either conditioned or ordinary coordinates.
#[expect(
    clippy::large_enum_variant,
    reason = "boxing exact coordinates would allocate once per conditioned source sample"
)]
pub(crate) enum RawCoordinateSample<'map, 'request> {
    /// Raw native coordinates retained through complete affine finalization.
    Conditioned(ConditionedPosition<'map, 'request>),
    /// The same execution's ordinary output when no suffix was available.
    Native(Point),
}

impl<'request> SpaceCoordinateRequest<'request> {
    /// Execute a source record once and retain applicable raw affine finalization.
    ///
    /// Authentic source Z is retained in actual execution before metadata is
    /// inspected. Errors and selection-policy changes propagate unchanged.
    /// `None` means the input cannot use this raw capability and performs no
    /// coordinate execution. After execution, an unavailable raw suffix returns
    /// `Native` with that same observation for the caller's ordinary path.
    /// Constructed source XY is narrowed only for the actual native execution.
    /// The raw value still retains its complete affine finalization, while
    /// `narrowed_source` keeps that separate uncertainty visible to consumers.
    /// The enclosing request's final reader guard remains required.
    pub(crate) fn raw_conditioned_sample(
        &self,
        source_xy: &[ExactRational; 2],
        source_z: ZOrdinate,
    ) -> Result<Option<RawCoordinateSample<'_, 'request>>> {
        let nearest = [source_xy[0].round()?, source_xy[1].round()?];
        let source = Point::new_raw_axes(nearest[0], nearest[1], source_z, MOrdinate(None));
        if !self.can_observe_subdivision_source(source)? {
            return Ok(None);
        }
        let narrowed_source = source_xy
            .iter()
            .zip(nearest)
            .any(|(exact, value)| *exact != ExactRational::from_f64(value));
        // Physical angular aliases are resolved at the ordinary input boundary,
        // not by replacing or replaying a native prefix. The raw suffix belongs
        // to the actual resulting observation, independently of that spelling.
        let executed = self.source_coordinate_sheet().point(source)?;
        let observation = self.observe_sample(executed)?;
        let program = StageProgram::capture(self)?;
        let prepared = observation.phases(NativePhaseKind::PreparedInput);
        for phase in observation.phases(NativePhaseKind::KernelOutput) {
            let bounds = phase.coordinate.map(lane_bounds);
            let Some(affine) = program.raw_affine_suffix(&phase.mapping, bounds)? else {
                continue;
            };
            let input = phase
                .coordinate
                .map(|value| value.map(ExactRational::from_f64));
            let mut resolution = std::array::from_fn(|_| None);
            for (output, value) in resolution.iter_mut().zip(phase.coordinate) {
                *output = value.map(spacing).transpose()?;
            }
            let matching = prepared.iter().find(|input| {
                input.mapping.identity() == phase.mapping.identity()
                    && input.mapping.direction() == phase.mapping.direction()
                    && input.mapping.candidate() == phase.mapping.candidate()
            });
            let construction = program.construction_observation(
                phase.mapping,
                matching.map(|input| input.coordinate),
                phase.coordinate,
            );
            if let Some(value) = finish(
                &affine.relation,
                &input,
                &resolution,
                construction,
                narrowed_source,
            )? {
                return Ok(Some(RawCoordinateSample::Conditioned(value)));
            }
        }
        Ok(Some(RawCoordinateSample::Native(observation.mapped())))
    }
}

fn lane_bounds(value: Option<f64>) -> Interval {
    value.map_or_else(
        || Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY),
        Interval::exact,
    )
}

/// One adjacent finite native spacing, retaining subnormal and large exponents.
fn spacing(value: f64) -> Result<ExactRational> {
    let value_exact = ExactRational::from_f64(value);
    let mut spacing = ExactRational::zero();
    for neighbour in [value.next_down(), value.next_up()] {
        if !neighbour.is_finite() {
            continue;
        }
        let delta = if neighbour < value {
            value_exact.try_subtract(&ExactRational::from_f64(neighbour))?
        } else {
            ExactRational::from_f64(neighbour).try_subtract(&value_exact)?
        };
        if delta.try_cmp(&spacing)?.is_gt() {
            spacing = delta;
        }
    }
    Ok(spacing)
}

fn finish<'map, 'request>(
    affine: &ExactAffine,
    input: &[Option<ExactRational>; 4],
    resolution: &[Option<ExactRational>; 4],
    construction: Option<RawConstructionObservation<'map, 'request>>,
    narrowed_source: bool,
) -> Result<Option<ConditionedPosition<'map, 'request>>> {
    let [Some(x), Some(y)] = [
        affine.coordinate_exact(0, input.each_ref().map(Option::as_ref))?,
        affine.coordinate_exact(1, input.each_ref().map(Option::as_ref))?,
    ] else {
        return Ok(None);
    };
    let [Some(dx), Some(dy)] = [
        affine.resolution(0, resolution)?,
        affine.resolution(1, resolution)?,
    ] else {
        return Ok(None);
    };
    Ok(Some(ConditionedPosition {
        xy: [x, y],
        working_resolution: [dx, dy],
        narrowed_source,
        construction,
    }))
}

#[cfg(test)]
mod tests {
    use super::super::raw_construction::ObservedConstructionLanes;
    use super::*;
    use crate::crs::TransformOptions;
    use crate::crs::frame::Frame;
    use crate::crs::space_transform::SpaceCoordinateTransform;
    use crate::geometry::space::{GeometryModel, Space};

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
    fn raw_kernel_finalization_retains_the_local_value_behind_a_large_origin() {
        let source = Space::planar(Frame::Crs("+proj=longlat +R=1 +type=crs".into()));
        let target = Space::planar(Frame::Crs(
            "+proj=gnom +lat_0=0 +lon_0=0 +R=1 +x_0=1e20 +units=m +type=crs".into(),
        ));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        operation
            .with_request(|held| {
                let source = [ExactRational::from_f64(45.0), ExactRational::zero()];
                let ordinary = held.map_sample_xy(Point::new_raw_xy(45.0, 0.0))?;
                assert_eq!(
                    ordinary.x, 1e20,
                    "ordinary absolute narrowing loses the unit offset"
                );
                let Some(RawCoordinateSample::Conditioned(conditioned)) =
                    held.raw_conditioned_sample(&source, ZOrdinate(None))?
                else {
                    panic!("gnomonic's actual raw kernel has a complete affine finalization");
                };
                let local = conditioned.xy[0]
                    .try_subtract(&ExactRational::from_f64(1e20))?
                    .round()?;
                // The unit-sphere equatorial gnomonic abscissa is tan(45 degrees)=1.
                assert!((local - 1.0).abs() < 1e-12);
                assert!(conditioned.xy[1].is_zero());
                let Some(construction) = &conditioned.construction else {
                    panic!("the raw sample retains its uniquely matching prepared-input phase");
                };
                let ObservedConstructionLanes { prepared, raw } = construction.observed_lanes()?;
                assert!(
                    (prepared[0].expect("prepared native longitude") - std::f64::consts::FRAC_PI_4)
                        .abs()
                        < 1e-15,
                );
                assert_eq!(prepared[1], Some(0.0));
                assert!((raw[0].expect("actual raw Gnomonic abscissa") - 1.0).abs() < 1e-12,);
                assert_eq!(raw[1], Some(0.0));
                let core_cell = conditioned
                    .construction_cell()?
                    .expect("the repaired spherical native kernel has a qualified forward core");
                assert!(core_cell.contains(&conditioned.xy)?);
                assert!(
                    !core_cell.contains(&[
                        conditioned.xy[0].try_add(&ExactRational::from_f64(1e-8))?,
                        conditioned.xy[1].clone(),
                    ])?,
                    "a huge false origin cannot enlarge raw-core construction freedom"
                );
                let resolution = conditioned.working_resolution[0].round()?;
                assert!(resolution > 0.0 && resolution < 1e-12);

                assert!(!conditioned.narrowed_source);
                let inexact = [
                    ExactRational::one().try_quotient(&ExactRational::from_f64(3.0))?,
                    ExactRational::zero(),
                ];
                let Some(RawCoordinateSample::Conditioned(narrowed)) =
                    held.raw_conditioned_sample(&inexact, ZOrdinate(None))?
                else {
                    panic!("source narrowing does not discard available raw finalization");
                };
                assert!(narrowed.narrowed_source);
                let Some(observed) = &narrowed.construction else {
                    panic!("this same execution retains its prepared and raw native lanes");
                };
                let rounded_source = inexact[0].round()?;
                assert_ne!(inexact[0], ExactRational::from_f64(rounded_source));
                let ObservedConstructionLanes { prepared, raw } = observed.observed_lanes()?;
                let longitude = prepared[0].expect("actual prepared narrowed longitude");
                assert!((longitude - rounded_source.to_radians()).abs() < 2e-18);
                assert_eq!(prepared[1], Some(0.0));
                assert!(
                    (raw[0].expect("actual raw narrowed Gnomonic abscissa") - longitude.tan())
                        .abs()
                        < 1e-15
                );
                assert_eq!(raw[1], Some(0.0));
                assert!(
                    narrowed.xy[0]
                        .try_cmp(&ExactRational::from_f64(1e20))?
                        .is_gt(),
                    "the actual raw displacement survives behind the huge origin"
                );
                let invalid = [ExactRational::from_f64(180.0), ExactRational::zero()];
                let Err(error) = held.raw_conditioned_sample(&invalid, ZOrdinate(None)) else {
                    panic!("conditioning must preserve the actual horizon failure")
                };
                assert!(matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(
                        crate::geometry::GeometryErrorKind::ProjectionDomain(_)
                    )
                ));
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn an_unavailable_raw_suffix_retains_the_same_ordinary_observation() {
        let space = Space::planar(Frame::None);
        let operation =
            SpaceCoordinateTransform::new(&space, space.clone(), TransformOptions::default())
                .unwrap();
        operation
            .with_request(|held| {
                let source = [ExactRational::from_f64(3.0), ExactRational::from_f64(7.0)];
                let Some(RawCoordinateSample::Native(point)) =
                    held.raw_conditioned_sample(&source, ZOrdinate(Some(11.0)))?
                else {
                    panic!("the identity has no nonlinear raw kernel but retains its execution");
                };
                assert_eq!(point.x, 3.0);
                assert_eq!(point.y, 7.0);
                assert_eq!(point.z(), Some(11.0));
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
    fn physical_source_aliases_retain_raw_finalization_and_the_actual_executed_input() {
        let source = Space::new(
            Frame::Crs("+proj=longlat +R=1 +type=crs".into()),
            GeometryModel::Chart,
        )
        .unwrap();
        let target = Space::planar(Frame::Crs(
            "+proj=gnom +lat_0=0 +lon_0=180 +R=1 +x_0=1e20 +type=crs".into(),
        ));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        operation
            .with_request(|held| {
                let original = [190.0, 0.0].map(ExactRational::from_f64);
                let Some(RawCoordinateSample::Conditioned(position)) =
                    held.raw_conditioned_sample(&original, ZOrdinate(None))?
                else {
                    panic!("source-sheet normalization cannot erase available raw finalization");
                };
                assert!(
                    position.xy[0]
                        .try_cmp(&ExactRational::from_f64(1e20))?
                        .is_gt(),
                    "the same executed Gnomonic sample retains its local displacement",
                );
                let Some(observation) = &position.construction else {
                    panic!("the actual prepared/raw phase pair survives source aliasing");
                };
                let ObservedConstructionLanes { prepared, .. } = observation.observed_lanes()?;
                assert!((prepared[0].unwrap() - 10.0_f64.to_radians()).abs() < 1e-14);
                assert_eq!(prepared[1], Some(0.0));
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
    fn qualified_native_mercator_core_cells_keep_local_displacements_behind_false_origins() {
        let source = Space::planar(Frame::Crs("+proj=longlat +R=1 +type=crs".into()));
        let target = Space::planar(Frame::Crs("+proj=merc +R=1 +x_0=1e20 +type=crs".into()));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        operation
            .with_request(|held| {
                let source = [0.001, 70.0].map(ExactRational::from_f64);
                let Some(RawCoordinateSample::Conditioned(position)) =
                    held.raw_conditioned_sample(&source, ZOrdinate(None))?
                else {
                    panic!("native Mercator retains its actual complete raw finalizer");
                };
                let cell = position
                    .construction_cell()?
                    .expect("the native Mercator core model has a whole-cell affine suffix");
                assert!(cell.contains(&position.xy)?);
                let erased = [ExactRational::from_f64(1e20), position.xy[1].clone()];
                assert!(
                    !cell.contains(&erased)?,
                    "absolute-WORLD publication is not the native core construction convention",
                );
                Ok(())
            })
            .unwrap();
    }
}
