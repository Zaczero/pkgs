//! Once-observed coordinate sampling shared by Cartesian world and tile images.
//!
//! One prepared relation borrows the actual held request. Available whole-affine
//! or raw-finalization coordinates survive before frame conversion; unavailable
//! conditioning retains the same native outcome without executing fallback twice.

use super::cartesian::{
    CartesianConstructionCell, CartesianEvaluation, CartesianFrame, CartesianPosition,
};
use crate::crs::{FixedCoordinateAffine, RawCoordinateSample, SpaceCoordinateRequest};
use crate::error::Result;
use crate::geometry::{Bounds, ExactRational, MOrdinate, Point, TopologyDomain, ZOrdinate};

/// One prepared whole-operation relation, or the ordinary native route.
pub(super) enum PreparedCoordinateSampling<'map, 'request> {
    Native(&'map SpaceCoordinateRequest<'request>),
    Affine(Box<FixedCoordinateAffine<'map, 'request>>),
}

impl<'map, 'request> PreparedCoordinateSampling<'map, 'request> {
    /// Prepare once against a complete actual-source applicability box.
    pub(super) fn new(
        coordinates: &'map SpaceCoordinateRequest<'request>,
        bounds: Option<Bounds>,
    ) -> Result<Self> {
        if coordinates.is_coordinate_identity() {
            return Ok(Self::Native(coordinates));
        }
        Ok(bounds
            .map(|bounds| coordinates.fixed_affine_coordinates(bounds))
            .transpose()?
            .flatten()
            .map_or(Self::Native(coordinates), |affine| {
                Self::Affine(Box::new(affine))
            }))
    }

    /// Prepare optional Chart conditioning after inspecting the actual render map.
    /// The source extent is computed only for a fixed affine candidate.
    pub(super) fn for_chart_tile(
        coordinates: &'map SpaceCoordinateRequest<'request>,
        source: impl FnOnce() -> Result<Option<Bounds>>,
    ) -> Result<Self> {
        Ok(coordinates
            .chart_to_cartesian_affine(source)?
            .map_or(Self::Native(coordinates), |affine| {
                Self::Affine(Box::new(affine))
            }))
    }

    /// Borrow this same prepared operation without cloning its exact matrix.
    pub(super) fn view(&self) -> CoordinateSampling<'_, 'request> {
        match self {
            Self::Native(coordinates) => CoordinateSampling::Native(coordinates),
            Self::Affine(affine) => CoordinateSampling::Affine(affine.as_ref()),
        }
    }
}

/// Borrowed geometry and record execution bound to one actual request owner.
#[derive(Clone, Copy)]
pub(super) enum CoordinateSampling<'map, 'request> {
    Native(&'map SpaceCoordinateRequest<'request>),
    Affine(&'map FixedCoordinateAffine<'map, 'request>),
}

/// One actual execution and its available target-native coordinate lineage.
#[expect(
    clippy::large_enum_variant,
    reason = "the sampler immediately consumes this one execution to build its named frame; boxing Raw would allocate on every such sample"
)]
pub(super) enum CoordinateSample {
    Affine([ExactRational; 2]),
    Raw {
        xy: [ExactRational; 2],
        spacing: [ExactRational; 2],
        /// Independent source rounding, not raw-core construction freedom.
        narrowed_source: bool,
        construction: Option<std::sync::Arc<CartesianConstructionCell>>,
    },
    Native {
        point: Point,
        narrowed_source: bool,
    },
}

impl CoordinateSample {
    /// Apply one declared frame to coordinates and native working spacing.
    ///
    /// Frame conversion performs no coordinate execution. Spacing remains an
    /// observation's working quantum, not a nonlinear kernel-error certificate.
    pub(super) fn in_frame<Frame: CartesianFrame>(
        self,
        mut coordinates: impl FnMut([ExactRational; 2]) -> Result<[ExactRational; 2]>,
        spacing: impl FnOnce([ExactRational; 2]) -> Result<[ExactRational; 2]>,
    ) -> Result<CartesianPosition<Frame>> {
        let (xy, evaluation) = match self {
            Self::Affine(xy) => (xy, CartesianEvaluation::Affine),
            Self::Raw {
                xy,
                spacing: native,
                narrowed_source,
                mut construction,
            } => {
                if let Some(cell) = &mut construction {
                    std::sync::Arc::make_mut(cell).transform(&mut coordinates)?;
                }
                (xy, CartesianEvaluation::Native {
                    spacing: spacing(native)?,
                    narrowed_source,
                    construction,
                })
            },
            Self::Native {
                point,
                narrowed_source,
            } => (
                [
                    ExactRational::from_f64(point.x),
                    ExactRational::from_f64(point.y),
                ],
                CartesianEvaluation::Native {
                    spacing: spacing(native_spacing(point)?)?,
                    narrowed_source,
                    construction: None,
                },
            ),
        };
        Ok(CartesianPosition::new(coordinates(xy)?, evaluation))
    }
}

/// The observed native grid quantum without an overflowing outward neighbor.
fn native_spacing(point: Point) -> Result<[ExactRational; 2]> {
    let [x, y] = [point.x, point.y].map(|value| {
        let nearest = ExactRational::from_f64(value);
        if value >= 0.0 {
            nearest.try_subtract(&ExactRational::from_f64(value.next_down()))
        } else {
            ExactRational::from_f64(value.next_up()).try_subtract(&nearest)
        }
    });
    Ok([x?, y?])
}

impl<'map, 'request> CoordinateSampling<'map, 'request> {
    /// The same executor which owns final independent original-Z execution.
    pub(super) const fn coordinate_request(self) -> &'map SpaceCoordinateRequest<'request> {
        match self {
            Self::Native(coordinates) => coordinates,
            Self::Affine(affine) => affine.coordinate_request(),
        }
    }

    /// Literal identity transports exact XY without identifying angular aliases.
    ///
    /// This is coordinate positioning only; physical source-bank admission and
    /// original record/height execution retain their independent owners.
    fn literal_identity(self) -> bool {
        self.coordinate_request().is_literal_cartesian_identity()
    }

    /// Observe admitted geometry without inventing an original physical Z.
    ///
    /// Identity XY uses the actual geometry backend; original record admission
    /// stays strict. Nonidentity height-dependent continua remain inadmissible.
    pub(super) fn sample_geometry_coordinate(
        self,
        source: &[ExactRational; 2],
    ) -> Result<CoordinateSample> {
        let request = self.coordinate_request();
        if !request.is_coordinate_identity()
            && !matches!(request.source_domain(), TopologyDomain::Chart(_))
        {
            return self.sample_coordinate(source, ZOrdinate(None));
        }
        if let Self::Affine(affine) = self
            && let Some(point) = affine.sample_geometry_exact(source)?
        {
            return Ok(CoordinateSample::Affine(point));
        }
        if !request.is_coordinate_identity() {
            return self.sample_native_coordinate(source, ZOrdinate(None));
        }
        let input = Point::new_raw_xy(source[0].round()?, source[1].round()?);
        let target = request.map_sample_xy(input)?;
        if self.literal_identity() {
            return Ok(CoordinateSample::Affine(source.clone()));
        }
        Ok(CoordinateSample::Native {
            point: target,
            narrowed_source: source
                .iter()
                .zip([input.x, input.y])
                .any(|(exact, observed)| *exact != ExactRational::from_f64(observed)),
        })
    }

    /// Actual target-native XY after one original record execution.
    pub(super) fn sample_exact(
        self,
        source: &[ExactRational; 2],
        z: ZOrdinate,
    ) -> Result<[ExactRational; 2]> {
        Ok(match self.sample_coordinate(source, z)? {
            CoordinateSample::Affine(xy) | CoordinateSample::Raw { xy, .. } => xy,
            CoordinateSample::Native { point, .. } => [
                ExactRational::from_f64(point.x),
                ExactRational::from_f64(point.y),
            ],
        })
    }

    /// Execute once, preserving available complete affine or raw finalization.
    pub(super) fn sample_coordinate(
        self,
        source: &[ExactRational; 2],
        z: ZOrdinate,
    ) -> Result<CoordinateSample> {
        if let Self::Affine(affine) = self
            && let Some(target) = affine.sample_exact(source, z)?
        {
            return Ok(CoordinateSample::Affine(target));
        }
        self.sample_native_coordinate(source, z)
    }

    fn sample_native_coordinate(
        self,
        source: &[ExactRational; 2],
        z: ZOrdinate,
    ) -> Result<CoordinateSample> {
        let request = self.coordinate_request();
        let input = Point::new_raw_axes(source[0].round()?, source[1].round()?, z, MOrdinate(None));
        let target = if request.is_coordinate_identity() {
            request.map_sample_record(input)?
        } else {
            match request.raw_conditioned_sample(source, z)? {
                Some(RawCoordinateSample::Conditioned(position)) => {
                    let construction = match position.construction_cell()? {
                        Some(cell) => Some(std::sync::Arc::new(
                            CartesianConstructionCell::from_admitted(cell.vertices()?.clone()),
                        )),
                        None => None,
                    };
                    return Ok(CoordinateSample::Raw {
                        xy: position.xy,
                        spacing: position.working_resolution,
                        narrowed_source: position.narrowed_source,
                        construction,
                    });
                },
                Some(RawCoordinateSample::Native(target)) => target,
                None => request.map_sample_record(input)?,
            }
        };
        if self.literal_identity() {
            Ok(CoordinateSample::Affine(source.clone()))
        } else {
            let narrowed_source = source
                .iter()
                .zip([input.x, input.y])
                .any(|(exact, observed)| *exact != ExactRational::from_f64(observed));
            if let Some([low, high]) = request.raw_web_mercator_longitude_cell(input, target)? {
                let y = ExactRational::from_f64(target.y);
                let cell = CartesianConstructionCell::from_admitted([
                    [low.clone(), y.clone()],
                    [high.clone(), y.clone()],
                    [high, y.clone()],
                    [low, y.clone()],
                ]);
                return Ok(CoordinateSample::Raw {
                    xy: [ExactRational::from_f64(target.x), y],
                    spacing: native_spacing(target)?,
                    narrowed_source,
                    construction: Some(std::sync::Arc::new(cell)),
                });
            }
            Ok(CoordinateSample::Native {
                point: target,
                narrowed_source,
            })
        }
    }

    /// Exact complete affine image of an ordered source box, when available.
    ///
    /// Native-f64 ranges do not enclose recovered rational raw finalization.
    /// Missing capability stays unknown and supplies no domain or field credit.
    pub(super) fn exact_box_image(
        self,
        lower: &[ExactRational; 2],
        upper: &[ExactRational; 2],
    ) -> Result<Option<([ExactRational; 2], [ExactRational; 2])>> {
        match self {
            Self::Native(request)
                if self.literal_identity()
                    && !matches!(request.source_domain(), TopologyDomain::Chart(_)) =>
            {
                Ok(Some((lower.clone(), upper.clone())))
            },
            Self::Affine(affine) => affine.image_xy_box_exact(lower, upper),
            Self::Native(_) => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::TransformOptions;
    use crate::geometry::TileGrid;
    use crate::geometry::space_conversion::cartesian::{
        CartesianConstructionConstraint, TileFrame,
    };

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ")]
    fn raw_source_narrowing_survives_the_actual_world_position_and_quality() {
        use crate::crs::SpaceCoordinateTransform;
        use crate::crs::frame::Frame;
        use crate::geometry::space::Space;
        use crate::geometry::space_conversion::cartesian::{CartesianSamplingQuality, WorldFrame};

        let source = Space::planar(Frame::Crs("+proj=longlat +R=1 +type=crs".into()));
        let target = Space::planar(Frame::Crs(
            "+proj=gnom +R=1 +lat_0=0 +lon_0=0 +x_0=1e20 +type=crs".into(),
        ));
        let operation =
            SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
        operation
            .with_request(|held| {
                let original = [
                    ExactRational::one().try_quotient(&ExactRational::from_f64(3.0))?,
                    ExactRational::zero(),
                ];
                let sample = CoordinateSampling::Native(held)
                    .sample_coordinate(&original, ZOrdinate(None))?;
                assert!(matches!(&sample, CoordinateSample::Raw {
                    narrowed_source: true,
                    ..
                }));
                let point = sample.in_frame::<WorldFrame>(Ok, Ok)?;
                assert!(point.source_was_narrowed());
                assert!(
                    point.cartesian_coordinates()[0]
                        .try_cmp(&ExactRational::from_f64(1e20))?
                        .is_gt()
                );
                let mut quality = CartesianSamplingQuality::default();
                quality.observe(&point, 1e-15)?;
                assert!(
                    quality.narrowed_source,
                    "raw spacing cannot clear original-source narrowing"
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn exact_tile_affine_transports_the_correlated_cell_with_its_observation() {
        let vertices = [[0.0, 0.0], [2.0, 0.0], [4.0, 2.0], [2.0, 2.0]]
            .map(|point| point.map(ExactRational::from_f64));
        let original =
            std::sync::Arc::new(CartesianConstructionCell::from_admitted(vertices.clone()));
        let sample = CoordinateSample::Raw {
            xy: [2.0, 1.0].map(ExactRational::from_f64),
            spacing: [ExactRational::zero(), ExactRational::zero()],
            narrowed_source: false,
            construction: Some(std::sync::Arc::clone(&original)),
        };
        let grid = TileGrid::custom([0.0, 0.0, 4.0, 4.0], 4).unwrap();
        let point = sample
            .in_frame::<TileFrame>(|[x, y]| grid.position_exact(&x, &y), Ok)
            .unwrap();
        assert_eq!(
            point.cartesian_coordinates(),
            &[2.0, 3.0].map(ExactRational::from_f64)
        );
        let CartesianConstructionConstraint::Cell(cell) =
            point.construction_constraints().next().unwrap()
        else {
            panic!("admitted construction geometry survives the actual frame affine");
        };
        assert_eq!(
            cell.vertices(),
            &[[0.0, 4.0], [2.0, 4.0], [4.0, 2.0], [2.0, 2.0]]
                .map(|point| point.map(ExactRational::from_f64)),
        );
        assert_eq!(
            original.vertices(),
            &vertices,
            "another observation's frame stays unchanged"
        );
    }
}
