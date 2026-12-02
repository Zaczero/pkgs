//! Rational Cartesian comparison setup for the shared source-directed mapper.
//!
//! Source selection, admission and replacement stay with SourcePreparation.
//! This setup retains one actual coordinate capability; each position owns its
//! evaluation data. Native Chart and Spherical comparison keep Point preparation.

use super::sampling::SourceSiteSampler;
use super::source_preparation::SourcePreparation;
use super::{ConversionPrecision, RegionMapping, RegionSource, RegionSourceSeed, TopologyDomain};
use crate::crs::{ResolvedMetric, SpaceCoordinateRequest};
use crate::error::{Error, Result};
use crate::geometry::space_conversion::cartesian::WorldPosition;
use crate::geometry::space_conversion::sampling::PreparedCoordinateSampling;
use crate::geometry::space_conversion::world::WorldSampling;
use crate::geometry::{ExactRational, Point};

/// Source-bound Cartesian sampling retained for one comparison attempt.
pub(super) struct WorldPreparation<'pass, 'request> {
    /// Coordinate capability retained across this source image's live phases.
    sampling: PreparedCoordinateSampling<'pass, 'request>,
}

impl<'pass, 'request> SourcePreparation<'pass, 'request> for WorldPreparation<'pass, 'request> {
    type Position = WorldPosition;
    type Mapping<'setup>
        = WorldRegionMapping<'setup, 'request>
    where
        Self: 'setup;

    fn new<C: RegionSource>(
        seed: &RegionSourceSeed<'pass, 'request, C>,
        _precision: &'pass ConversionPrecision,
    ) -> Result<Self> {
        debug_assert!(matches!(
            seed.coordinates.target_domain(),
            TopologyDomain::Cartesian
        ));
        let bounds = if matches!(seed.coordinates.source_domain(), TopologyDomain::Cartesian) {
            super::cartesian_source_bounds(&seed.complex)?
        } else {
            None
        };
        Ok(Self {
            sampling: PreparedCoordinateSampling::new(seed.coordinates, bounds)?,
        })
    }

    fn geometry(&self) -> WorldRegionMapping<'_, 'request> {
        WorldRegionMapping {
            sampling: self.sampling.world(),
        }
    }
}

/// One actual request's Cartesian world observations and source positioning.
#[derive(Clone, Copy)]
pub(super) struct WorldRegionMapping<'map, 'request> {
    /// World-framed borrowing view of that same prepared coordinate capability.
    sampling: WorldSampling<'map, 'request>,
}

impl<'map, 'request> WorldRegionMapping<'map, 'request> {
    /// The same actual request, without another context or native execution.
    pub(super) const fn coordinate_request(self) -> &'map SpaceCoordinateRequest<'request> {
        self.sampling.coordinate_request()
    }

    /// Complete affine range in actual world units, otherwise honest absence.
    pub(super) fn exact_box_image(
        self,
        lower: &[ExactRational; 2],
        upper: &[ExactRational; 2],
    ) -> Result<Option<([ExactRational; 2], [ExactRational; 2])>> {
        self.sampling.exact_box_image(lower, upper)
    }
}

impl RegionMapping for WorldRegionMapping<'_, '_> {
    type Error = Error;
    type Position = WorldPosition;

    fn has_no_grid_stages(self) -> Result<bool> {
        let proof = self.coordinate_request().no_grid_stages()?;
        if let Some(proof) = proof {
            proof.check()?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn target_domain(self) -> TopologyDomain {
        TopologyDomain::Cartesian
    }

    fn map_sample_xy(self, point: Point) -> Result<WorldPosition> {
        self.sampling.sample_geometry_position(&[
            ExactRational::from_f64(point.x),
            ExactRational::from_f64(point.y),
        ])
    }

    fn map_exact_xy(self, point: &[ExactRational; 2]) -> Result<WorldPosition> {
        self.sampling.sample_geometry_position(point)
    }

    fn preserves_exact_source(self) -> bool {
        true
    }

    fn exact_source_box_image(
        self,
        lower: &[ExactRational; 2],
        upper: &[ExactRational; 2],
    ) -> Result<Option<([ExactRational; 2], [ExactRational; 2])>> {
        self.exact_box_image(lower, upper)
    }

    fn positioning_error_squared(
        self,
        point: &WorldPosition,
        _sampler: &impl SourceSiteSampler,
        lower: &[ExactRational; 2],
        upper: &[ExactRational; 2],
        precision: &ConversionPrecision,
    ) -> Result<Option<ExactRational>> {
        let ConversionPrecision::Metric {
            metric: ResolvedMetric::Planar { to_metre },
            ..
        } = precision
        else {
            return Ok(None);
        };
        let Some((lower, upper)) = self.exact_box_image(lower, upper)? else {
            return Ok(None);
        };
        let scale = ExactRational::from_f64(to_metre.get());
        super::super::positioning::box_error_squared(point.world_coordinates(), &lower, &upper)?
            .try_product(&scale.try_product(&scale)?)
            .map(Some)
    }

    fn grid_subdivision(self, source: [Point; 2]) -> Result<crate::crs::GridSubdivision> {
        self.coordinate_request().grid_subdivision(source)
    }

    fn is_raw_web_mercator_forward(self) -> bool {
        self.coordinate_request().is_raw_web_mercator_forward()
    }

    fn publishes_records(self) -> bool {
        true
    }
}
