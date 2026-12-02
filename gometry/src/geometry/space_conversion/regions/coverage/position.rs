//! Position-typed comparison images bound to their actual sampling preparation.
//!
//! Native angular images retain Point. Cartesian images retain WorldPosition;
//! both use the same source-admission/refinement lifecycle and carry its setup
//! until the enclosing actual request finishes.

use super::super::coordinates::RegionPosition;
use super::super::intervals::SourceIntervalQuery;
use super::super::source_preparation::{NativePreparation, SourcePreparation};
use super::super::world::WorldPreparation;
use super::super::{
    GeodesicMetric, PreparedRegion, RegionAccounts, RegionMapping as _, RegionProposal,
    SelectedRegionSource, SourceArcContext,
};
use crate::crs::SpaceCoordinateRequest;
use crate::error::Result;
use crate::geometry::embedding_completion::mapped::ChordFraction;
use crate::geometry::segments::projection::project_rational_segment;
use crate::geometry::space_conversion::cartesian::WorldPosition;
use crate::geometry::space_conversion::{ConversionPrecision, RequestedImage};
use crate::geometry::{Bounds, ExactRational, Point};

/// The representation and sampling setup selected for one comparison domain.
pub(super) trait ProjectionPosition: RegionPosition<Hint: Clone> {
    type Preparation<'pass, 'request>: SourcePreparation<'pass, 'request, Position = Self>
    where
        'request: 'pass;

    /// Actual coordinates in the comparison's native world frame.
    fn rational_coordinates(&self) -> [ExactRational; 2];

    /// Finite nomination witness, never substituted for rational geometry.
    fn native_hint(&self) -> Option<Point>;

    /// This actual sample retained complete affine lineage without a kernel.
    fn complete_affine(&self) -> bool;

    /// Preserve the actual observed position/evaluation in native input scratch.
    fn observed_geometry(points: [Self; 2]) -> super::projection::NativeInputGeometry;

    /// A geometric feedback seed, independently of original-field qualification.
    fn feedback_hint(
        ends: &[[ExactRational; 2]; 2],
        near: &[ExactRational; 2],
    ) -> Result<Self::Hint>;

    /// Locate only on this named source sampler in its actual representation.
    fn locate_source<C: super::super::RegionSource>(
        plan: &super::super::RegionPlan<C, RegionProposal, Self>,
        image: &ProjectionImage<'_, '_, Self>,
        coordinates: &SpaceCoordinateRequest<'_>,
        chord: &super::projection::ComparisonChord,
        near: &[ExactRational; 2],
    ) -> Result<super::projection::SourceLocationAttempt>;

    /// Check the complete Cartesian construction table in this SAME image.
    fn check_construction<'pass, 'request, A: RegionAccounts>(
        image: ProjectionImage<'pass, 'request, Self>,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
        precision: &ConversionPrecision,
        budget: &mut A,
        coordinates: std::collections::BTreeMap<usize, [ExactRational; 2]>,
    ) -> Result<(
        ProjectionImage<'pass, 'request, Self>,
        super::super::construction::ConstructionCheck,
    )>;
}

impl ProjectionPosition for Point {
    type Preparation<'pass, 'request>
        = NativePreparation<'pass, 'request>
    where
        'request: 'pass;

    fn rational_coordinates(&self) -> [ExactRational; 2] {
        [
            ExactRational::from_f64(self.x),
            ExactRational::from_f64(self.y),
        ]
    }

    fn native_hint(&self) -> Option<Point> {
        Some(*self)
    }

    fn complete_affine(&self) -> bool {
        false
    }

    fn observed_geometry(points: [Self; 2]) -> super::projection::NativeInputGeometry {
        super::projection::NativeInputGeometry::Observed(points)
    }

    fn feedback_hint(
        _ends: &[[ExactRational; 2]; 2],
        near: &[ExactRational; 2],
    ) -> Result<Self::Hint> {
        Ok(Self::new_raw_xy(near[0].round()?, near[1].round()?))
    }

    fn locate_source<C: super::super::RegionSource>(
        plan: &super::super::RegionPlan<C, RegionProposal, Self>,
        _image: &ProjectionImage<'_, '_, Self>,
        coordinates: &SpaceCoordinateRequest<'_>,
        chord: &super::projection::ComparisonChord,
        near: &[ExactRational; 2],
    ) -> Result<super::projection::SourceLocationAttempt> {
        super::projection::locate_native(plan, coordinates, chord, near)
    }

    fn check_construction<'pass, 'request, A: RegionAccounts>(
        image: ProjectionImage<'pass, 'request, Self>,
        _context: &SourceArcContext<'_, '_, GeodesicMetric>,
        _precision: &ConversionPrecision,
        _budget: &mut A,
        coordinates: std::collections::BTreeMap<usize, [ExactRational; 2]>,
    ) -> Result<(
        ProjectionImage<'pass, 'request, Self>,
        super::super::construction::ConstructionCheck,
    )> {
        debug_assert!(
            coordinates.is_empty(),
            "native Point proposals issue no Cartesian cell assignments"
        );
        Ok((
            image,
            super::super::construction::ConstructionCheck::Admitted(
                super::super::construction::CheckedConstruction::unchanged_points(),
            ),
        ))
    }
}

impl ProjectionPosition for WorldPosition {
    type Preparation<'pass, 'request>
        = WorldPreparation<'pass, 'request>
    where
        'request: 'pass;

    fn rational_coordinates(&self) -> [ExactRational; 2] {
        self.world_coordinates().clone()
    }

    fn native_hint(&self) -> Option<Point> {
        let xy = self.world_coordinates();
        Some(Point::new_raw_xy(xy[0].round().ok()?, xy[1].round().ok()?))
    }

    fn complete_affine(&self) -> bool {
        self.has_complete_affine_geometry()
    }

    fn observed_geometry(points: [Self; 2]) -> super::projection::NativeInputGeometry {
        super::projection::NativeInputGeometry::RationalObserved(points)
    }

    fn feedback_hint(
        ends: &[[ExactRational; 2]; 2],
        near: &[ExactRational; 2],
    ) -> Result<Self::Hint> {
        Ok(ChordFraction {
            parameter: project_rational_segment(ends, near)?,
        })
    }

    fn locate_source<C: super::super::RegionSource>(
        plan: &super::super::RegionPlan<C, RegionProposal, Self>,
        image: &ProjectionImage<'_, '_, Self>,
        coordinates: &SpaceCoordinateRequest<'_>,
        chord: &super::projection::ComparisonChord,
        near: &[ExactRational; 2],
    ) -> Result<super::projection::SourceLocationAttempt> {
        super::projection::locate_cartesian(plan, image, coordinates, chord, near)
    }

    fn check_construction<'pass, 'request, A: RegionAccounts>(
        image: ProjectionImage<'pass, 'request, Self>,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
        precision: &ConversionPrecision,
        budget: &mut A,
        coordinates: std::collections::BTreeMap<usize, [ExactRational; 2]>,
    ) -> Result<(
        ProjectionImage<'pass, 'request, Self>,
        super::super::construction::ConstructionCheck,
    )> {
        image.check_construction(context, precision, budget, coordinates)
    }
}

impl<Position: ProjectionPosition> std::ops::Deref for ProjectionImage<'_, '_, Position> {
    type Target = PreparedRegion<RegionProposal, Position>;

    fn deref(&self) -> &Self::Target {
        &self.region
    }
}

/// A current source proposal together with its one actual coordinate setup.
///
/// The request-scoped setup cannot escape the held callback. Source replacement
/// creates a fresh pair; ordinary source refinement retains this same preparation
/// and its existing per-position evaluation data.
pub(super) struct ProjectionImage<'pass, 'request: 'pass, Position: ProjectionPosition = Point> {
    pub(super) region: PreparedRegion<RegionProposal, Position>,
    pub(super) preparation: Position::Preparation<'pass, 'request>,
}

impl ProjectionImage<'_, '_, WorldPosition> {
    /// Validate one whole construction table against the original foreign image.
    pub(super) fn check_construction(
        self,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
        precision: &ConversionPrecision,
        budget: &mut impl RegionAccounts,
        coordinates: std::collections::BTreeMap<usize, [ExactRational; 2]>,
    ) -> Result<(Self, super::super::construction::ConstructionCheck)> {
        let (region, check) = self.region.check_construction(
            self.preparation.geometry(),
            context,
            precision,
            budget,
            coordinates,
        )?;
        Ok((
            Self {
                region,
                preparation: self.preparation,
            },
            check,
        ))
    }
}

impl<'pass, 'request, Position: ProjectionPosition> ProjectionImage<'pass, 'request, Position> {
    /// Pending source intents in this actual image, for failed pair diagnostics.
    #[cfg(test)]
    pub(super) fn pending_originals(
        &self,
    ) -> &[super::super::source_location::OriginalGeometryLocation] {
        match &self.region {
            PreparedRegion::Sites(_) => &[],
            PreparedRegion::Planar(plan) => {
                plan.assignment.image.original_intents.pending_addresses()
            },
            PreparedRegion::PlanarView(plan) => {
                plan.assignment.image.original_intents.pending_addresses()
            },
            PreparedRegion::PlanarWindow(plan) => {
                plan.assignment.image.original_intents.pending_addresses()
            },
            PreparedRegion::ChartWindow(plan) => {
                plan.assignment.image.original_intents.pending_addresses()
            },
            PreparedRegion::SphericalWindow(plan) => {
                plan.assignment.image.original_intents.pending_addresses()
            },
            PreparedRegion::PlanarQuotient(plan) => {
                plan.assignment.image.original_intents.pending_addresses()
            },
            PreparedRegion::Chart(plan) => {
                plan.assignment.image.original_intents.pending_addresses()
            },
            PreparedRegion::ChartCut(plan) => {
                plan.assignment.image.original_intents.pending_addresses()
            },
            PreparedRegion::Spherical(plan) => {
                plan.assignment.image.original_intents.pending_addresses()
            },
            PreparedRegion::SphericalAtlas(plan) => {
                plan.assignment.image.original_intents.pending_addresses()
            },
        }
    }
    /// Observe a canonical current-use parameter on this SAME preparation.
    ///
    /// The first representative executes once; all other authentic leaves are
    /// retained only by Cartesian construction consumers. Source metadata and
    /// coordinate execution stay with their existing respective owners.
    pub(super) fn sample_parameter<C: super::super::RegionSource>(
        &self,
        source: &C,
        span: usize,
        sampling: super::super::SpanSampling,
        parameter: &super::super::source_location::SourceSampleParameter,
    ) -> Result<Position> {
        use super::super::sampling::SourceSiteSampler as _;
        let sampler = source.parameter_sampler(span, sampling, parameter);
        let first = self.sample_exact(&sampler.sample_exact_xy()?)?;
        super::super::geometry_uses::collect(&sampler, first, |leaf| {
            self.sample_exact(&leaf.sample_exact_xy()?)
        })
    }

    /// Materialize chosen originals before a joint construction moves their ports.
    ///
    /// The sampling setup and actual request are retained. Pending placement or
    /// construction remains explicit; no comparison-derived point becomes an
    /// original source or an original-field parameter.
    pub(super) fn insert_original_geometry(
        self,
        original: &crate::geometry::OriginalSource,
        addresses: &[super::super::source_location::OriginalGeometryLocation],
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
        precision: &ConversionPrecision,
        budget: &mut impl RegionAccounts,
    ) -> Result<(Self, super::super::source_location::SourceCutAdmission)> {
        let (region, admission) = self.region.insert_original_geometry(
            self.preparation.geometry(),
            context,
            precision,
            budget,
            original,
            addresses,
        )?;
        Ok((
            Self {
                region,
                preparation: self.preparation,
            },
            admission,
        ))
    }

    /// Consume one source selection through the shared admission/replacement loop.
    pub(super) fn prepare(
        selected: SelectedRegionSource<'pass, 'request>,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
        precision: &'pass ConversionPrecision,
        requested: &'pass RequestedImage,
        budget: &mut impl RegionAccounts,
    ) -> Result<Self> {
        let (region, preparation) = selected
            .prepare_with::<Position::Preparation<'pass, 'request>>(
                context, precision, requested, budget,
            )?;
        Ok(Self {
            region,
            preparation,
        })
    }

    /// Lend the mapping from this same source preparation, without another executor.
    pub(super) fn geometry(
        &self,
    ) -> <Position::Preparation<'pass, 'request> as SourcePreparation<'pass, 'request>>::Mapping<'_>
    {
        self.preparation.geometry()
    }

    /// Execute a new original-source probe, retaining the chosen representation.
    pub(super) fn sample_exact(&self, source: &[ExactRational; 2]) -> Result<Position> {
        self.geometry().map_exact_xy(source)
    }

    /// Complete range qualified for this image, never an inferred native floor.
    ///
    /// An actual ordinary-sheet geographic identity carries a complete source
    /// box directly. Other native Point images use their native-output provider;
    /// rational images use their SAME prepared exact box relation. Missing
    /// capabilities remain unknown even after finite samples.
    pub(super) fn interval_box(
        &self,
        query: &SourceIntervalQuery<'_, Position>,
        coordinates: &SpaceCoordinateRequest<'_>,
    ) -> Result<Option<Bounds>> {
        if coordinates.is_coordinate_identity() {
            let frame = match (coordinates.source_domain(), coordinates.target_domain()) {
                (
                    _,
                    crate::geometry::TopologyDomain::Chart(frame)
                    | crate::geometry::TopologyDomain::Spherical(frame),
                )
                | (
                    crate::geometry::TopologyDomain::Chart(frame),
                    crate::geometry::TopologyDomain::Cartesian,
                ) => Some(frame),
                _ => None,
            };
            if let Some(frame) = frame
                && let Some(bounds) = query.source_coordinate_cover()?
                && frame.bounds_certify_ordinary_support(bounds)
            {
                // The actual identity keeps these source coordinates on the
                // same ordinary sheet. Seam and pole aliases stay unresolved.
                return Ok(Some(bounds));
            }
        }
        if Position::NATIVE_WORLD_BOUNDS {
            return Ok(query.coordinate_image(coordinates)?.map(|image| {
                let [x, y] = &image.coordinate_box().image;
                Bounds::new_raw(x.lower(), y.lower(), x.upper(), y.upper())
            }));
        }
        let Some(source) = query.source_coordinate_cover()? else {
            return Ok(None);
        };
        let lower = [source.minx(), source.miny()].map(ExactRational::from_f64);
        let upper = [source.maxx(), source.maxy()].map(ExactRational::from_f64);
        let Some((lower, upper)) = self.geometry().exact_source_box_image(&lower, &upper)? else {
            return Ok(None);
        };
        let lower = [lower[0].outward_bounds()?.0, lower[1].outward_bounds()?.0];
        let upper = [upper[0].outward_bounds()?.1, upper[1].outward_bounds()?.1];
        if lower
            .into_iter()
            .chain(upper)
            .any(|value| !value.is_finite())
        {
            return Ok(None);
        }
        Ok(Some(Bounds::new_raw(
            lower[0], lower[1], upper[0], upper[1],
        )))
    }
}
