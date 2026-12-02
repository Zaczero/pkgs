//! Same-held finite source restrictions for undivided coverage backgrounds.
//!
//! A clipping rectangle nominates work, never target Full membership. The
//! existing source selector must produce a bounded native closure before the
//! common point, incidence, host, interface and field pipeline resumes.

use std::ops::ControlFlow;

use super::{
    JointSourceSampling, JointTileAttempt, PendingBackground, PendingJointTileStages,
    RequiredAdmission, TileGroup, select_region_source,
};
use crate::crs::{GeodesicMetric, SpaceCoordinateRequest};
use crate::error::Result;
use crate::geometry::space_conversion::regions::SourceView;
use crate::geometry::space_conversion::{ConversionPrecision, RequestedImage};
use crate::geometry::{ExactRational, OriginalSource, SourceArcContext, TopologyDomain};

/// One finite work nomination borrowing the actual invocation and tile objective.
///
/// Consumption permits one source-preparation attempt. It does not grant geometry
/// progress, field eligibility or a new operation-selection scope.
pub(super) struct BackgroundPreparation<'pass> {
    precision: &'pass ConversionPrecision,
    work: &'pass RequestedImage,
}

impl<'pass> BackgroundPreparation<'pass> {
    /// Bind finite work to this invocation's tile precision, not a new request.
    pub(super) const fn new(
        precision: &'pass ConversionPrecision,
        work: &'pass RequestedImage,
    ) -> Self {
        Self { precision, work }
    }

    /// Ordinary identity input admits a finite patch without a global chart claim.
    fn ordinary(&self, coordinates: &SpaceCoordinateRequest<'_>) -> bool {
        if !coordinates.is_coordinate_identity() {
            return false;
        }
        let RequestedImage::Bounded(windows) = self.work else {
            return false;
        };
        !windows.is_empty()
            && windows
                .iter()
                .all(|&bounds| match coordinates.source_domain() {
                    TopologyDomain::Cartesian => true,
                    TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => {
                        frame.bounds_certify_ordinary_support(bounds)
                    },
                })
    }
}

impl<'source, 'pass, 'request, 'budget, 'directory>
    PendingBackground<'source, 'pass, 'request, 'budget, 'directory>
{
    /// Restrict actual Full sources, or retain this exact checked drawing.
    pub(super) fn continue_background(
        self,
        buffer: &ExactRational,
        clip: bool,
        track_collapse: bool,
    ) -> Result<ControlFlow<Self, JointTileAttempt<'source, 'pass, 'request, 'budget, 'directory>>>
    {
        let Some(preparation) = self.drawing.source.stages.background.as_ref() else {
            return Ok(ControlFlow::Break(self));
        };
        let incumbent = self.drawing.source.stages.group(self.group);
        let group = incumbent.group;
        let coordinates = incumbent.request;
        if !clip
            || !group.geometry.has_full_row()
            || !preparation.ordinary(coordinates)
            || !unchanged_recordless(incumbent)
        {
            return Ok(ControlFlow::Break(self));
        }
        let stations = incumbent.original_samples()?;
        if !stations.unresolved_roots.is_empty() || !stations.unresolved_locations.is_empty() {
            return Ok(ControlFlow::Break(self));
        }
        // Preparation is a read-only held loan. A proposal that remains Full
        // returns the incumbent, including its ability to resume later work.

        let metric = || group.render.source_metric();
        let context = SourceArcContext::<GeodesicMetric>::new(
            coordinates.source_domain(),
            Some(&metric as &_),
        );
        // Proposals get fresh correspondence but charge the same logical budgets.
        let mut accounts = super::PooledSourceAccounts::new(group);
        let selected = select_region_source(
            self.drawing.source.stages.originals.group_axes(group),
            group.source.clone(),
            coordinates,
            super::FieldDemand::GridEligibility,
            &context,
            preparation.precision,
            preparation.work,
            &mut accounts.lend(self.drawing.source.stages.budgets),
        )?;
        // An unchanged Full cannot replace the old checked source.
        let stage = selected.prepare_tile(
            &context,
            preparation.precision,
            preparation.work,
            &mut accounts.lend(self.drawing.source.stages.budgets),
        )?;
        let prepared = TileGroup {
            group,
            request: coordinates,
            stage,
            accounts,
        };
        let mut source = restore_stations(
            prepared,
            self.drawing.source.stages.budgets,
            &stations.locations,
        )?;
        if matches!(
            source.stage.image_admission(),
            RequiredAdmission::Admitted(_)
        ) {
            // Native boundedness belongs to the supplying polygon collector.
            let (next, bounded) = source.collect(self.drawing.source.stages.budgets, None)?;
            if bounded.is_none() {
                return Ok(ControlFlow::Break(self));
            }
            source = next;
        }
        let mut source_owner = self.drawing.source;
        source_owner.stages.replace_group(self.group, source);
        let (source, samples) = match source_owner
            .stages
            .group(self.group)
            .stage
            .image_admission()
        {
            RequiredAdmission::Admitted(_) => (
                JointSourceSampling::Synchronized(source_owner.stages),
                source_owner.samples,
            ),
            RequiredAdmission::NeedsSource(_) => (
                JointSourceSampling::NeedsProjection(PendingJointTileStages {
                    stages: source_owner.stages,
                }),
                source_owner.samples,
            ),
            RequiredAdmission::NeedsConstruction(_) => (
                JointSourceSampling::NeedsConstruction(PendingJointTileStages {
                    stages: source_owner.stages,
                }),
                source_owner.samples,
            ),
        };
        Ok(ControlFlow::Continue(source.attempt(
            samples,
            buffer,
            clip,
            track_collapse,
        )?))
    }
}

/// Original reselection is equivalent only for a whole, coordinate-recordless owner.
///
/// Native views borrow the exact captured construction; an unrestricted spherical
/// atlas retains its whole-source area. SelectedChartCut is the
/// unchanged fixed-seam opening by its constructor contract; it cannot represent
/// a prior restriction. All windows, banked views and other cut families decline.
/// No original coordinate record exists from which a discarded field or failed
/// record seed could return. Source preparation discharges its FailedSeed
/// obligations before constructing RegionPlan; pending target phases are kept.
fn unchanged_recordless(source: &TileGroup<'_, '_, '_>) -> bool {
    let catalog = source.group.source.catalog();
    if !catalog.paths.is_empty() || !catalog.points.is_empty() {
        return false;
    }
    macro_rules! native {
        ($plan:ident, $original:ident) => {
            $plan.assignment.recipients.fields.is_empty()
                && matches!(
                    &$plan.assignment.complex,
                    SourceView::Native(current)
                        if std::sync::Arc::ptr_eq(current, $original)
                )
        };
    }
    match (&source.stage, &source.group.source) {
        (super::PreparedTileRegion::Planar(plan), OriginalSource::Planar(original)) => {
            native!(plan, original)
        },
        (super::PreparedTileRegion::Chart(plan), OriginalSource::Chart(original)) => {
            native!(plan, original)
        },
        (super::PreparedTileRegion::Spherical(plan), OriginalSource::Spherical(original)) => {
            native!(plan, original)
        },
        (super::PreparedTileRegion::SphericalAtlas(plan), OriginalSource::Spherical(original)) => {
            plan.assignment.recipients.fields.is_empty()
                && matches!(
                    &plan.assignment.complex,
                    SourceView::Native(current) if current.is_whole_atlas_of(original)
                )
        },
        (super::PreparedTileRegion::ChartCut(plan), OriginalSource::Chart(original)) => {
            plan.assignment.recipients.fields.is_empty()
                && matches!(
                    &plan.assignment.complex,
                    SourceView::Native(current)
                        if std::ptr::eq(current.original(), original.as_ref())
                )
        },
        _ => false,
    }
}

/// Restore every exported station through its same-image admission owner.
fn restore_stations<'source, 'pass, 'request>(
    mut source: TileGroup<'source, 'pass, 'request>,
    budgets: &mut [Option<crate::geometry::ExpansionBudget>],
    stations: &[super::OriginalGeometryLocation],
) -> Result<TileGroup<'source, 'pass, 'request>> {
    use super::SourceCutAdmission;

    if stations.is_empty() {
        return Ok(source);
    }
    loop {
        let (next, admission) = source.insert(budgets, stations)?;
        if matches!(
            &admission,
            SourceCutAdmission::NeedsProjection(progress) if progress.geometry_changed()
        ) {
            // Retry actual lazy materialization, retaining this updated image's
            // work. Nomination-only or stationary work never causes a retry.
            source = next;
            continue;
        }
        return Ok(next);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::crs::frame::{Frame, crs_arc_static};
    use crate::geometry::space::{GeometryModel, Space};
    use crate::geometry::space_conversion::regions::coverage::input::{
        CapturedCoverage, CoverageBatch,
    };
    use crate::geometry::storage::{ArrayRows, GeometryArrayStorage, StorageLayout, ValidityMask};
    use crate::geometry::{Polygon, Shape, TileGrid};

    fn capture(shape: Shape) -> Arc<CapturedCoverage> {
        let crs = crs_arc_static("OGC:CRS84");
        let source = Space::new(Frame::Crs(crs.clone()), GeometryModel::Chart).unwrap();
        let rows = ArrayRows::admit(
            Arc::new(GeometryArrayStorage::Mixed(vec![shape])),
            ValidityMask::from_sparse(1, &[]),
            StorageLayout::LogicalRows,
        )
        .unwrap();
        CapturedCoverage::capture(
            vec![CoverageBatch {
                rows,
                space: source,
            }],
            Space::planar(Frame::Crs(crs)),
        )
        .unwrap()
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native source preparation")]
    fn complete_current_restriction_cannot_restart_from_original_full() {
        let captured = capture(Shape::Polygon(Polygon::full()));
        let grid = TileGrid::custom([-1.0, -1.0, 1.0, 1.0], 256).unwrap();
        let requested = RequestedImage::Bounded(
            vec![crate::geometry::Bounds::new_raw(-0.5, -0.5, 0.5, 0.5)].into_boxed_slice(),
        );
        captured
            .with_grid_stages(&grid, &requested, |initial| {
                let JointSourceSampling::Synchronized(stages) = initial else {
                    panic!("the finite identity restriction has an admitted source");
                };
                let source = &stages.groups[0];
                let domain = source.stage.original_native_domain(&source.group.source)?;
                assert!(
                    domain.is_complete(),
                    "current ancestry can be complete after restriction"
                );
                assert!(
                    !unchanged_recordless(source),
                    "complete current ancestry must not authorize original reselection"
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native source preparation")]
    fn restoring_current_stations_keeps_the_immutable_original_intent() {
        let captured =
            capture(crate::io::parse_wkt("POLYGON((-1 -1,1 -1,1 1,-1 1,-1 -1))").unwrap());
        let span = captured.groups[0].geometry.interfaces[0].span;
        let station = super::super::OriginalGeometryLocation::NativeSpan {
            span,
            parameter: ExactRational::one()
                .try_quotient(&ExactRational::from_f64(3.0))
                .unwrap(),
        };
        let grid = TileGrid::custom([-2.0, -2.0, 2.0, 2.0], 256).unwrap();
        captured
            .with_grid_stages(&grid, &RequestedImage::Whole, |initial| {
                let JointSourceSampling::Synchronized(mut stages) = initial else {
                    panic!("the ordinary original rectangle has an admitted source");
                };
                let source = stages.groups.remove(0);
                let before = source.original_samples()?;
                assert!(!before.locations.contains(&station));
                let source =
                    restore_stations(source, stages.budgets, std::slice::from_ref(&station))?;
                let after = source.original_samples()?;
                assert!(
                    after.locations.contains(&station)
                        || after.unresolved_locations.contains(&station),
                    "source-owned restoration must retain the supplied geometry intent"
                );
                Ok(())
            })
            .unwrap();
    }
}
