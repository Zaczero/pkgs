//! Consuming original-cut insertion on the existing prepared proposal boundary.
//!
//! Native and rational proposals retain their source view and sampling setup.
//! Re-admission spends only new shared occurrences; source replacement remains a
//! separate common-preparation transition which rebuilds source-bound products.

use super::{OriginalGeometryLocation, OriginalGeometryProjection, SourceCutAdmission};
use crate::error::{Error, Result};
use crate::geometry::OriginalSource;
use crate::geometry::space_conversion::ConversionPrecision;
use crate::geometry::space_conversion::regions::source_view::SourceView;
use crate::geometry::space_conversion::regions::{
    GeodesicMetric, RefinementGoal, RefinementProgress, RegionAccounts, RegionContinuation,
    RegionMapping, RegionPlan, RegionProposal, RegionSource, RegionWalks, RequiredAdmission,
    SourceArcContext,
};

impl RequiredAdmission<RegionWalks> {
    /// Retain current walks and the mandatory decision after source-cut admission.
    pub(in crate::geometry::space_conversion::regions) fn into_source_cut(
        self,
        progress: RefinementProgress,
    ) -> (RegionWalks, SourceCutAdmission) {
        match self {
            Self::Admitted(walks) => (walks, SourceCutAdmission::Admitted(progress)),
            Self::NeedsSource(walks) => (walks, SourceCutAdmission::NeedsProjection(progress)),
            Self::NeedsConstruction(walks) => {
                (walks, SourceCutAdmission::NeedsConstruction(progress))
            },
        }
    }
}

/// Insert immutable original intent while retaining this proposal's actual setup.
pub(in crate::geometry::space_conversion::regions) fn insert_source_geometry<
    C: RegionSource,
    G: RegionMapping<Error = Error>,
>(
    plan: RegionPlan<C, RegionProposal, G::Position>,
    geometry: G,
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    precision: &ConversionPrecision,
    budget: &mut impl RegionAccounts,
    original: &OriginalSource,
    addresses: &[OriginalGeometryLocation],
) -> Result<RegionContinuation<C, G::Position, SourceCutAdmission>>
where
    SourceView<C>: OriginalGeometryProjection,
{
    let (assignment, (walks, result)) = plan.assignment.with_mapping(
        geometry,
        context,
        precision,
        budget,
        |mapped, layout, reference, admission| {
            let before = mapped.image.points().len();
            let progress = mapped.insert_original_geometry(original, addresses)?;
            let walks = mapped.output_walks(layout, reference.reverse_native())?;
            mapped.materialize_guards(reference);
            let result = mapped.readmit(
                layout,
                reference,
                admission,
                RefinementGoal::Topology,
                walks,
            )?;
            let result = match result {
                RequiredAdmission::Admitted(base) if progress.geometry_changed() => {
                    mapped.refine_position(layout, reference, admission, base)?
                },
                pending @ (RequiredAdmission::Admitted(_)
                | RequiredAdmission::NeedsSource(_)
                | RequiredAdmission::NeedsConstruction(_)) => pending,
            };
            let (walks, result) = result.into_source_cut(progress);
            Ok((
                walks,
                result.with_geometry_ports(mapped.image.points().len().wrapping_sub(before)),
            ))
        },
    )?;
    Ok((assignment.with_phase(RegionProposal { walks }), result))
}
