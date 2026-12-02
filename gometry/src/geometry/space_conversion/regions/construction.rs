//! One-shot construction assignment admission against the existing source image.
//!
//! The source signature and native admission checker own topology. Coordinate
//! nominations never overwrite execution observations or field locations; failed
//! candidates return to the same source-refinement engine and row accounts.

use std::collections::BTreeMap;

use super::coordinates::RegionPosition;
use super::{
    AdmittedRegion, GeodesicMetric, MappedRegionState, RefinementGoal, RefinementProgress,
    RegionAccounts, RegionMapping, RegionPlan, RegionProposal, RegionReference, RegionSource,
    SourceArcContext, TargetAdmission,
};
use crate::error::{Error, Result};
use crate::geometry::ExactRational;
use crate::geometry::space_conversion::ConversionPrecision;
use crate::geometry::space_conversion::cartesian::{CartesianFrame as _, TileFrame};
use crate::geometry::topology::MappedAttempt;

/// A checked coordinate candidate and its own regional publication authority.
///
/// Coordinates retain the consuming representation's frame. Both fields are
/// private so a caller cannot substitute another table or incumbent rooting.
/// The enclosing checked-source phase retains the observations used by omitted
/// ports and retires this candidate whenever source feedback changes that image.
pub(super) struct CheckedConstruction<C> {
    /// Sparse nominations over the retained source observation table.
    coordinates: BTreeMap<usize, C>,
    /// Admission and regional rooting for that exact overlaid coordinate image.
    admission: AdmittedRegion,
}

impl<C> CheckedConstruction<C> {
    /// Read the candidate without changing the table covered by its admission.
    pub(super) const fn coordinates(&self) -> &BTreeMap<usize, C> {
        &self.coordinates
    }

    /// Regional rooting computed for this exact candidate, when required.
    pub(super) const fn publication(&self) -> Option<&super::PlanePublication> {
        match &self.admission {
            AdmittedRegion::Ordinary => None,
            AdmittedRegion::RegionalPlane(publication) => Some(publication),
        }
    }

    /// No nominated coordinates or regional rings exist in a point-only check.
    pub(super) const fn unchanged_points() -> Self {
        Self {
            coordinates: BTreeMap::new(),
            admission: AdmittedRegion::Ordinary,
        }
    }
}

/// Source correspondence of one complete nominated coordinate candidate.
pub(super) enum ConstructionCheck<Accepted = CheckedConstruction<[ExactRational; 2]>> {
    /// The actual candidate together with the authority established for it.
    Admitted(Accepted),
    /// The same image still owns mandatory original-source correspondence.
    NeedsSource,
    /// Named feedback was applied to the source; a stall remains unresolved.
    SourceFeedback(RefinementProgress),
}

/// Review of a candidate in its consumer's coordinate frame.
pub(super) type CandidateCheck<C> = ConstructionCheck<CheckedConstruction<C>>;

/// The updated proposal and the review from that same image.
type ProposalReview<S, P, C> = (RegionPlan<S, RegionProposal, P>, CandidateCheck<C>);

impl<A> ConstructionCheck<A> {
    fn map_admitted<B>(self, map: impl FnOnce(A) -> B) -> ConstructionCheck<B> {
        match self {
            Self::Admitted(admitted) => ConstructionCheck::Admitted(map(admitted)),
            Self::NeedsSource => ConstructionCheck::NeedsSource,
            Self::SourceFeedback(progress) => ConstructionCheck::SourceFeedback(progress),
        }
    }
}

impl<C: RegionSource, G: RegionMapping<Error = Error>, Accounts: RegionAccounts>
    MappedRegionState<'_, '_, '_, '_, C, G, Accounts>
where
    <G::Position as RegionPosition>::Coordinates: Clone,
{
    /// Check a complete nominated table without replacing coordinate observations.
    ///
    /// Failure uses the same named source refinement and cumulative row accounts.
    /// Supplied coordinates use this position's plane-admission frame.
    fn admit_construction(
        &mut self,
        reference: &RegionReference,
        admission: &TargetAdmission,
        coordinates: &BTreeMap<usize, <G::Position as RegionPosition>::Coordinates>,
    ) -> Result<ConstructionCheck<AdmittedRegion>> {
        if self.has_pending_original_geometry() {
            return Ok(ConstructionCheck::NeedsSource);
        }
        let (attempt, intervals) = self.admit_coordinates(reference, admission, coordinates)?;
        match attempt {
            MappedAttempt::Admitted(admitted) => Ok(ConstructionCheck::Admitted(admitted)),
            MappedAttempt::Refine(requests) => Ok(ConstructionCheck::SourceFeedback(self.refine(
                requests,
                &intervals,
                RefinementGoal::Topology,
            )?)),
        }
    }
}

/// Check this SAME image's candidate without replacing its observed coordinates.
pub(super) fn check<C: RegionSource, G: RegionMapping<Error = Error>>(
    plan: RegionPlan<C, RegionProposal, G::Position>,
    geometry: G,
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    precision: &ConversionPrecision,
    budget: &mut impl RegionAccounts,
    coordinates: BTreeMap<usize, <G::Position as RegionPosition>::Coordinates>,
) -> Result<ProposalReview<C, G::Position, <G::Position as RegionPosition>::Coordinates>>
where
    <G::Position as RegionPosition>::Coordinates: Clone,
{
    let RegionPlan { assignment, phase } = plan;
    let (assignment, (phase, check)) = assignment.with_mapping(
        geometry,
        context,
        precision,
        budget,
        |mapped, layout, reference, admission| {
            let check = mapped
                .admit_construction(reference, admission, &coordinates)?
                .map_admitted(|admission| CheckedConstruction {
                    coordinates,
                    admission,
                });
            let phase = if matches!(
                &check,
                ConstructionCheck::SourceFeedback(progress) if progress.geometry_changed()
            ) {
                let walks = mapped.output_walks(layout, reference.reverse_native())?;
                mapped.materialize_guards(reference);
                RegionProposal { walks }
            } else {
                phase
            };
            Ok((phase, check))
        },
    )?;
    Ok((assignment.with_phase(phase), check))
}

/// Check downward-tile coordinates in the upward admission frame, retaining the
/// original downward candidate together with the resulting publication.
pub(super) fn check_tile<C, G, Accounts>(
    mapped: &mut MappedRegionState<'_, '_, '_, '_, C, G, Accounts>,
    reference: &RegionReference,
    admission: &TargetAdmission,
    coordinates: BTreeMap<usize, [ExactRational; 2]>,
) -> Result<ConstructionCheck>
where
    C: RegionSource,
    G: RegionMapping<Position = super::super::tile::TilePosition, Error = Error>,
    Accounts: RegionAccounts,
{
    let upward = coordinates
        .iter()
        .map(|(&port, point)| Ok((port, TileFrame::admission_coordinates(point)?)))
        .collect::<Result<BTreeMap<_, _>>>()?;
    Ok(mapped
        .admit_construction(reference, admission, &upward)?
        .map_admitted(|admission| CheckedConstruction {
            coordinates,
            admission,
        }))
}
