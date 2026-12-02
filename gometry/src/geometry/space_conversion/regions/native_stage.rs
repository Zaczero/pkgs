//! Successful native Point setup retained by the existing image phase.
//!
//! Source admission constructs preparation once. Native phase transitions move
//! it with their proposal/base payload; live resumption borrows that same setup.
//! A source replacement rebuilds through the common source-preparation loop.

use super::source_preparation::NativePreparation;
use super::{PreparedRegion, RegionPlan, RegionProposal, RequiredAdmission};

/// One native phase and the successful source applicability which sampled it.
///
/// WORLD and conditioned Point images keep their existing representation.
/// Point-only sources retain their actual setup without a curve/areal mapper.
pub(in crate::geometry::space_conversion) struct NativeStage<'pass, 'request, Phase> {
    pub(super) state: Phase,
    pub(super) preparation: NativePreparation<'pass, 'request>,
}

/// One native topology's current image and the source setup retained across phases.
pub(super) type NativeRegionPlan<'pass, 'request, C, Phase = RegionProposal> =
    RegionPlan<C, NativeStage<'pass, 'request, Phase>>;

/// Either deliver the admitted value or return that same image as a pending proposal.
pub(super) type NativeRegionAdmission<'pass, 'request, C, Accepted> =
    RequiredAdmission<Accepted, NativeRegionPlan<'pass, 'request, C>>;

/// Native Point preparation using the SAME generic family/image owner.
pub(in crate::geometry::space_conversion) type PreparedNativeRegion<
    'pass,
    'request,
    Phase = RegionProposal,
> = PreparedRegion<NativeStage<'pass, 'request, Phase>>;
