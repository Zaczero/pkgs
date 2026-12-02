//! Cross-request fixed XY relationships from shared executor ownership.
//!
//! Native cache identity proves the complete ordered map is the same. The
//! captured program qualifies a fixed, data-free, two-dimensional operation;
//! it is not compared or reconstructed as a second executor.

use super::linear::GEOCENTRIC_CARTESIAN;
use super::program::NativePrograms;
use super::{Backend, Kernel, StageProgram};
use crate::crs::{SelectionPolicyReceipt, SpaceCoordinateRequest, StageFamily};
use crate::error::{ErrorKind, Result};

/// One fixed XY executor/preparation relationship borrowed from both requests.
///
/// This relates coordinate evaluation of the same source XY, wherever admitted.
/// It supplies no source correspondence, domain, bank, orientation, field law,
/// or commutation with different source parameterizations. Both held requests
/// retain their original execution and publication guards.
pub(crate) struct CommonFixedXYMap<'map, 'request> {
    requests: [&'map SpaceCoordinateRequest<'request>; 2],
    receipts: [Option<SelectionPolicyReceipt<'request>>; 2],
}

impl CommonFixedXYMap<'_, '_> {
    /// Check each receipt against its own issuing request.
    ///
    /// A policy change invalidates this unpublished relationship and returns the
    /// ordinary readmission interrupt. Receipts from different requests are
    /// never compared to establish map identity.
    pub(crate) fn check(&self) -> Result<()> {
        for (request, receipt) in self.requests.iter().zip(&self.receipts) {
            if request.selection_policy_receipt() != *receipt {
                return Err(ErrorKind::SelectionPolicyChanged.into());
            }
        }
        Ok(())
    }
}

impl<'request> SpaceCoordinateRequest<'request> {
    /// Lend an actual cross-request fixed XY executor/preparation relationship.
    ///
    /// The current producer requires joint bindings to the same native owner,
    /// literal point ingress, matching resolved angular frames, and a captured
    /// fixed two-dimensional program. Local copies, different native owners,
    /// unknown or affine kernels, adaptive selection, readers,
    /// epochs and external motion return `None`. Physical records require a fixed
    /// unit conversion whose horizontal lanes are independent of height; each
    /// participant still executes its own vertical conversion.
    /// No coordinate is executed and no coordinate reader is opened.
    ///
    /// # Errors
    ///
    /// Propagates inspection and ordinate-policy errors. The returned loan
    /// borrows both requests and checks both selection receipts separately.
    pub(crate) fn common_fixed_xy_map<'map>(
        &'map self,
        other: &'map Self,
    ) -> Result<Option<CommonFixedXYMap<'map, 'request>>> {
        if !self.shares_native_xy_executor(other) {
            return Ok(None);
        }
        let receipts = [
            self.selection_policy_receipt(),
            other.selection_policy_receipt(),
        ];
        let program = StageProgram::capture(self)?;
        if !program.is_data_free_fixed_xy()
            || !(self.horizontal_input_is_heightless()?
                && other.horizontal_input_is_heightless()?
                || program.is_horizontal_independent_unit_map())
        {
            return Ok(None);
        }
        let relation = CommonFixedXYMap {
            requests: [self, other],
            receipts,
        };
        relation.check()?;
        Ok(Some(relation))
    }
}

impl StageProgram<'_, '_> {
    /// Accept independent native unit conversions without borrowing a vertical result.
    fn is_horizontal_independent_unit_map(&self) -> bool {
        let Backend::Native { table } = &self.backend else {
            return false;
        };
        table
            .stages()
            .iter()
            .any(|stage| matches!(stage.kernel, Kernel::Units(_)))
            && table
                .stages()
                .iter()
                .all(|stage| matches!(stage.kernel, Kernel::Common | Kernel::Units(_)))
            && self.xy_independent()
    }

    /// Qualify ancillary independence, not equality of copied parameters.
    fn is_data_free_fixed_xy(&self) -> bool {
        if self.source_epoch.is_some() {
            return false;
        }
        let Some(NativePrograms::Fixed(walk)) = self.native_programs() else {
            return false;
        };
        let Backend::Native { table } = &self.backend else {
            return false;
        };
        let Some(root) = walk.first().map(|event| event.stage) else {
            return false;
        };
        if !root.invocation.is_some_and(|context| {
            !context.requires_input_time && context.coordinate_epoch.is_none()
        }) {
            return false;
        }
        table.stages().iter().all(|stage| {
            if stage.flags & GEOCENTRIC_CARTESIAN != 0
                || stage.frame.has_identity_phase != 0
                || stage.invocation.is_some_and(|context| {
                    context.requires_input_time || context.coordinate_epoch.is_some()
                })
            {
                return false;
            }
            match &stage.kernel {
                Kernel::Common => {
                    matches!(stage.family, StageFamily::Pipeline | StageFamily::Identity)
                },
                Kernel::Axis(axis) => {
                    // Capture retains an actual permutation. Keep ancillary
                    // axes unchanged so later kernels cannot observe XY there.
                    let [x, y, z, time] = axis.order;
                    let [_, _, z_sign, time_sign] = axis.sign;
                    matches!((x, y), (0, 1) | (1, 0))
                        && z == 2
                        && time == 3
                        && z_sign == 1
                        && time_sign == 1
                },
                Kernel::Units(units) => units.time_in.is_empty() && units.time_out.is_empty(),
                // These variants are issued by actual two-coordinate callback
                // profiles. Native preparation/finalization stays on the same PJ.
                Kernel::Projection(_) => true,
                Kernel::Affine(_)
                | Kernel::CoordinateSet(_)
                | Kernel::Cartesian
                | Kernel::Helmert(_)
                | Kernel::ZStack { .. } => false,
            }
        })
    }
}

#[cfg(test)]
mod tests;
