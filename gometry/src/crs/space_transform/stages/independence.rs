//! Horizontal lane independence of one complete actual fixed native programme.
//!
//! This is a dependency fact, not numerical success, a regular bank, datum
//! equivalence or field admission. Unknown kernels and unresolved invocation or
//! motion obligations decline; records and fields still execute the held map.

use super::{Backend, Kernel, StageProgram};
use crate::crs::{SpaceCoordinateRequest, StageEvent, StageFamily};
use crate::error::Result;

impl SpaceCoordinateRequest<'_> {
    /// Every executed XY phase ignores unprovided height and time.
    pub(in crate::crs::space_transform) fn captured_xy_independence(&self) -> Result<bool> {
        let program = StageProgram::capture(self)?;
        let independent = program.xy_independent();
        if program.receipt != self.selection_policy_receipt() {
            return Err(crate::error::ErrorKind::SelectionPolicyChanged.into());
        }
        Ok(independent)
    }
}

impl StageProgram<'_, '_> {
    pub(super) fn xy_independent(&self) -> bool {
        if self.external_motion {
            return false;
        }
        if matches!(&self.backend, Backend::Identity) {
            return true;
        }
        let Some(super::program::NativePrograms::Fixed(events)) = self.native_programs() else {
            return false;
        };
        let Some(root) = events.first().map(|event| event.stage) else {
            return false;
        };
        if !root.has_directional_kernel
            || !root.motion_admitted
            || root
                .invocation
                .is_none_or(|context| context.requires_input_time)
        {
            return false;
        }
        for event in events.iter() {
            let stage = event.stage;
            // Geocentric wrappers may execute a height-coupled conversion
            // outside the named kernel. Keep those and directional omissions
            // with ordinary unresolved admission.
            if stage.flags
                & (super::linear::GEOCENTRIC_LATITUDE | super::linear::GEOCENTRIC_CARTESIAN)
                != 0
                || stage.has_directional_omission
                || stage.frame.scalar_auxiliaries_complete == 0
            {
                return false;
            }
            if event.phase != StageEvent::Kernel {
                continue;
            }
            let independent = match &stage.kernel {
                Kernel::Common => {
                    matches!(stage.family, StageFamily::Pipeline | StageFamily::Identity)
                },
                Kernel::Affine(affine) => {
                    let matrix = if stage.key.direction > 0 {
                        &affine.forward
                    } else {
                        &affine.reverse
                    };
                    let &[_, _, xz, xt, _, _, yz, yt, ..] = matrix;
                    super::affine::horizontal_ignores_ancillaries([[xz, xt], [yz, yt]])
                },
                Kernel::Axis(axis) => {
                    let [x, y, ..] = axis.order;
                    x < 2 && y < 2
                },
                Kernel::Units(units) => units.time_in.is_empty() && units.time_out.is_empty(),
                // Recognized projections only use horizontal input; native
                // auxiliaries are separate events in this complete walk.
                Kernel::CoordinateSet(_) | Kernel::ZStack { .. } | Kernel::Projection(Some(_)) => {
                    true
                },
                Kernel::Projection(None) | Kernel::Cartesian | Kernel::Helmert(_) => false,
            };
            if !independent {
                return false;
            }
        }
        true
    }
}
