//! Logical compiler status, independent of execution phase and products.

use jai_comptime_protocol::CompilerWorkspaceStatus;

use super::operation::{
    AppliedWorkspaceOperation, CompilerOperationReply, OperationCommitReceiptKind,
};
use super::publication::{WorkspaceReadSet, WorkspaceRevisionOwner};
use crate::{CompilerIntrinsicResponse, WorkspaceError, WorkspaceHandle, WorkspaceStore};

#[derive(Debug)]
pub(super) struct PreparedCompilerStatus {
    workspace: WorkspaceHandle,
    status: CompilerWorkspaceStatus,
    reads: WorkspaceReadSet,
}

impl WorkspaceStore {
    pub fn compiler_status(
        &self,
        workspace: WorkspaceHandle,
    ) -> Result<CompilerWorkspaceStatus, WorkspaceError> {
        Ok(self.record(workspace)?.status)
    }

    pub fn set_workspace_status(
        &mut self,
        workspace: WorkspaceHandle,
        status: CompilerWorkspaceStatus,
    ) -> Result<(), WorkspaceError> {
        self.prepare_compiler_status(workspace, status)?
            .publish(self)?;
        Ok(())
    }

    pub(super) fn prepare_compiler_status(
        &self,
        workspace: WorkspaceHandle,
        status: CompilerWorkspaceStatus,
    ) -> Result<PreparedCompilerStatus, WorkspaceError> {
        Ok(PreparedCompilerStatus {
            workspace,
            status,
            reads: self.capture_read_set([WorkspaceRevisionOwner::Status(workspace)])?,
        })
    }
}

impl PreparedCompilerStatus {
    pub(super) fn publish(
        &self,
        store: &mut WorkspaceStore,
    ) -> Result<AppliedWorkspaceOperation, WorkspaceError> {
        self.reads.validate(store)?;
        store.preflight_commits(1)?;
        let revisions =
            store.plan_revision_updates([WorkspaceRevisionOwner::Status(self.workspace)])?;
        // Acknowledgment changes logical status only; diagnostics,
        // lifecycle, products and performed effects remain with their owners.
        store.record_mut(self.workspace)?.status = self.status;
        let revisions = revisions.apply(store);
        store.commit();
        Ok(AppliedWorkspaceOperation {
            reply: CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Unit),
            receipt: OperationCommitReceiptKind::Applied(revisions),
        })
    }
}

#[cfg(test)]
mod tests;
