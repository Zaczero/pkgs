use super::*;

#[derive(Debug)]
pub(in crate::workspace) struct PreparedLinkSearchDirectory {
    pub(super) workspace: WorkspaceHandle,
    pub(super) path: Vec<u8>,
}

struct AdmittedLinkSearchDirectory<'a> {
    store: &'a mut WorkspaceStore,
    workspace: WorkspaceHandle,
    path: Vec<u8>,
    revisions: WorkspaceRevisionPlan,
}

impl PreparedLinkSearchDirectory {
    pub(super) fn publish(
        self,
        store: &mut WorkspaceStore,
    ) -> Result<AppliedWorkspaceOperation, WorkspaceError> {
        if self.path.iter().all(u8::is_ascii_whitespace) {
            return Err(WorkspaceError::EmptyName);
        }
        // Detached registrations can cross source freeze and merge with other
        // registrations. Check admission and duplicates against the live state.
        let phase = store.phase(self.workspace)?;
        if phase > WorkspacePhase::TargetCodeReady {
            return Err(WorkspaceError::InvalidPhase {
                phase,
                requested: WorkspacePhase::TargetCodeReady,
            });
        }
        if store
            .record(self.workspace)?
            .link_search_paths
            .contains(&self.path)
        {
            return Ok(AppliedWorkspaceOperation {
                reply: CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Unit),
                receipt: OperationCommitReceiptKind::NoChange,
            });
        }
        store.preflight_commits(1)?;
        store
            .record_mut(self.workspace)?
            .link_search_paths
            .try_reserve(1)
            .map_err(|error| WorkspaceError::Allocation(error.to_string()))?;
        let revisions = store
            .plan_revision_updates([WorkspaceRevisionOwner::LinkSearchPaths(self.workspace)])?;
        Ok(AdmittedLinkSearchDirectory {
            store,
            workspace: self.workspace,
            path: self.path,
            revisions,
        }
        .apply())
    }
}

impl AdmittedLinkSearchDirectory<'_> {
    fn apply(self) -> AppliedWorkspaceOperation {
        let AdmittedLinkSearchDirectory {
            store,
            workspace,
            path,
            revisions,
        } = self;
        store.records[workspace.slot as usize]
            .as_mut()
            .expect("link search path admission retains its workspace")
            .link_search_paths
            .push(path);
        let revisions = revisions.apply(store);
        store.commit();
        AppliedWorkspaceOperation {
            reply: CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Unit),
            receipt: OperationCommitReceiptKind::Applied(revisions),
        }
    }
}
