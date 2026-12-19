//! Scoped workspace revisions used by detached compiler-operation preparation.

use jai_base::TicketSource;

use crate::{InterceptHandle, WorkspaceError, WorkspaceHandle, WorkspaceStore};

static NEXT_WORKSPACE_STORE_ID: TicketSource = TicketSource::new();

/// Retained identity of one mutable WorkspaceStore table.
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub(super) struct WorkspaceAuthority(u64);

impl WorkspaceAuthority {
    pub(super) fn new() -> Self {
        let identity = NEXT_WORKSPACE_STORE_ID
            .try_issue()
            .expect("workspace store identity space is exhausted");
        Self(identity.get())
    }

    pub(super) fn identity(&self) -> u64 {
        self.0
    }
}

impl Default for WorkspaceAuthority {
    fn default() -> Self {
        Self::new()
    }
}

/// One workspace fact whose value can invalidate a prepared operation.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub enum WorkspaceRevisionOwner {
    Lifecycle(WorkspaceHandle),
    Status(WorkspaceHandle),
    OptionsAdmission(WorkspaceHandle),
    SourceAdmission(WorkspaceHandle),
    DataAdmission(WorkspaceHandle),
    Options(WorkspaceHandle),
    Sources(WorkspaceHandle),
    Messages(WorkspaceHandle),
    Segments(WorkspaceHandle),
    GlobalData(WorkspaceHandle),
    LinkSearchPaths(WorkspaceHandle),
    ReportSources(WorkspaceHandle),
    ReportSourceCatalog,
    Intercept(InterceptHandle),
    HostWorkspace,
    ActiveIntercept,
    CommandLine,
    SourceBase,
    Intercepts,
}

/// An opaque observation of one exact workspace owner.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WorkspaceRevisionStamp {
    authority: WorkspaceAuthority,
    owner: WorkspaceRevisionOwner,
    revision: u64,
}

impl WorkspaceRevisionStamp {
    pub(super) fn new(
        authority: WorkspaceAuthority,
        owner: WorkspaceRevisionOwner,
        revision: u64,
    ) -> Self {
        Self {
            authority,
            owner,
            revision,
        }
    }

    fn advance(&mut self) -> Result<(), WorkspaceError> {
        self.revision = self
            .revision
            .checked_add(1)
            .ok_or(WorkspaceError::RevisionExhausted(self.owner))?;
        Ok(())
    }

    pub fn owner(&self) -> WorkspaceRevisionOwner {
        self.owner
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct WorkspaceReadSet(Vec<WorkspaceRevisionStamp>);

impl WorkspaceReadSet {
    pub(super) fn validate(&self, store: &WorkspaceStore) -> Result<(), WorkspaceError> {
        for stamp in &self.0 {
            store.validate_revision_stamp(stamp)?;
        }
        Ok(())
    }

    pub(super) fn into_stamps(self) -> Vec<WorkspaceRevisionStamp> {
        self.0
    }
}

#[derive(Debug)]
pub(super) struct WorkspaceRevisionPlan(Vec<WorkspaceRevisionStamp>);

impl WorkspaceRevisionPlan {
    pub(super) fn apply(self, store: &mut WorkspaceStore) -> Vec<WorkspaceRevisionStamp> {
        debug_assert!(
            self.0
                .iter()
                .all(|stamp| store.authority == stamp.authority)
        );
        for stamp in &self.0 {
            store.set_revision(stamp.owner, stamp.revision);
        }
        self.0
    }
}

impl WorkspaceStore {
    pub(super) fn validate_authority(
        &self,
        authority: &WorkspaceAuthority,
    ) -> Result<(), WorkspaceError> {
        if self.authority == *authority {
            Ok(())
        } else {
            Err(WorkspaceError::ForeignStoreAuthority)
        }
    }

    /// Capture the revision of one operation input. Unrelated workspace or
    /// store writes advance different revisions and do not invalidate it.
    pub fn revision_stamp(
        &self,
        owner: WorkspaceRevisionOwner,
    ) -> Result<WorkspaceRevisionStamp, WorkspaceError> {
        Ok(WorkspaceRevisionStamp::new(
            self.authority.clone(),
            owner,
            self.revision(owner)?,
        ))
    }

    pub(super) fn capture_read_set(
        &self,
        owners: impl IntoIterator<Item = WorkspaceRevisionOwner>,
    ) -> Result<WorkspaceReadSet, WorkspaceError> {
        self.revision_stamps(owners).map(WorkspaceReadSet)
    }

    /// Receipts list each owner once, in the same order for reads and writes.
    /// A workspace can own many intercepts; sort once instead of searching
    /// the growing list for each one during destruction.
    fn revision_stamps(
        &self,
        owners: impl IntoIterator<Item = WorkspaceRevisionOwner>,
    ) -> Result<Vec<WorkspaceRevisionStamp>, WorkspaceError> {
        let owners = owners.into_iter();
        let mut stamps = Vec::new();
        stamps
            .try_reserve_exact(owners.size_hint().0)
            .map_err(|error| WorkspaceError::Allocation(error.to_string()))?;
        for owner in owners {
            stamps
                .try_reserve(1)
                .map_err(|error| WorkspaceError::Allocation(error.to_string()))?;
            stamps.push(self.revision_stamp(owner)?);
        }
        stamps.sort_unstable_by_key(|stamp| stamp.owner);
        stamps.dedup_by_key(|stamp| stamp.owner);
        Ok(stamps)
    }

    /// Reject a detached preparation only when one of its named owners changed.
    pub fn validate_revision_stamp(
        &self,
        stamp: &WorkspaceRevisionStamp,
    ) -> Result<(), WorkspaceError> {
        self.validate_authority(&stamp.authority)?;
        let actual = self.revision(stamp.owner)?;
        if actual == stamp.revision {
            return Ok(());
        }
        Err(WorkspaceError::StalePreparation {
            owner: stamp.owner,
            expected: stamp.revision,
            actual,
        })
    }

    pub(crate) fn next_revision(
        &self,
        owner: WorkspaceRevisionOwner,
    ) -> Result<u64, WorkspaceError> {
        self.next_revision_stamp(owner).map(|stamp| stamp.revision)
    }

    pub(crate) fn next_revision_stamp(
        &self,
        owner: WorkspaceRevisionOwner,
    ) -> Result<WorkspaceRevisionStamp, WorkspaceError> {
        let mut stamp = self.revision_stamp(owner)?;
        stamp.advance()?;
        Ok(stamp)
    }

    pub(super) fn plan_revision_updates(
        &self,
        owners: impl IntoIterator<Item = WorkspaceRevisionOwner>,
    ) -> Result<WorkspaceRevisionPlan, WorkspaceError> {
        let mut stamps = self.revision_stamps(owners)?;
        for stamp in &mut stamps {
            stamp.advance()?;
        }
        Ok(WorkspaceRevisionPlan(stamps))
    }

    pub(super) fn set_revision(&mut self, owner: WorkspaceRevisionOwner, next: u64) {
        match owner {
            WorkspaceRevisionOwner::Status(handle) => {
                self.record_mut(handle)
                    .expect("revision owner was validated before publication")
                    .revisions
                    .status = next;
            },
            WorkspaceRevisionOwner::Lifecycle(handle) => {
                self.record_mut(handle)
                    .expect("revision owner was validated before publication")
                    .revisions
                    .lifecycle = next;
            },
            WorkspaceRevisionOwner::OptionsAdmission(handle) => {
                self.record_mut(handle)
                    .expect("revision owner was validated before publication")
                    .revisions
                    .options_admission = next;
            },
            WorkspaceRevisionOwner::SourceAdmission(handle) => {
                self.record_mut(handle)
                    .expect("revision owner was validated before publication")
                    .revisions
                    .source_admission = next;
            },
            WorkspaceRevisionOwner::DataAdmission(handle) => {
                self.record_mut(handle)
                    .expect("revision owner was validated before publication")
                    .revisions
                    .data_admission = next;
            },
            WorkspaceRevisionOwner::Options(handle) => {
                self.record_mut(handle)
                    .expect("revision owner was validated before publication")
                    .revisions
                    .options = next;
            },
            WorkspaceRevisionOwner::Sources(handle) => {
                self.record_mut(handle)
                    .expect("revision owner was validated before publication")
                    .revisions
                    .sources = next;
            },
            WorkspaceRevisionOwner::Messages(handle) => {
                self.record_mut(handle)
                    .expect("revision owner was validated before publication")
                    .revisions
                    .messages = next;
            },
            WorkspaceRevisionOwner::Segments(handle) => {
                self.record_mut(handle)
                    .expect("revision owner was validated before publication")
                    .revisions
                    .segments = next;
            },
            WorkspaceRevisionOwner::GlobalData(handle) => {
                self.record_mut(handle)
                    .expect("revision owner was validated before publication")
                    .revisions
                    .global_data = next;
            },
            WorkspaceRevisionOwner::LinkSearchPaths(handle) => {
                self.record_mut(handle)
                    .expect("revision owner was validated before publication")
                    .revisions
                    .link_search_paths = next;
            },
            WorkspaceRevisionOwner::ReportSources(handle) => {
                self.record_mut(handle)
                    .expect("revision owner was validated before publication")
                    .revisions
                    .report_sources = next;
            },
            WorkspaceRevisionOwner::ReportSourceCatalog => {
                self.revisions.report_source_catalog = next;
            },
            WorkspaceRevisionOwner::Intercept(handle) => {
                self.intercept_mut(handle)
                    .expect("revision owner was validated before publication")
                    .revision = next;
            },
            WorkspaceRevisionOwner::HostWorkspace => {
                self.revisions.host_workspace = next;
            },
            WorkspaceRevisionOwner::ActiveIntercept => {
                self.revisions.active_intercept = next;
            },
            WorkspaceRevisionOwner::CommandLine => self.revisions.command_line = next,
            WorkspaceRevisionOwner::SourceBase => self.revisions.source_base = next,
            WorkspaceRevisionOwner::Intercepts => self.revisions.intercepts = next,
        }
    }

    fn revision(&self, owner: WorkspaceRevisionOwner) -> Result<u64, WorkspaceError> {
        Ok(match owner {
            WorkspaceRevisionOwner::Status(handle) => self.record(handle)?.revisions.status,
            WorkspaceRevisionOwner::Lifecycle(handle) => self.record(handle)?.revisions.lifecycle,
            WorkspaceRevisionOwner::OptionsAdmission(handle) => {
                self.record(handle)?.revisions.options_admission
            },
            WorkspaceRevisionOwner::SourceAdmission(handle) => {
                self.record(handle)?.revisions.source_admission
            },
            WorkspaceRevisionOwner::DataAdmission(handle) => {
                self.record(handle)?.revisions.data_admission
            },
            WorkspaceRevisionOwner::Options(handle) => self.record(handle)?.revisions.options,
            WorkspaceRevisionOwner::Sources(handle) => self.record(handle)?.revisions.sources,
            WorkspaceRevisionOwner::Messages(handle) => self.record(handle)?.revisions.messages,
            WorkspaceRevisionOwner::Segments(handle) => self.record(handle)?.revisions.segments,
            WorkspaceRevisionOwner::GlobalData(handle) => {
                self.record(handle)?.revisions.global_data
            },
            WorkspaceRevisionOwner::LinkSearchPaths(handle) => {
                self.record(handle)?.revisions.link_search_paths
            },
            WorkspaceRevisionOwner::ReportSources(handle) => {
                self.record(handle)?.revisions.report_sources
            },
            WorkspaceRevisionOwner::ReportSourceCatalog => self.revisions.report_source_catalog,
            WorkspaceRevisionOwner::Intercept(handle) => self.intercept(handle)?.revision,
            WorkspaceRevisionOwner::HostWorkspace => self.revisions.host_workspace,
            WorkspaceRevisionOwner::ActiveIntercept => self.revisions.active_intercept,
            WorkspaceRevisionOwner::CommandLine => self.revisions.command_line,
            WorkspaceRevisionOwner::SourceBase => self.revisions.source_base,
            WorkspaceRevisionOwner::Intercepts => self.revisions.intercepts,
        })
    }
}

#[cfg(test)]
mod tests;
