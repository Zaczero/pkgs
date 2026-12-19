use std::cell::Cell;

use super::*;
use crate::{
    CompilerIntrinsicRequest, CompilerIntrinsicResponse, CompilerOperationOutcome,
    CompilerOperationPrerequisite, CompilerOperationReply, InterceptHandle,
    PreparedActiveMessageWait, WorkspaceMessage,
};

pub(super) fn take_intercept_message(
    store: &mut WorkspaceStore,
    intercept: InterceptHandle,
) -> Result<Option<WorkspaceMessage>, WorkspaceError> {
    let wait = store.prepare_message_wait(intercept)?;
    take_prepared_message(store, wait)
}

pub(super) fn take_active_intercept_message(
    store: &mut WorkspaceStore,
) -> Result<Option<WorkspaceMessage>, WorkspaceError> {
    let wait = store.prepare_active_message_wait()?;
    take_prepared_message(store, wait)
}

fn take_prepared_message(
    store: &mut WorkspaceStore,
    wait: PreparedActiveMessageWait,
) -> Result<Option<WorkspaceMessage>, WorkspaceError> {
    let PreparedActiveMessageWait::Message(delivery) = wait else {
        return Ok(None);
    };
    let (commit, message) = delivery.into_parts();
    store.admit_message_delivery(&commit)?.commit();
    Ok(Some(message))
}

thread_local! {
    static SOURCE_PUBLICATION_WRITER_ACTIVE: Cell<bool> = const { Cell::new(false) };
    static SOURCE_VISITS: Cell<usize> = const { Cell::new(0) };
    static SOURCE_VISITS_IN_WRITER: Cell<usize> = const { Cell::new(0) };
    static SOURCE_OWNER_DROPS: Cell<usize> = const { Cell::new(0) };
    static SOURCE_OWNER_DROPS_IN_WRITER: Cell<usize> = const { Cell::new(0) };
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct SourcePublicationCounts {
    pub(crate) source_visits: usize,
    pub(crate) source_owner_drops: usize,
}

struct SourcePublicationWriterScope(bool);

impl SourcePublicationWriterScope {
    fn enter() -> Self {
        let was_active = SOURCE_PUBLICATION_WRITER_ACTIVE.with(Cell::get);
        assert!(
            !was_active,
            "source publication measurement scopes do not nest"
        );
        SOURCE_PUBLICATION_WRITER_ACTIVE.with(|active| active.set(true));
        SOURCE_VISITS_IN_WRITER.with(|count| count.set(0));
        SOURCE_OWNER_DROPS_IN_WRITER.with(|count| count.set(0));
        Self(was_active)
    }

    fn counts(&self) -> SourcePublicationCounts {
        SourcePublicationCounts {
            source_visits: SOURCE_VISITS_IN_WRITER.with(Cell::get),
            source_owner_drops: SOURCE_OWNER_DROPS_IN_WRITER.with(Cell::get),
        }
    }
}

impl Drop for SourcePublicationWriterScope {
    fn drop(&mut self) {
        SOURCE_PUBLICATION_WRITER_ACTIVE.with(|active| active.set(self.0));
    }
}

pub(crate) fn measure_source_publication_writer<T>(
    publish: impl FnOnce() -> T,
) -> (T, SourcePublicationCounts) {
    let scope = SourcePublicationWriterScope::enter();
    let result = publish();
    let counts = scope.counts();
    drop(scope);
    (result, counts)
}

pub(crate) fn source_visit_count() -> usize {
    SOURCE_VISITS.with(Cell::get)
}

pub(crate) fn source_owner_drop_count() -> usize {
    SOURCE_OWNER_DROPS.with(Cell::get)
}

pub(super) fn note_source_visit() {
    SOURCE_VISITS.with(|count| count.set(count.get() + 1));
    SOURCE_PUBLICATION_WRITER_ACTIVE.with(|active| {
        if active.get() {
            SOURCE_VISITS_IN_WRITER.with(|count| count.set(count.get() + 1));
        }
    });
}

pub(super) fn note_source_owner_drop() {
    SOURCE_OWNER_DROPS.with(|count| count.set(count.get() + 1));
    SOURCE_PUBLICATION_WRITER_ACTIVE.with(|active| {
        if active.get() {
            SOURCE_OWNER_DROPS_IN_WRITER.with(|count| count.set(count.get() + 1));
        }
    });
}

fn publish_unit_operation(
    store: &mut WorkspaceStore,
    request: CompilerIntrinsicRequest,
) -> Result<(), WorkspaceError> {
    let mut prepared = store.prepare_operation(request)?;
    let CompilerOperationOutcome::Reply(committed) = store.commit_operation(&mut prepared)? else {
        return Err(WorkspaceError::InvalidMessage(
            "source operation unexpectedly became pending".into(),
        ));
    };
    let (reply, _) = committed.into_parts_for(store)?;
    match reply {
        CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Unit) => Ok(()),
        _ => Err(WorkspaceError::InvalidMessage(
            "source operation returned an unexpected reply".into(),
        )),
    }
}

impl WorkspaceStore {
    pub(crate) fn dispatch(
        &mut self,
        request: CompilerIntrinsicRequest,
    ) -> Result<CompilerIntrinsicResponse, WorkspaceError> {
        let mut prepared = self.prepare_operation(request)?;
        match self.commit_operation(&mut prepared)? {
            CompilerOperationOutcome::Reply(committed) => {
                let (reply, _) = committed.into_parts_for(self)?;
                match reply {
                    CompilerOperationReply::Intrinsic(response) => Ok(response),
                    CompilerOperationReply::BuildOptions { options, .. } => {
                        Ok(CompilerIntrinsicResponse::Options(options))
                    },
                    CompilerOperationReply::VersionInfo { text, .. } => {
                        Ok(CompilerIntrinsicResponse::Text(text))
                    },
                    CompilerOperationReply::GlobalData { handle, .. } => {
                        Ok(CompilerIntrinsicResponse::GlobalData(handle))
                    },
                    CompilerOperationReply::Report { .. } => Ok(CompilerIntrinsicResponse::Unit),
                }
            },
            CompilerOperationOutcome::Pending(CompilerOperationPrerequisite::Message(_)) => {
                Ok(CompilerIntrinsicResponse::Message(None))
            },
        }
    }

    pub(crate) fn add_build_file(
        &mut self,
        workspace: WorkspaceHandle,
        path: impl Into<Vec<u8>>,
    ) -> Result<(), WorkspaceError> {
        publish_unit_operation(self, CompilerIntrinsicRequest::AddBuildFile {
            workspace,
            path: path.into(),
        })
    }

    pub(crate) fn add_build_string(
        &mut self,
        workspace: WorkspaceHandle,
        name: impl AsRef<[u8]>,
        bytes: impl Into<Vec<u8>>,
        origin: Option<jai_base::SourceOrigin>,
        owner: Option<jai_base::UnitInstanceFingerprint>,
    ) -> Result<(), WorkspaceError> {
        publish_unit_operation(self, CompilerIntrinsicRequest::AddBuildString {
            destination: jai_base::WorkspaceSourceDestination::Program,
            workspace,
            name: name.as_ref().to_vec(),
            bytes: bytes.into(),
            origin,
            owner: owner.map(jai_base::SourceOwnerIdentity::Instance),
        })
    }

    pub(crate) fn add_generated_build_string(
        &mut self,
        workspace: WorkspaceHandle,
        bytes: impl Into<Vec<u8>>,
        owner: Option<jai_base::UnitInstanceFingerprint>,
    ) -> Result<(), WorkspaceError> {
        let name = format!("<build-string-{}>", self.sources(workspace)?.len());
        self.add_build_string(workspace, name, bytes, None, owner)
    }
}
