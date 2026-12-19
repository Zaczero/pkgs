//! Workspace build inputs: source files and strings, linker search directories, data
//! segments, and compiler-owned global data.

pub(crate) mod data;

pub use data::{
    CompilerDataSegmentCharacteristics, CompilerDataSegmentIndex, DataSegmentHandle,
    GlobalDataHandle,
};
use data::{PreparedDataSegment, PreparedGlobalData};

use crate::workspace::messages::{AdmittedMessageSlots, WorkspaceMessageDraft};
use crate::workspace::operation::{
    AcceptedWorkspaceInputReceipt, AppliedWorkspaceOperation, CompilerOperationReply,
    OperationCommitReceiptKind, PreparedWorkspaceRead,
};
use crate::workspace::publication::{
    WorkspaceReadSet, WorkspaceRevisionOwner, WorkspaceRevisionPlan,
};
use crate::{
    CompilerIntrinsicResponse, WorkspaceError, WorkspaceHandle, WorkspaceMessageKind,
    WorkspaceMessagePayload, WorkspacePhase, WorkspaceState, WorkspaceStore,
};

#[derive(Debug)]
pub(super) enum PreparedWorkspaceInputMutation {
    Source(Box<PreparedSource>),
    LinkSearchDirectory(PreparedLinkSearchDirectory),
    DataSegment(PreparedDataSegment),
    GlobalData(PreparedGlobalData),
}

fn message_path(bytes: &[u8]) -> Result<std::path::PathBuf, WorkspaceError> {
    jai_base::io::try_path_from_bytes(bytes).map_err(|error| {
        WorkspaceError::InvalidMessage(format!(
            "invalid host path `{}`: {error}",
            jai_base::io::display_path_bytes(bytes)
        ))
    })
}

impl WorkspaceStore {
    pub fn accepts_source_admission(
        &self,
        handle: WorkspaceHandle,
    ) -> Result<bool, WorkspaceError> {
        let state = &self.record(handle)?.state;
        Ok(state.accepts_source_admission())
    }

    pub(super) fn prepare_build_file(
        &self,
        handle: WorkspaceHandle,
        path: Vec<u8>,
    ) -> Result<PreparedSource, WorkspaceError> {
        let phase = self.phase(handle)?;
        self.next_revision(WorkspaceRevisionOwner::Sources(handle))?;
        self.next_revision(WorkspaceRevisionOwner::Messages(handle))?;
        if phase == WorkspacePhase::Created {
            self.next_revision(WorkspaceRevisionOwner::Lifecycle(handle))?;
        }
        let fully_pathed_filename = self.resolve_message_path(&path)?;
        let message = WorkspaceMessageDraft::ordinary(
            WorkspaceMessageKind::File,
            fully_pathed_filename.clone(),
            WorkspaceMessagePayload::File {
                fully_pathed_filename: fully_pathed_filename.clone(),
                source_identity: fully_pathed_filename,
                enclosing_import: None,
                from_a_string: false,
            },
        );
        Ok(PreparedSource {
            workspace: handle,
            source: Some(WorkspaceSource {
                input: jai_base::SourceAdmissionInput::Compiler(
                    jai_base::CompilerSourceInput::issue(
                        self.identity(),
                        handle.slot,
                        handle.generation,
                    ),
                ),
                kind: WorkspaceSourceKind::File,
                destination: jai_base::WorkspaceSourceDestination::Program,
                name: path,
                bytes: Vec::new(),
                origin: None,
                owner: None,
            }),
            message: Some(message),
            reads: self.capture_read_set([
                WorkspaceRevisionOwner::SourceAdmission(handle),
                WorkspaceRevisionOwner::SourceBase,
            ])?,
        })
    }

    pub(super) fn prepare_build_string(
        &self,
        handle: WorkspaceHandle,
        name: Vec<u8>,
        bytes: Vec<u8>,
        origin: Option<jai_base::SourceOrigin>,
        owner: Option<jai_base::SourceOwnerIdentity<jai_base::UnitInstanceFingerprint>>,
        destination: jai_base::WorkspaceSourceDestination,
    ) -> Result<PreparedSource, WorkspaceError> {
        let phase = self.phase(handle)?;
        self.next_revision(WorkspaceRevisionOwner::Sources(handle))?;
        self.next_revision(WorkspaceRevisionOwner::Messages(handle))?;
        if phase == WorkspacePhase::Created {
            self.next_revision(WorkspaceRevisionOwner::Lifecycle(handle))?;
        }
        let display_name = jai_base::path_to_string(&message_path(&name)?);
        let message = WorkspaceMessageDraft::ordinary(
            WorkspaceMessageKind::File,
            display_name.clone(),
            WorkspaceMessagePayload::File {
                fully_pathed_filename: display_name.clone(),
                source_identity: display_name,
                enclosing_import: self.enclosing_import_for_destination(handle, destination)?,
                from_a_string: true,
            },
        );
        let mut read_owners = vec![WorkspaceRevisionOwner::SourceAdmission(handle)];
        if destination != jai_base::WorkspaceSourceDestination::Program {
            read_owners.push(WorkspaceRevisionOwner::Options(handle));
        }
        Ok(PreparedSource {
            workspace: handle,
            source: Some(WorkspaceSource {
                input: jai_base::SourceAdmissionInput::Compiler(
                    jai_base::CompilerSourceInput::issue(
                        self.identity(),
                        handle.slot,
                        handle.generation,
                    ),
                ),
                kind: WorkspaceSourceKind::String,
                destination,
                name,
                bytes,
                origin,
                owner,
            }),
            message: Some(message),
            reads: self.capture_read_set(read_owners)?,
        })
    }

    pub(super) fn prepare_link_search_directory(
        &self,
        handle: WorkspaceHandle,
        path: Vec<u8>,
    ) -> Result<PreparedLinkSearchDirectory, WorkspaceError> {
        if !self.record(handle)?.link_search_paths.contains(&path) {
            self.next_revision(WorkspaceRevisionOwner::LinkSearchPaths(handle))?;
        }
        Ok(PreparedLinkSearchDirectory {
            workspace: handle,
            path,
        })
    }

    /// Register a linker input through target-code readiness, even after target
    /// freeze. Link-plan publication or a terminal transition closes registration.
    pub fn add_library_search_directory(
        &mut self,
        handle: WorkspaceHandle,
        path: impl Into<Vec<u8>>,
    ) -> Result<(), WorkspaceError> {
        self.prepare_link_search_directory(handle, path.into())?
            .publish(self)
            .map(|_| ())
    }

    /// Registrations keep their first occurrence in insertion order. After
    /// publication, return the actual plan, including any repeated inputs.
    pub fn link_search_paths(&self, handle: WorkspaceHandle) -> Result<&[Vec<u8>], WorkspaceError> {
        let record = self.record(handle)?;
        Ok(match record.state.link_plan() {
            Some(manifest) => &manifest.search_paths,
            None => &record.link_search_paths,
        })
    }

    pub fn sources(&self, handle: WorkspaceHandle) -> Result<&[WorkspaceSource], WorkspaceError> {
        Ok(&self.record(handle)?.sources)
    }

    pub(super) fn prepare_source_files(
        &self,
        handle: WorkspaceHandle,
    ) -> Result<PreparedWorkspaceRead, WorkspaceError> {
        let sources = self.sources(handle)?;
        let files = sources
            .iter()
            .filter(|source| source.kind == WorkspaceSourceKind::File)
            .map(|source| source.name.clone())
            .collect();
        let run_strings = sources
            .iter()
            .filter(|source| source.kind == WorkspaceSourceKind::String)
            .map(|source| source.bytes.clone())
            .collect();
        Ok(PreparedWorkspaceRead {
            reply: CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::SourceFiles {
                files,
                run_strings,
            }),
            reads: self.capture_read_set([WorkspaceRevisionOwner::Sources(handle)])?,
        })
    }

    /// Resolve a workspace source path for FILE message payloads. A relative
    /// path joins the source base, where the build loads it from, so
    /// fully_pathed_filename names the file that is actually compiled.
    fn resolve_message_path(&self, path: &[u8]) -> Result<String, WorkspaceError> {
        let mut path = message_path(path)?;
        if !path.as_os_str().is_empty()
            && path.is_relative()
            && let Some(base) = self.source_base.as_deref().filter(|base| !base.is_empty())
        {
            path = message_path(base)?.join(path);
        }
        Ok(jai_base::path_to_string(&path))
    }
}

impl PreparedWorkspaceInputMutation {
    pub(super) fn publish_borrowed(
        &mut self,
        store: &mut WorkspaceStore,
    ) -> Result<Option<AppliedWorkspaceOperation>, WorkspaceError> {
        match self {
            Self::Source(prepared) => Ok(Some(prepared.admit(store)?.apply())),
            Self::DataSegment(prepared) => Ok(Some(prepared.clone().publish(store)?)),
            Self::GlobalData(prepared) => Ok(Some(prepared.clone().publish(store)?)),
            Self::LinkSearchDirectory(_) => Ok(None),
        }
    }

    pub(super) fn publish(
        self,
        store: &mut WorkspaceStore,
    ) -> Result<AppliedWorkspaceOperation, WorkspaceError> {
        match self {
            Self::Source(prepared) => prepared.publish(store),
            Self::LinkSearchDirectory(prepared) => prepared.publish(store),
            Self::DataSegment(prepared) => prepared.publish(store),
            Self::GlobalData(prepared) => prepared.publish(store),
        }
    }
}

pub(crate) mod link_search;

pub(crate) mod sources;
#[cfg(test)]
mod tests;
pub(super) use link_search::PreparedLinkSearchDirectory;
pub(super) use sources::PreparedSource;
pub use sources::{WorkspaceSource, WorkspaceSourceIndex, WorkspaceSourceKind};
