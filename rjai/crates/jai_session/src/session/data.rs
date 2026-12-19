//! The guest's addressable draft is retained until its issuing activation publishes it.
//! Use the same engine authority for VM tokens and the native image cut.
use std::sync::Arc;

use jai_engine::{
    CompilerIntrinsicResponse, CompilerOperationOutcome, CompilerOperationReply, DataSegmentHandle,
    GlobalDataBacking, PreparedCompilerOperation, WorkspaceHandle, WorkspaceStore,
};
use jai_vm::machine::{
    CleanWorkspaceReply, CompilerBacking, CompilerDataRequestHandle, WorkspaceDataSegment,
    WorkspaceGlobalData, WorkspaceIdentity, WorkspaceOperation,
};

use super::*;

pub(super) struct WorkspaceData {
    store: WorkspaceStore,
    workspace: WorkspaceHandle,
    draft: Option<(CompilerDataRequestHandle, Arc<CompilerBacking>)>,
}

impl WorkspaceData {
    pub(super) fn new(options: &BuildOptions) -> Result<Self, SessionError> {
        let mut store = WorkspaceStore::new();
        let workspace = store.create("Compiler data").map_err(invalid_options)?;
        let mut data = Self {
            store,
            workspace,
            draft: None,
        };
        data.set_options(options)?;
        Ok(data)
    }

    pub(super) fn set_options(&mut self, options: &BuildOptions) -> Result<(), SessionError> {
        self.store
            .set_options(self.workspace, options.clone())
            .map_err(invalid_options)
    }

    // A guest may change the working directory, or replace the scheduler by
    // configuring an empty workspace, before the linker needs this input.
    pub(super) fn add_library_search_directory(&mut self, path: &[u8]) -> Result<(), SessionError> {
        if path.is_empty() {
            return Err(SessionError::Entry(
                "library search directory is empty".into(),
            ));
        }
        let absolute = absolute_path(&host_path(path)?)?;
        self.store
            .add_library_search_directory(self.workspace, jai_base::path_to_bytes(&absolute))
            .map_err(invalid_options)
    }

    pub(super) fn link_search_paths(&self) -> Result<Vec<PathBuf>, SessionError> {
        self.store
            .link_search_paths(self.workspace)
            .map_err(invalid_options)?
            .iter()
            .map(|path| host_path(path))
            .collect()
    }

    pub(super) fn select_argument_conversion_policy(
        &mut self,
    ) -> Result<jai_base::ArgumentConversionPolicy, SessionError> {
        self.store
            .select_argument_conversion_policy(self.workspace)
            .map_err(invalid_options)
    }

    pub(super) fn target(&self) -> Result<jai_semantic_model::FrozenTarget, SessionError> {
        self.store
            .configured_target(self.workspace)
            .map_err(invalid_options)
    }

    pub(super) fn identity(&self) -> WorkspaceIdentity {
        WorkspaceIdentity {
            store: self.store.identity(),
            handle: self.workspace,
        }
    }

    pub(super) fn capture(&self) -> Result<Option<jai_vm::CompilerDataCapture>, SessionError> {
        let capture = jai_vm::CompilerDataCapture::from_workspace(&self.store, self.workspace)
            .map_err(jai_lower_jir::LowerError::from)?;
        Ok((!capture.is_empty() || !capture.sections().is_empty()).then_some(capture))
    }

    fn take(
        &mut self,
        key: CompilerDataRequestHandle,
    ) -> Result<Arc<CompilerBacking>, SessionError> {
        self.draft
            .take_if(|(handle, _)| *handle == key)
            .map(|(_, draft)| draft)
            .ok_or_else(|| SessionError::Entry("missing issued Compiler data backing".into()))
    }

    fn commit(
        &mut self,
        mut op: PreparedCompilerOperation,
    ) -> Result<CompilerOperationReply, SessionError> {
        let CompilerOperationOutcome::Reply(reply) = self
            .store
            .commit_operation(&mut op)
            .map_err(invalid_options)?
        else {
            unreachable!("Compiler data publication does not wait")
        };
        Ok(reply
            .into_parts_for(&self.store)
            .map_err(invalid_options)?
            .0)
    }

    pub(super) fn service(
        &mut self,
        issuer: &jai_vm::machine::WorkspaceRequestIdentity,
        op: WorkspaceOperation,
    ) -> Result<CleanWorkspaceReply, SessionError> {
        if issuer.workspace != Some(self.identity()) {
            return Err(SessionError::Entry("foreign Compiler data issuer".into()));
        }
        let fault = |e: jai_vm::machine::Fault| SessionError::Entry(e.to_string());
        match op {
            WorkspaceOperation::RetainCompilerDataBacking { handle, backing } => {
                if handle.activation != issuer.activation || self.draft.is_some() {
                    return Err(SessionError::Entry(
                        "unexpected Compiler data backing".into(),
                    ));
                }
                self.draft = Some((handle, backing));
                Ok(CleanWorkspaceReply::Unit)
            },
            WorkspaceOperation::AddDataSegment {
                name,
                flags,
                backing,
            } => {
                let draft = self.take(backing)?;
                let op = self
                    .store
                    .prepare_data_segment_operation(
                        self.workspace,
                        name,
                        flags,
                        CompilerBacking::provider(&draft),
                    )
                    .map_err(invalid_options)?;
                let CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::DataSegment {
                    handle,
                    will_be_created,
                }) = self.commit(op)?
                else {
                    unreachable!("segment publication returns a segment")
                };
                // A repeated declaration returns the original, not the unused draft.
                let provider = self
                    .store
                    .data_segment_backing(handle)
                    .map_err(invalid_options)?
                    .expect("guest segment has a backing");
                let token = CompilerBacking::from_provider(provider)
                    .and_then(CompilerBacking::token)
                    .map_err(fault)?;
                Ok(CleanWorkspaceReply::DataSegment {
                    handle: WorkspaceDataSegment {
                        workspace_slot: handle.workspace.slot,
                        workspace_generation: handle.workspace.generation,
                        slot: handle.slot,
                    },
                    will_be_created,
                    token,
                })
            },
            WorkspaceOperation::AddGlobalData {
                flags,
                backing,
                segment,
            } => {
                let draft = self.take(backing)?;
                let segment = segment.map(|s| DataSegmentHandle {
                    workspace: WorkspaceHandle {
                        slot: s.workspace_slot,
                        generation: s.workspace_generation,
                    },
                    slot: s.slot,
                });
                let op = self
                    .store
                    .prepare_global_data_operation(
                        self.workspace,
                        GlobalDataBacking::Addressable(CompilerBacking::provider(&draft)),
                        flags,
                        segment,
                    )
                    .map_err(invalid_options)?;
                let CompilerOperationReply::GlobalData {
                    handle, byte_count, ..
                } = self.commit(op)?
                else {
                    unreachable!("global publication returns a global")
                };
                Ok(CleanWorkspaceReply::GlobalData {
                    handle: WorkspaceGlobalData {
                        workspace_slot: handle.workspace.slot,
                        workspace_generation: handle.workspace.generation,
                        slot: handle.slot,
                    },
                    byte_count,
                    token: draft.token().map_err(fault)?,
                })
            },
            _ => unreachable!("not a Compiler data operation"),
        }
    }
}
