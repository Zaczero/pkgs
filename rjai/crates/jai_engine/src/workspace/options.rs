//! Per-workspace `Build_Options`: reads and phase-gated, validated publication.

use crate::workspace::operation::{
    AppliedWorkspaceOperation, CompilerOperationReply, OperationCommitReceiptKind,
    PreparedWorkspaceRead,
};
use crate::workspace::publication::{WorkspaceReadSet, WorkspaceRevisionOwner};
use crate::workspace::{PreparedWorkspaceCreation, WorkspaceCreationRole};
use crate::{
    ArgumentConversionPolicy, BuildOptions, CompilerIntrinsicResponse, FIRST_WORKSPACE_NAME,
    WorkspaceError, WorkspaceHandle, WorkspaceStore,
};

#[derive(Debug)]
pub(super) enum PreparedOptionsMutation {
    Replace {
        workspace: WorkspaceHandle,
        options: Box<crate::build_options::PublishedBuildOptions>,
        reads: WorkspaceReadSet,
    },
    CommandLine {
        user: Vec<Vec<u8>>,
        system: Vec<Vec<u8>>,
        top_level: Vec<Vec<u8>>,
        host_command_line: Option<(WorkspaceHandle, Vec<Vec<u8>>)>,
        reads: WorkspaceReadSet,
    },
}

#[derive(Debug)]
pub(super) enum PreparedHostBuildOptions {
    Read(PreparedWorkspaceRead),
    Ensure {
        creation: Box<PreparedWorkspaceCreation>,
        reply: CompilerOperationReply,
        command_line_reads: WorkspaceReadSet,
    },
}

impl WorkspaceStore {
    pub(super) fn validate_attachment_options(
        &self,
        workspace: WorkspaceHandle,
        options: &crate::build_options::PublishedBuildOptions,
    ) -> Result<(), WorkspaceError> {
        let record = self.record(workspace)?;
        if record.options.target().cache_key() != options.target().cache_key()
            && let Some(source) = record
                .sources
                .iter()
                .find(|source| source.destination != jai_base::WorkspaceSourceDestination::Program)
        {
            return Err(WorkspaceError::SourceAttachmentInvalidated {
                destination: source.destination,
                origin: source.origin.clone().map(Box::new),
            });
        }
        Ok(())
    }

    pub(crate) fn validate_options_admission(
        &self,
        handle: WorkspaceHandle,
    ) -> Result<(), WorkspaceError> {
        let state = &self.record(handle)?.state;
        let phase = state.phase();
        if !state.accepts_options_update() {
            return Err(WorkspaceError::InvalidPhase {
                phase,
                requested: phase,
            });
        }
        Ok(())
    }

    pub fn options(&self, handle: WorkspaceHandle) -> Result<BuildOptions, WorkspaceError> {
        Ok(self.record(handle)?.options.values().clone())
    }

    /// Select the call-argument conversion policy once for semantic analysis.
    /// Later reads retain this value because changing it would invalidate
    /// already-checked calls in the same workspace.
    pub fn select_argument_conversion_policy(
        &mut self,
        handle: WorkspaceHandle,
    ) -> Result<ArgumentConversionPolicy, WorkspaceError> {
        let policy = ArgumentConversionPolicy::from_enabled(
            self.record(handle)?
                .options
                .commonly_propagated
                .enable_auto_dereference,
        );
        if !self.record(handle)?.argument_conversion_policy_selected {
            self.preflight_commits(1)?;
            let revisions =
                self.plan_revision_updates([WorkspaceRevisionOwner::Options(handle)])?;
            self.record_mut(handle)?.argument_conversion_policy_selected = true;
            revisions.apply(self);
            self.commit();
        }
        Ok(policy)
    }

    fn build_options_reply(
        &self,
        workspace: WorkspaceHandle,
    ) -> Result<CompilerOperationReply, WorkspaceError> {
        let options = Box::new(self.options(workspace)?);
        let (mut command_line, system) = self.command_line_arguments();
        command_line.extend(system);
        Ok(CompilerOperationReply::BuildOptions {
            options,
            command_line,
        })
    }

    pub fn set_options(
        &mut self,
        handle: WorkspaceHandle,
        options: BuildOptions,
    ) -> Result<(), WorkspaceError> {
        self.prepare_options_replacement(handle, options)?
            .publish(self)
            .map(|_| ())
    }

    pub(super) fn prepare_options_replacement(
        &self,
        workspace: WorkspaceHandle,
        options: BuildOptions,
    ) -> Result<PreparedOptionsMutation, WorkspaceError> {
        let record = self.record(workspace)?;
        if record.argument_conversion_policy_selected
            && options.commonly_propagated.enable_auto_dereference
                != record.options.commonly_propagated.enable_auto_dereference
        {
            return Err(WorkspaceError::ArgumentConversionPolicyFrozen);
        }
        self.validate_options_admission(workspace)?;
        let options = Box::new(crate::build_options::PublishedBuildOptions::admit(options)?);
        self.validate_attachment_options(workspace, &options)?;
        self.next_revision(WorkspaceRevisionOwner::Options(workspace))?;
        let reads = self.capture_read_set([
            WorkspaceRevisionOwner::OptionsAdmission(workspace),
            WorkspaceRevisionOwner::Options(workspace),
        ])?;
        Ok(PreparedOptionsMutation::Replace {
            workspace,
            options,
            reads,
        })
    }

    pub(super) fn prepare_command_line_update(
        &self,
        user: Vec<Vec<u8>>,
        system: Vec<Vec<u8>>,
        top_level: Vec<Vec<u8>>,
    ) -> Result<PreparedOptionsMutation, WorkspaceError> {
        let host = self.host();
        let mut owners = vec![WorkspaceRevisionOwner::HostWorkspace];
        let host_command_line = if let Some(host) = host {
            self.validate_options_admission(host)?;
            owners.push(WorkspaceRevisionOwner::OptionsAdmission(host));
            Some((host, user.clone()))
        } else {
            None
        };
        self.next_revision(WorkspaceRevisionOwner::CommandLine)?;
        if let Some((host, _)) = &host_command_line {
            self.next_revision(WorkspaceRevisionOwner::Options(*host))?;
        }
        let reads = self.capture_read_set(owners)?;
        Ok(PreparedOptionsMutation::CommandLine {
            user,
            system,
            top_level,
            host_command_line,
            reads,
        })
    }

    pub(super) fn prepare_build_options_read(
        &self,
        workspace: WorkspaceHandle,
    ) -> Result<PreparedWorkspaceRead, WorkspaceError> {
        let reads = self.capture_read_set([
            WorkspaceRevisionOwner::Options(workspace),
            WorkspaceRevisionOwner::CommandLine,
        ])?;
        Ok(PreparedWorkspaceRead {
            reply: self.build_options_reply(workspace)?,
            reads,
        })
    }

    pub(super) fn prepare_host_build_options(
        &self,
    ) -> Result<PreparedHostBuildOptions, WorkspaceError> {
        if let Some(host) = self.host() {
            return Ok(PreparedHostBuildOptions::Read(PreparedWorkspaceRead {
                reply: self.build_options_reply(host)?,
                reads: self.capture_read_set([
                    WorkspaceRevisionOwner::HostWorkspace,
                    WorkspaceRevisionOwner::Options(host),
                    WorkspaceRevisionOwner::CommandLine,
                ])?,
            }));
        }

        let (mut command_line, system) = self.command_line_arguments();
        command_line.extend(system);
        let creation = self
            .prepare_workspace_creation(FIRST_WORKSPACE_NAME, WorkspaceCreationRole::EnsureHost)?;
        let options = Box::new(creation.options.values().clone());
        Ok(PreparedHostBuildOptions::Ensure {
            creation: Box::new(creation),
            reply: CompilerOperationReply::BuildOptions {
                options,
                command_line,
            },
            command_line_reads: self.capture_read_set([WorkspaceRevisionOwner::CommandLine])?,
        })
    }

    pub(super) fn prepare_command_line_read(
        &self,
    ) -> Result<PreparedWorkspaceRead, WorkspaceError> {
        let (user, system) = self.command_line_arguments();
        Ok(PreparedWorkspaceRead {
            reply: CompilerOperationReply::Intrinsic(
                CompilerIntrinsicResponse::CommandLineArguments { user, system },
            ),
            reads: self.capture_read_set([WorkspaceRevisionOwner::CommandLine])?,
        })
    }
}

impl PreparedOptionsMutation {
    pub(super) fn publish(
        self,
        store: &mut WorkspaceStore,
    ) -> Result<AppliedWorkspaceOperation, WorkspaceError> {
        match self {
            Self::Replace {
                workspace,
                options,
                reads,
            } => {
                reads.validate(store)?;
                store.preflight_commits(1)?;
                let revisions =
                    store.plan_revision_updates([WorkspaceRevisionOwner::Options(workspace)])?;
                store.record_mut(workspace)?.options = *options;
                let revisions = revisions.apply(store);
                store.commit();
                Ok(AppliedWorkspaceOperation {
                    reply: CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Unit),
                    receipt: OperationCommitReceiptKind::Applied(revisions),
                })
            },
            Self::CommandLine {
                user,
                system,
                top_level,
                host_command_line,
                reads,
            } => {
                reads.validate(store)?;
                let commits = 1 + u64::from(host_command_line.is_some());
                store.preflight_commits(commits)?;
                let mut owners = vec![WorkspaceRevisionOwner::CommandLine];
                if let Some((workspace, _)) = &host_command_line {
                    owners.push(WorkspaceRevisionOwner::Options(*workspace));
                }
                let revisions = store.plan_revision_updates(owners)?;
                if let Some((workspace, command_line)) = host_command_line {
                    store
                        .record_mut(workspace)?
                        .options
                        .set_compile_time_command_line(command_line);
                }
                store.command_line_user = user;
                store.command_line_system = system;
                store.command_line_top_level = top_level;
                let revisions = revisions.apply(store);
                for _ in 0..commits {
                    store.commit();
                }
                Ok(AppliedWorkspaceOperation {
                    reply: CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::Unit),
                    receipt: OperationCommitReceiptKind::Applied(revisions),
                })
            },
        }
    }
}
