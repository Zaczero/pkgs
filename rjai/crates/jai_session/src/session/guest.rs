//! The clean VM returns owned requests here, with no machine or scheduler
//! borrow outstanding. Only the matching parked task publishes its result.

use jai_comptime_protocol::{CompilerCompletionError, CompilerMessageData, CompilerMessageKind};
use jai_lower_jir::{LowerFacts, TypeSelection};
use jai_vm::machine::{
    BuildOptionsUpdate, CleanWorkspaceReply, WorkspaceDescriptor, WorkspaceOperation,
    WorkspaceRequestIdentity,
};

use super::*;
use crate::ctfe::{CallError, RunStep};
use crate::workspace::SourceText;
use crate::workspace::native_demands::NativeDemands;

/// One snapshot per observed file; reuse the immutable trees already issued
/// to this intercept. No per-node location index or lookup in editable data.
pub(super) struct IssuedSource {
    text: SourceText,
    trees: Vec<jai_codetree::PublishedCodeTree>,
}

impl IssuedSource {
    fn contains(&self, location: &jai_engine::WorkspaceMessageLocation) -> bool {
        self.text.path.as_os_str().as_encoded_bytes() == location.fully_pathed_filename
            && self.trees.iter().any(|pin| {
                let tree = pin.tree();
                tree.nodes.iter().any(|node| {
                    // A revised procedure may contain syntax from another source.
                    tree.source_backing(node.id)
                        .is_some_and(|bytes| std::ptr::eq(bytes, self.text.bytes.as_ref()))
                        && matches!(tree.source_coordinates(node.id), Ok(Some(point))
                        if i64::from(point.start.line) + 1 == location.line_number
                        && i64::from(point.start.column) + 1 == location.character_number)
                })
            })
    }
}

impl LiveWorkspace<'_> {
    /// Freeze one set of exact signatures before issuing any guest trees.
    /// A missing descriptor on a particular root is an ordinary omission;
    /// inability to project the workspace ABI is not an empty selection.
    pub(super) fn release_signatures(&mut self, ctfe: &mut Comptime) -> Result<(), SessionError> {
        let runner = self.runner_mut()?;
        let failed = runner.has_errors();
        let events = runner
            .scheduler
            .workspace_mut()
            .take_signature_events(failed);
        if events.is_empty() {
            return Ok(());
        }
        let roots = self.message_roots(None, events.iter())?;
        let Some(types) = self.prepare_message_types(ctfe, roots)? else {
            return Err(SessionError::Entry(
                "cannot inspect procedure signatures without the workspace Type_Info ABI".into(),
            ));
        };
        let runner = self.runner.as_ref().expect("checking workspace");
        if !runner.has_errors() {
            let world = runner.scheduler.workspace();
            self.pending.extend(events.into_iter().filter(|event| {
                matches!(event, CompilerMessage::Typechecked { facet, .. }
                    if world.checked_event_type(*facet).is_some_and(|ty| types.contains_key(&ty)))
            }));
            self.message_types = Some(types);
        }
        Ok(())
    }

    fn message_roots<'m>(
        &self,
        first: Option<FacetKey>,
        events: impl Iterator<Item = &'m CompilerMessage>,
    ) -> Result<Vec<jai_intern::TypeId>, SessionError> {
        let world = self
            .runner
            .as_ref()
            .ok_or_else(unknown_workspace)?
            .scheduler
            .workspace();
        let facets = first.into_iter().chain(events.filter_map(|m| match m {
            CompilerMessage::Typechecked { facet, .. } => Some(*facet),
            _ => None,
        }));
        let mut seen = jai_base::HashSet::default();
        Ok(facets
            .flat_map(|key| world.checked_event_types(key))
            .filter(|&ty| seen.insert(ty))
            .collect())
    }

    /// Lower selected declaration types together. None means the workspace
    /// ABI isn't ready; ordinary interactive observations allow null types.
    fn prepare_message_types(
        &mut self,
        ctfe: &mut Comptime,
        roots: Vec<jai_intern::TypeId>,
    ) -> Result<Option<Map<jai_intern::TypeId, WorkspaceDescriptor>>, SessionError> {
        let scheduler = &mut self
            .runner
            .as_mut()
            .ok_or_else(unknown_workspace)?
            .scheduler;
        scheduler.workspace_mut().begin_guest_wave();
        if roots.is_empty() {
            return Ok(Some(Map::default()));
        }

        ctfe.workspace = Some(self.data.identity());
        loop {
            let pending = NativeDemands::descriptor_abi(scheduler.workspace());
            if pending.is_empty() {
                break;
            }
            for key in pending {
                scheduler.demand_unpublished(key);
            }
            if !scheduler.drain_pure() {
                // This Preload needs a later effect to supply the ABI.
                return Ok(None);
            }
        }
        let types = scheduler.workspace().reflectable_types(roots);
        if types.is_empty() {
            return Ok(Some(Map::default()));
        }
        let Some((table, _)) =
            ctfe.workspace_descriptors(scheduler.workspace_mut(), TypeSelection::Roots(&types))?
        else {
            return Ok(None);
        };
        if types.len() != table.len() {
            return Err(SessionError::Entry(
                "wrong descriptor count for checked wave".into(),
            ));
        }
        Ok(Some(types.into_iter().zip(table).collect()))
    }
}

impl MultiWorkspaceSession<'_> {
    pub(super) fn service_guest(
        &mut self,
        owner: WorkspaceId,
        mut pending: RunWait,
    ) -> Result<(), SessionError> {
        let identity = &pending.request.identity;
        let activation = identity.activation;
        let mut abort = None;
        let reply = if matches!(
            pending.request.operation,
            WorkspaceOperation::WaitForMessage
        ) {
            match self.poll_subscriptions(activation, Some(owner)) {
                Ok(SubscriptionPoll::Ready(target, message)) => {
                    self.encode_message(target, message)
                },
                Ok(SubscriptionPoll::Pending(target)) => {
                    self.slot_mut(owner)?.waits_on = Some(target);
                    self.live_waits.push_back((owner, pending));
                    return Ok(());
                },
                Ok(SubscriptionPoll::Closed) => Ok(CleanWorkspaceReply::Message(None)),
                Err(error) => Err(error),
            }
        } else {
            let op = std::mem::replace(
                &mut pending.request.operation,
                WorkspaceOperation::WaitForMessage,
            );
            self.dispatch_guest(owner, identity, op, &mut abort)
        };
        // A watched child can terminate the compiler while this activation is
        // waiting for its message. Do not resume the caller with a VM fault or
        // an invented COMPLETE message.
        let reply = match reply {
            Err(error) if error.is_terminal() => return Err(error),
            reply => reply.unwrap_or_else(|error| CleanWorkspaceReply::Fault(error.to_string())),
        };
        self.comptime.check_running()?;
        let slot = WorkspaceSlot::get_mut(&mut self.workspaces, owner)?;
        self.comptime.workspace = Some(slot.data.identity());
        slot.waits_on = None;
        let runner = slot.runner_mut()?;
        match self
            .comptime
            .resume_run(pending, reply, runner.scheduler.workspace_mut())
        {
            RunStep::Waiting(next) => self.live_waits.push_back((owner, next)),
            RunStep::Blocked(key, wait) => {
                // Release host custody so producers in this workspace can run.
                let suspended = runner
                    .scheduler
                    .complete_vm(|world, task| world.park_code(task, key, wait));
                if self.intercepts_by_activation.contains_key(&activation) {
                    slot.parked_intercepts.insert(suspended, activation);
                }
            },
            RunStep::Returned(Err(CallError::Interrupted)) => {
                return Err(SessionError::interrupted());
            },
            RunStep::Returned(Err(CallError::Exited(code))) => {
                return Err(SessionError::exit(code));
            },
            RunStep::Returned(value) => {
                runner.scheduler.complete_vm(|world, task| match abort {
                    // Acknowledging a fatal report makes the VM stop this run.
                    // Publish that failure once, at the report site, not #run.
                    Some(report) => crate::scheduler::Outcome::error(report).into(),
                    None => world.finish_eval(task, value),
                });
                while let Some(target) = self
                    .intercepts_by_activation
                    .get(&activation)
                    .and_then(|set| set.front().copied())
                {
                    self.end_intercept(target)?;
                }
            },
        }
        Ok(())
    }

    pub(super) fn wait_cycle(&self, owner: WorkspaceId, mut target: WorkspaceId) -> bool {
        loop {
            if owner == target {
                return true;
            }
            let Some(next) = self.slot(target).and_then(|slot| slot.waits_on) else {
                return false;
            };
            target = next;
        }
    }

    fn issued_report_source(
        &self,
        activation: ActivationIdentity,
        location: &jai_engine::WorkspaceMessageLocation,
    ) -> Result<Option<SourceText>, SessionError> {
        let mut matches = self
            .intercepts_by_activation
            .get(&activation)
            .into_iter()
            .flatten()
            .filter_map(|target| self.slot(*target)?.intercept.as_ref())
            .flat_map(|intercept| intercept.issued.values())
            .filter(|source| source.contains(location));
        let Some(first) = matches.next() else {
            return Ok(None);
        };
        if matches.any(|source| !first.text.same_snapshot(&source.text)) {
            return Err(SessionError::Entry(
                "ambiguous compiler_report location across workspaces".into(),
            ));
        }
        Ok(Some(first.text.clone()))
    }

    fn destroy_workspace(
        &mut self,
        owner: WorkspaceId,
        id: WorkspaceId,
    ) -> Result<(), SessionError> {
        let slot = self.slot_mut(id)?;
        if id == owner
            || id == WorkspaceId::BUILD
            || slot
                .runner
                .as_ref()
                .is_some_and(|runner| runner.scheduler.vm_parked())
            || slot.intercept.is_some()
        {
            return Err(SessionError::Entry(
                "cannot destroy an executing or intercepted workspace".into(),
            ));
        }
        let closed = ClosedWorkspace {
            identity: slot.data.identity(),
            label: slot.diagnostic_label().cloned(),
            failure: slot.failure.take(),
        };
        self.workspaces[id.index()] = WorkspaceSlot::Destroyed(Box::new(closed));
        Ok(())
    }

    fn dispatch_guest(
        &mut self,
        owner: WorkspaceId,
        identity: &WorkspaceRequestIdentity,
        operation: WorkspaceOperation,
        abort: &mut Option<jai_core::Diag>,
    ) -> Result<CleanWorkspaceReply, SessionError> {
        use CleanWorkspaceReply as Reply;
        use SessionRequest as Request;
        use WorkspaceOperation as Op;
        let activation = identity.activation;
        let workspace_id = |wire| {
            if wire == 0 {
                return Ok(owner);
            }
            u32::try_from(wire)
                .ok()
                .and_then(WorkspaceId::from_public_id)
                .ok_or_else(unknown_workspace)
        };
        // The documented add_build_string selector -1 is operation-specific;
        // never reinterpret negative handles for other Compiler operations.
        let build_string_workspace = |wire| workspace_id(if wire == -1 { 0 } else { wire });
        let request = match operation {
            Op::CommandLine => {
                let arguments = &self.config.arguments;
                return Ok(Reply::CommandLine {
                    user: arguments.user().to_vec(),
                    system: arguments.system.clone(),
                });
            },
            Op::TopLevelCommandLine => {
                return Ok(Reply::ByteLists(self.config.arguments.top_level.to_vec()));
            },
            Op::RemapImport {
                workspace,
                importer,
                name,
                replacement,
            } => {
                let slot = self.slot_mut(workspace_id(workspace)?)?;
                let world = slot.runner_mut()?.scheduler.workspace_mut();
                world.import_remaps.insert((importer, name), replacement);
                return Ok(Reply::Unit);
            },
            Op::ProvideImport {
                workspace,
                message,
                kind,
                payload,
                response_site,
            } => {
                let target = workspace_id(workspace)?;
                let seq = message_sequence(message, target)?;
                self.slot_mut(target)?
                    .runner_mut()?
                    .scheduler
                    .provide_import(seq, kind, payload, response_site)?;
                return Ok(Reply::Unit);
            },
            Op::AddBuildString {
                workspace,
                target: Some(message),
                bytes,
                origin,
            } => {
                let target = build_string_workspace(workspace)?;
                let seq = message_sequence(message, target)?;
                let slot = self.slot_mut(target)?;
                let attachment = slot.attachments.get(&seq).copied().ok_or_else(|| {
                    SessionError::Entry("target must be an issued FILE or IMPORT".into())
                })?;
                let file = slot.admission_runner_mut()?.scheduler.admit(|w| {
                    w.add_build_string(
                        bytes,
                        Some(origin),
                        BuildStringTarget::Attachment(attachment),
                    )
                })?;
                let world = slot.runner_mut()?.scheduler.workspace();
                let unit = world
                    .attachment_file(attachment.0, file)
                    .ok_or_else(unknown_workspace)?;
                slot.reopen(None);
                slot.publish(CompilerMessage::ScopedFile { file, unit });
                return Ok(Reply::Unit);
            },
            Op::CustomLinkComplete {
                workspace,
                exit_code,
            } => {
                self.complete_link(workspace_id(workspace)?, exit_code)?;
                return Ok(Reply::Unit);
            },
            Op::Create { name } => {
                let parent = self.build_options(owner).ok_or_else(unknown_workspace)?;
                let mut options = self
                    .config
                    .build_options_for(&parent.compile_time_command_line);
                options.do_output = true;
                let id = self.create_child(options, WorkspaceInputs::Defaults)?;
                self.slot_mut(id)?.runner_mut()?.diagnostic_workspace =
                    Some(jai_base::DiagnosticWorkspace {
                        number: id.public_id(),
                        name,
                    });
                return Ok(Reply::WorkspaceId(id.public_id().into()));
            },
            Op::SourceFiles => {
                let args = &self.config.arguments;
                return Ok(Reply::SourceFiles {
                    files: args
                        .source_files
                        .as_ref()
                        .expect("invocation inputs captured")
                        .clone(),
                    strings: args.run_strings.clone(),
                });
            },
            Op::SetCheckMode {
                workspace,
                name,
                imported,
                mode,
            } => {
                let check = crate::checks::Check::named(&name).map_err(SessionError::Entry)?;
                let slot = self.slot_mut(workspace_id(workspace)?)?;
                if slot.inputs == WorkspaceInputs::Source || slot.phase.is_some() {
                    return Err(SessionError::Entry(
                        "set check modes before adding source to the workspace".into(),
                    ));
                }
                slot.admission_runner_mut()?
                    .scheduler
                    .workspace_mut()
                    .checks
                    .set(check, mode, imported);
                return Ok(Reply::Unit);
            },
            Op::GetCheckMode {
                workspace,
                name,
                imported,
            } => {
                let check = crate::checks::Check::named(&name).map_err(SessionError::Entry)?;
                let slot = self.slot_mut(workspace_id(workspace)?)?;
                let world = slot.runner_mut()?.scheduler.workspace();
                return Ok(Reply::CheckMode(world.checks.mode(check, imported)));
            },
            Op::SetStatus { workspace, status } => {
                self.slot_mut(workspace_id(workspace)?)?.set_status(status);
                return Ok(Reply::Unit);
            },
            Op::AddLibrarySearchDirectory { workspace, path } => {
                let slot = self.slot_mut(workspace_id(workspace)?)?;
                // Link inputs stay open across the two pre-publication pauses,
                // even though the source runner has already retired.
                if slot.failure.is_some() || (slot.runner.is_none() && slot.emitted.is_none()) {
                    return Err(SessionError::Entry(
                        "workspace link inputs have closed".into(),
                    ));
                }
                slot.data.add_library_search_directory(&path)?;
                return Ok(Reply::Unit);
            },
            Op::ModifyProcedure { workspace, body } => {
                let slot = self.slot_mut(workspace_id(workspace)?)?;
                slot.admission_runner_mut()?
                    .scheduler
                    .admit(|w| w.apply_guest_edit(body))?;
                slot.reopen(Some(CompilationPhase::AllSourceCodeParsed));
                return Ok(Reply::Unit);
            },
            op @ (Op::RetainCompilerDataBacking { .. }
            | Op::AddDataSegment { .. }
            | Op::AddGlobalData { .. }) => {
                let slot = self.slot_mut(owner)?;
                slot.admission_runner_mut()?;
                return slot.data.service(identity, op);
            },
            Op::ArgCount => return Ok(Reply::Count(self.config.arguments.user().len() as u64)),
            Op::Arg { index } => {
                return self
                    .config
                    .arguments
                    .user()
                    .get(index as usize)
                    .cloned()
                    .map(Reply::Bytes)
                    .ok_or_else(|| {
                        SessionError::Entry(
                            "compiler_arg index outside invocation arguments".into(),
                        )
                    });
            },
            Op::Destroy { workspace } => {
                let id = workspace_id(workspace)?;
                self.destroy_workspace(owner, id)?;
                return Ok(Reply::Unit);
            },
            Op::Current => return Ok(Reply::WorkspaceId(owner.public_id().into())),
            Op::BuildOptions { workspace } => Request::GetBuildOptions(workspace_id(workspace)?),
            Op::TypeTable { workspace } => {
                let target = workspace_id(if workspace == -1 { 0 } else { workspace })?;
                if target == owner {
                    return Ok(Reply::CurrentTypeTable);
                }
                return self.observed_type_table(owner, target);
            },
            Op::HostBuildOptions => Request::GetBuildOptions(WorkspaceId::BUILD),
            Op::SetBuildOptions { workspace, options } => match options {
                BuildOptionsUpdate::Replace(mut options) => {
                    let target = workspace_id(workspace)?;
                    // Legacy Jai build scripts often select the fast X64 backend in
                    // Debug. Resolve this request *before* validation and the late
                    // link-only diff. A consumer which branches on frame layout
                    // must see the actual backend, not a fictional X64 emitter.
                    let common = &mut options.commonly_propagated;
                    let legacy = common.backend == jai_engine::Backend::X64
                        && common.cpu_target == jai_engine::CpuTag::X64
                        && common.x64_options == jai_engine::X64Options::default();
                    if legacy {
                        common.backend = jai_engine::Backend::LLVM;
                    }
                    self.set_build_options(target, Box::new(options))?;
                    if legacy && !self.slot_mut(target)?.warned_x64_backend {
                        let world = self
                            .slot_mut(owner)?
                            .runner_mut()?
                            .scheduler
                            .workspace_mut();
                        world.push_diagnostic(jai_core::Diag {
                            location: identity.source_span.map(|span| (span.file, span.range)),
                            message: "using LLVM for the X64 backend request; set backend to .LLVM to select it explicitly".into(),
                            code: "BACKEND",
                            severity: DiagSeverity::Warning,
                            label: None,
                            notes: Vec::new(),
                        });
                        self.slot_mut(target)?.warned_x64_backend = true;
                    }
                    return Ok(Reply::Unit);
                },
                BuildOptionsUpdate::DuringCompile(options) => {
                    Request::SetBuildOptionsDuringCompile {
                        workspace: workspace_id(workspace)?,
                        options,
                    }
                },
            },
            Op::AddBuildFile { workspace, path } => Request::AddBuildFile {
                workspace: workspace_id(workspace)?,
                path: host_path(&path)?,
            },
            Op::AddBuildString {
                workspace,
                target: None,
                bytes,
                origin,
            } => {
                let directory = self
                    .slot_mut(owner)?
                    .runner_mut()?
                    .scheduler
                    .workspace()
                    .build_string_directory(&origin)?;
                self.add_build_string_origin(
                    build_string_workspace(workspace)?,
                    bytes,
                    Some(origin),
                    directory,
                )?;
                return Ok(Reply::Unit);
            },
            Op::BeginIntercept { workspace, flags } => {
                let workspace = workspace_id(workspace)?;
                if owner == WorkspaceId::BUILD
                    && let Some(InvocationRoot::DefaultEntry { file, stock_check }) = self.root
                    && identity.source_span.is_some_and(|span| span.file == file)
                {
                    let target = self.slot_mut(workspace)?;
                    target.invocation_root = true;
                    if stock_check {
                        target
                            .runner_mut()?
                            .scheduler
                            .workspace_mut()
                            .observe_checks(crate::checks::AutomaticCheck::Stock);
                    }
                    self.root = Some(InvocationRoot::DefaultTarget(workspace));
                }
                Request::BeginIntercept {
                    activation,
                    workspace,
                    flags,
                }
            },
            Op::EndIntercept { workspace } => Request::EndIntercept {
                activation,
                workspace: workspace_id(workspace)?,
            },
            Op::Report {
                mode,
                location,
                message,
            } => {
                let location = if let Some(location) = location {
                    let issued = self.issued_report_source(activation, &location)?;
                    let world = self
                        .slot_mut(owner)?
                        .runner_mut()?
                        .scheduler
                        .workspace_mut();
                    Some(world.report_location(&location, issued)?)
                } else {
                    identity.source_span.map(|span| (span.file, span.range))
                };
                if mode == CompilerReportMode::Error {
                    let world = self.slot_mut(owner)?.runner_mut()?.scheduler.workspace();
                    *abort =
                        Some(world.report_diagnostic(location, DiagSeverity::Error, message)?);
                    return Ok(Reply::Unit);
                }
                Request::Report {
                    workspace: owner,
                    mode,
                    location,
                    message,
                }
            },
            other => {
                return Err(SessionError::Entry(format!(
                    "{} is not admitted by the clean session",
                    other.public_name()
                )));
            },
        };
        match self.serve(request)? {
            SessionReply::Unit | SessionReply::Source(_) | SessionReply::Abort => Ok(Reply::Unit),
            SessionReply::BuildOptions(options) => Ok(Reply::BuildOptions {
                command_line: options.compile_time_command_line.clone(),
                options,
            }),
            SessionReply::Workspace(_)
            | SessionReply::Message(_)
            | SessionReply::BodyRevision(_) => {
                unreachable!("handled by distinct transport branches")
            },
        }
    }

    fn observed_type_table(
        &mut self,
        owner: WorkspaceId,
        target: WorkspaceId,
    ) -> Result<CleanWorkspaceReply, SessionError> {
        use CleanWorkspaceReply as Reply;
        let slot = WorkspaceSlot::get_mut(&mut self.workspaces, target)?;
        if let Some(table) = &slot.observed_table {
            return Ok(Reply::TypeTable(Some(table.clone())));
        }
        let checked = matches!(
            slot.phase,
            Some(
                CompilationPhase::TypecheckedAllWeCan
                    | CompilationPhase::AllTargetCodeBuilt
                    | CompilationPhase::PreWriteExecutable
            )
        );
        let scheduler = slot.runner.as_mut().map(|runner| &mut runner.scheduler)
            .or(slot.reflection_runner.as_deref_mut())
            .ok_or_else(|| SessionError::Entry(
                "get_type_table needs an observation at the final checked phase before workspace completion".into(),
            ))?;
        if checked && (scheduler.has_errors() || scheduler.workspace().has_errors()) {
            // A fault aborts the requester before normal child finalization.
            // Keep the child's reports and their exact source spans visible
            // without taking its runner or consuming its diagnostics.
            let world = scheduler.workspace();
            let sources = world.source_texts();
            // Merge in the child's namespace. Final truncation notices belong
            // to the requester, which may have other diagnostics of its own.
            let mut issued = jai_core::DiagSink::default();
            for diag in world.diagnostics().iter().chain(scheduler.diagnostics()) {
                issued.push(diag.clone());
            }
            let mut diagnostics = jai_core::DiagSink::merge_and_sort([issued]);
            let mut budget = crate::diagnostics::ErrorBudget::default();
            diagnostics.retain(|d| budget.admit(d));
            world.add_import_hints(&mut diagnostics);
            self.slot_mut(owner)?
                .runner_mut()?
                .scheduler
                .workspace_mut()
                .retain_foreign_diagnostics(diagnostics, |file| &sources[file.0 as usize]);
            return Err(SessionError::Entry(
                "get_type_table cannot observe a workspace with compilation errors".into(),
            ));
        }
        self.comptime.workspace = Some(slot.data.identity());
        if checked {
            SessionRunner::prepare_reflection(scheduler, &mut self.comptime)?;
        }
        let table = self
            .comptime
            .workspace_descriptors(scheduler.workspace_mut(), TypeSelection::Workspace)?
            .map(|(table, _)| crate::ctfe::single_descriptor(table))
            .transpose()?;
        if checked {
            slot.observed_table = table.clone();
            slot.reflection_runner = None;
        }
        Ok(Reply::TypeTable(table))
    }

    fn encode_message(
        &mut self,
        target: WorkspaceId,
        message: CompilerMessage,
    ) -> Result<CleanWorkspaceReply, SessionError> {
        let slot = WorkspaceSlot::get_mut(&mut self.workspaces, target)?;
        let phase = match message {
            CompilerMessage::Phase(phase) => phase,
            CompilerMessage::Complete { .. } => CompilationPhase::PostWriteExecutable,
            CompilerMessage::Error
            | CompilerMessage::File(_)
            | CompilerMessage::ScopedFile { .. }
            | CompilerMessage::FailedImport { .. }
            | CompilerMessage::Import { .. }
            | CompilerMessage::Typechecked { .. } => {
                slot.phase.unwrap_or(CompilationPhase::AllSourceCodeParsed)
            },
        };
        let sequence = slot.next_message_sequence;
        slot.next_message_sequence = sequence
            .checked_add(1)
            .ok_or_else(|| SessionError::Entry("compiler message sequence exhausted".into()))?;
        let mut data = CompilerMessageData {
            kind: CompilerMessageKind::Uninitialized,
            phase: phase.value(),
            workspace: target.public_id().into(),
            sequence,
            text: Vec::new(),
            location: None,
            payload: Default::default(),
        };
        let mut parts = Vec::new();
        match message {
            CompilerMessage::FailedImport { name, id } => {
                data.kind = CompilerMessageKind::FailedImport;
                data.payload.requested_name = name.as_str().as_bytes().to_vec();
                data.payload.diagnostic_code = b"MISSING_SOURCE".to_vec();
                if let Some(runner) = &mut slot.runner {
                    runner.scheduler.issue_import(id, sequence);
                }
            },
            CompilerMessage::File(file) | CompilerMessage::ScopedFile { file, .. } => {
                let unit = match message {
                    CompilerMessage::ScopedFile { unit, .. } => unit,
                    _ => slot
                        .runner_mut()?
                        .scheduler
                        .workspace()
                        .program_file(file)
                        .ok_or_else(unknown_workspace)?,
                };
                slot.attachments.insert(sequence, (unit, true));
                data.kind = CompilerMessageKind::File;
                let (path, from_a_string) =
                    slot.runner_mut()?.scheduler.workspace().message_file(unit);
                data.payload.from_a_string = from_a_string;
                data.payload.fully_pathed_filename = path.as_os_str().as_encoded_bytes().to_vec();
            },
            CompilerMessage::Import {
                name,
                file,
                kind,
                unit,
            } => {
                slot.attachments.insert(sequence, (unit, false));
                data.kind = CompilerMessageKind::Import;
                let path = slot
                    .runner_mut()?
                    .scheduler
                    .workspace()
                    .source_path(file)
                    .ok_or_else(|| {
                        SessionError::Entry("import message source is no longer available".into())
                    })?;
                data.payload.module_name = name.as_str().as_bytes().to_vec();
                data.payload.module_type = Some(kind);
                data.payload.fully_pathed_filename = path.as_os_str().as_encoded_bytes().to_vec();
            },
            CompilerMessage::Typechecked {
                payload,
                facet,
                declaration,
            } => {
                data.kind = CompilerMessageKind::Typechecked;
                if slot.message_types.is_none() {
                    let roots = slot.message_roots(Some(facet), slot.pending.iter())?;
                    slot.message_types = Some(
                        slot.prepare_message_types(&mut self.comptime, roots)?
                            .unwrap_or_default(),
                    );
                }
                let batch = slot.intercept.as_ref().is_some_and(|intercept| {
                    intercept
                        .flags
                        .contains(jai_comptime_protocol::CompilerInterceptFlags::BATCH_TYPECHECKED)
                });
                let mut current = (payload, facet, declaration);
                loop {
                    let (payload, facet, declaration) = current;

                    let world = slot
                        .runner
                        .as_mut()
                        .ok_or_else(unknown_workspace)?
                        .scheduler
                        .workspace_mut();
                    if let Some(part) = world.issue_guest_code(
                        facet,
                        declaration,
                        *payload,
                        data.workspace,
                        batch,
                        slot.message_types.as_ref().expect("prepared wave"),
                    )? {
                        let (file, text) = world.issued_source(
                            declaration,
                            part.view.load.as_ref().map(|load| load.file),
                        );
                        slot.intercept
                            .as_mut()
                            .expect("delivering a subscribed message")
                            .issued
                            .entry(file)
                            .or_insert_with(|| IssuedSource {
                                text: text.clone(),
                                trees: Vec::new(),
                            })
                            .trees
                            .push(part.graph.primary().clone());
                        parts.push(part);
                    }
                    if !batch {
                        break;
                    }
                    let Some(CompilerMessage::Typechecked {
                        payload,
                        facet,
                        declaration,
                    }) = slot
                        .pending
                        .pop_front_if(|m| matches!(m, CompilerMessage::Typechecked { .. }))
                    else {
                        break;
                    };
                    current = (payload, facet, declaration);
                }
            },
            CompilerMessage::Phase(phase) => {
                data.kind = CompilerMessageKind::Phase;
                if phase == CompilationPhase::AllTargetCodeBuilt
                    && let Some(emitted) = &slot.emitted
                {
                    data.payload
                        .compiler_generated_object_files
                        .clone_from(&emitted.compiler_objects);
                    data.payload
                        .support_object_files
                        .clone_from(&emitted.runtime_objects);
                }
                if let Some(path) = &slot.published {
                    data.payload.executable_name = path.as_os_str().as_encoded_bytes().to_vec();
                }
                if let Some(link) = &slot.custom {
                    data.payload
                        .executable_name
                        .clone_from(&link.inputs.output_path);
                    data.payload
                        .compiler_generated_object_files
                        .clone_from(&link.inputs.compiler_objects);
                    data.payload
                        .support_object_files
                        .clone_from(&link.inputs.runtime_objects);
                    data.payload
                        .user_libraries
                        .clone_from(&link.inputs.archive_inputs);
                    data.payload.set_system_libraries(&link.inputs.libraries);
                }
                data.text = phase.name().as_bytes().to_vec();
            },
            CompilerMessage::Error => data.kind = CompilerMessageKind::Error,
            CompilerMessage::Complete { success } => {
                data.kind = CompilerMessageKind::Complete;
                data.payload.error_code = Some(if success {
                    CompilerCompletionError::None
                } else {
                    CompilerCompletionError::CompilationFailed
                });
            },
        }
        Ok(CleanWorkspaceReply::Message(Some(
            jai_vm::machine::MessageDelivery {
                message: Box::new(data),
                parts,
                storage: std::sync::Arc::downgrade(&slot.messages),
            },
        )))
    }
}

fn message_sequence(
    message: jai_vm::machine::IssuedMessage,
    target: WorkspaceId,
) -> Result<u64, SessionError> {
    match message {
        jai_vm::machine::IssuedMessage::Session {
            workspace,
            sequence,
        } if workspace == i64::from(target.public_id()) => Ok(sequence),
        _ => Err(SessionError::Entry(
            "message belongs to another workspace".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TestRoot(PathBuf);

    impl TestRoot {
        fn new(name: &str) -> Self {
            let path = std::env::temp_dir()
                .canonicalize()
                .unwrap()
                .join(format!("jai-{name}-{}", std::process::id()));
            let mut builder = std::fs::DirBuilder::new();
            #[cfg(unix)]
            std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
            builder.create(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TestRoot {
        fn drop(&mut self) {
            let _cleanup = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn destroying_failed_child_releases_messages_but_preserves_failure() {
        jai_base::run_on_compiler_stack(|| {
            let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../modules");
            let config = SessionConfig {
                module_dirs: vec![root.clone()],
                ..Default::default()
            };
            let mut session =
                MultiWorkspaceSession::open(&root.join("Default_Metaprogram.jai"), &config)
                    .unwrap();
            // Ending a subscription and destroying a sibling without driving
            // it to completion must still cancel its pending inspection.
            let pending = session
                .create_workspace(BuildOptions {
                    output_type: OutputType::NO_OUTPUT,
                    ..Default::default()
                })
                .unwrap();
            session.begin_intercept(pending, 0).unwrap();
            session
                .add_build_string(pending, b"#assert false;".to_vec())
                .unwrap();
            session.end_intercept(pending).unwrap();
            session
                .destroy_workspace(WorkspaceId::BUILD, pending)
                .unwrap();
            session.finish_children().unwrap();

            let child = session.create_workspace(BuildOptions::default()).unwrap();
            let lease = std::sync::Arc::downgrade(&session.slot_mut(child).unwrap().messages);
            let delivery = session
                .encode_message(child, CompilerMessage::Complete { success: false })
                .unwrap();
            assert!(session.destroy_workspace(child, child).is_err());
            session
                .slot_mut(child)
                .unwrap()
                .complete(Err(ChildFailure::Required(SessionError::Entry(
                    "child failure".into(),
                ))));
            session
                .destroy_workspace(WorkspaceId::BUILD, child)
                .unwrap();
            assert!(
                lease.upgrade().is_none(),
                "pending reply kept records alive"
            );
            drop(delivery);
            assert!(lease.upgrade().is_none());
            assert!(session.build_options(child).is_none());
            assert!(
                session
                    .destroy_workspace(WorkspaceId::BUILD, child)
                    .is_err()
            );
            assert!(
                matches!(session.finish_children(), Err(SessionError::Entry(message)) if message == "child failure")
            );
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn retirement_reports_foreign_callback_failure_from_destroyed_workspace() {
        use std::fs;
        use std::io::Write;
        use std::os::fd::AsRawFd;
        use std::os::unix::net::UnixStream;
        use std::time::Duration;

        jai_base::run_on_compiler_stack(|| {
            let root = TestRoot::new("callback-retirement");
            let build_path = root.0.join("build.jai");
            let child_path = root.0.join("child.jai");
            let child_literal =
                jai_parse::quote_string_literal(child_path.as_os_str().as_encoded_bytes());
            let (mut tx, rx) = UnixStream::pair().unwrap();
            let timeout = Some(Duration::from_secs(30));
            tx.set_write_timeout(timeout).unwrap();
            rx.set_read_timeout(timeout).unwrap();

            fs::write(
                &build_path,
                r#"#import "Compiler";
check_child :: () -> bool {
    child := compiler_create_workspace("Late Fault");
    options := get_build_options(child);
    options.output_type = .NO_OUTPUT;
    set_build_options(options, child);
    compiler_begin_intercept(child, .SKIP_ALL);
    add_build_file(CHILD_PATH, child);
    while true {
        m := compiler_wait_for_message();
        if !m || m.workspace != child return false;
        if m.kind != .COMPLETE continue;
        if (cast(*Message_Complete) m).error_code != .NONE return false;
        break;
    }
    compiler_end_intercept(child);
    compiler_destroy_workspace(child);
    compiler_report("before retirement", mode = .WARNING);
    return true;
}
#assert #run check_child();
"#
                .replace("CHILD_PATH", &child_literal),
            )
            .unwrap();
            let source = r#"#import "Atomics";
P :: #import "POSIX";
started: s64;
ratio :: (divisor: s64) -> s64 #expand { return 17 / divisor; }
divide :: no_inline (divisor: s64) -> s64 #no_context { return ratio(divisor); }
entry :: (arg: *void) -> *void #c_call {
    byte: u8;
    // Resolve and exercise read while the child can still serve callback requests.
    if P.read(GATE_FD, *byte, 1) != 1 || byte != 1 return null;
    // Enter the same callee once while its workspace is still available.
    if divide(cast(s64) byte) != 17 return null;
    atomic_write(*started, 1);
    if P.read(GATE_FD, *byte, 1) != 1 || byte != 42 return null;
    divisor := cast(s64) arg;
    quotient := divide(divisor);
    return cast(*void) quotient;
}
launch :: () -> bool {
    deadline, now: P.timespec;
    if P.clock_gettime(.CLOCK_MONOTONIC, *deadline) != 0 return false;
    deadline.tv_sec += 10;
    thread: P.pthread_t;
    if P.pthread_create(*thread, null, entry, null) != 0 return false;
    if P.pthread_detach(thread) != 0 return false;
    while atomic_read(*started) == 0 {
        if P.clock_gettime(.CLOCK_MONOTONIC, *now) != 0 return false;
        if now.tv_sec >= deadline.tv_sec return false;
        P.sched_yield();
    }
    return true;
}
#assert #run launch();
"#
            .replace("GATE_FD", &rx.as_raw_fd().to_string());
            fs::write(&child_path, &source).unwrap();
            tx.write_all(&[1]).unwrap();

            let config = SessionConfig {
                module_dirs: vec![Path::new(env!("CARGO_MANIFEST_DIR")).join("../../modules")],
                ..Default::default()
            };
            let session = MultiWorkspaceSession::open(&build_path, &config).unwrap();
            let result = session.run_scoped(
                |s| {
                    let checked = s.finish_check(WorkspaceId::BUILD)?.require_success()?;
                    assert!(matches!(s.workspaces.as_slice(), [
                        _,
                        WorkspaceSlot::Destroyed(_)
                    ]));
                    s.comptime.check_running()?;
                    // No workspace step after this byte: only retirement can observe the fault.
                    tx.write_all(&[42]).unwrap();
                    Ok(checked)
                },
                Some,
            );
            let error = result.expect_err("retirement accepted a failed foreign callback");
            let SessionError::Terminated(stop) = &error else {
                panic!("expected a callback fault at retirement, got {error:?}");
            };
            assert_eq!(stop.requested_exit(), None);
            let [
                SessionError::Callbacks { diagnostics },
                SessionError::Check(build),
            ] = stop.reports()
            else {
                panic!("expected the callback fault before the build warning, got {stop:?}");
            };
            assert!(
                matches!(build.diagnostics(), [warning] if warning.message == "before retirement")
            );
            let [(diagnostic, Some(owner))] = diagnostics.as_slice() else {
                panic!("expected one owned callback diagnostic, got {diagnostics:?}");
            };
            assert_eq!(owner.number, 2);
            assert_eq!(owner.name, "Late Fault");
            assert_eq!(diagnostic.severity, jai_base::Severity::Error);
            assert!(
                diagnostic.message.contains("foreign-thread callback")
                    && diagnostic.message.contains("integer division by zero"),
                "{diagnostic:?}"
            );
            let fault = diagnostic.location().retained_source().unwrap();
            assert_eq!(
                fault.source().source.path,
                jai_base::path_to_string(&child_path)
            );
            assert_eq!(fault.source().source.source.as_ref(), source.as_bytes());
            let expression = "17 / divisor";
            let start = source.find(expression).unwrap();
            let end = start + expression.len();
            assert_eq!(fault.range(), jai_base::TextRange::new(start, end));
            let [expanded, called, _registration] = diagnostic.notes.as_slice() else {
                panic!("expected only live context and registration: {diagnostic:?}");
            };
            for (note, message, expression) in [
                (expanded, "expanded here", "ratio(divisor)"),
                (called, "called `divide` here", "divide(divisor)"),
            ] {
                assert_eq!(note.message, message);
                let site = note.location().retained_source().unwrap();
                assert_eq!(site.source().source.path, fault.source().source.path);
                assert_eq!(site.source().source.source.as_ref(), source.as_bytes());
                let start = source.find(expression).unwrap();
                assert_eq!(
                    site.range(),
                    jai_base::TextRange::new(start, start + expression.len())
                );
            }
            let registration = diagnostic
                .notes
                .iter()
                .find(|note| note.message == "callback registered here")
                .and_then(|note| note.location().retained_source())
                .expect("retained registration site");
            assert_eq!(
                registration.source().source.path,
                fault.source().source.path
            );
        });
    }

    #[test]
    fn observed_child_import_hints_use_the_child_search_path() {
        use std::fs;

        use jai_core::DiagNoteKind;

        jai_base::run_on_compiler_stack(|| {
            let root = TestRoot::new("child-import-advice");
            let parent_modules = root.0.join("parent");
            let child_modules = root.0.join("child");
            fs::create_dir(&parent_modules).unwrap();
            fs::create_dir(&child_modules).unwrap();
            // The child prepends its root, shadowing the parent's provider.
            fs::write(
                parent_modules.join("Import_Advice_Probe.jai"),
                b"owned_only_by_parent :: () {}",
            )
            .unwrap();
            fs::write(
                child_modules.join("Import_Advice_Probe.jai"),
                b"visible_to_child :: () {}",
            )
            .unwrap();
            let build_path = root.0.join("build.jai");
            fs::write(
                &build_path,
                b"#import \"Compiler\";\n#run { table := get_type_table(2); }",
            )
            .unwrap();
            let child_path = root.0.join("child.jai");
            let child_source = b"parent_case :: () { owned_only_by_parent(); }\n\
                                 child_case :: () { visible_to_child(); }\n";
            fs::write(&child_path, child_source).unwrap();

            let config = SessionConfig {
                module_dirs: vec![
                    parent_modules,
                    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../modules"),
                ],
                ..Default::default()
            };
            let session = MultiWorkspaceSession::open(&build_path, &config).unwrap();
            let report = session
                .run_scoped(
                    |session| {
                        let mut options =
                            session.build_options(WorkspaceId::BUILD).unwrap().clone();
                        options.output_type = OutputType::NO_OUTPUT;
                        options.commonly_propagated.dead_code_elimination =
                            DeadCodeElimination::NONE;
                        options.import_path =
                            vec![child_modules.as_os_str().as_encoded_bytes().to_vec()];
                        let child = session.create_workspace(options)?;
                        assert_eq!(child.public_id(), 2);
                        session.add_build_file(child, &child_path)?;
                        // Do not intercept: intercepted missing names are still
                        // pending at the checked frontier, not issued diagnostics.
                        session.check_to_quiescence(child)?;
                        for symbol in ["owned_only_by_parent", "visible_to_child"] {
                            assert!(session.diagnostics(child)?.any(|diag| {
                                diag.notes.iter().any(|note| {
                                    matches!(note.kind, DiagNoteKind::FindImport { .. })
                                        && note.message == symbol
                                })
                            }));
                        }
                        session.finish_check(WorkspaceId::BUILD)
                    },
                    Some,
                )
                .unwrap();
            assert!(report.diagnostics().iter().any(|diag| {
                diag.message
                    .contains("get_type_table cannot observe a workspace with compilation errors")
            }));
            for (symbol, import_help) in
                [("owned_only_by_parent", false), ("visible_to_child", true)]
            {
                let diag = report
                    .diagnostics()
                    .iter()
                    .find(|diag| diag.message == format!("undeclared name {symbol}"))
                    .expect("retained child diagnostic");
                let (file, range) = diag.location.unwrap();
                assert_eq!(report.source_path(file), Some(child_path.as_path()));
                assert_eq!(report.source_bytes(file), Some(&child_source[..]));
                assert_eq!(
                    &child_source[range.start as usize..range.end as usize],
                    symbol.as_bytes()
                );
                assert_eq!(
                    diag.notes.iter().any(|note| {
                        note.kind == DiagNoteKind::Help
                            && note
                                .message
                                .contains("add `#import \"Import_Advice_Probe\";`")
                    }),
                    import_help,
                    "{diag:?}"
                );
            }
        });
    }

    #[test]
    fn first_type_table_read_after_native_preparation_is_lazy() {
        jai_base::run_on_compiler_stack(|| {
            let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../modules");
            let config = SessionConfig {
                module_dirs: vec![root.clone()],
                ..Default::default()
            };
            let mut session =
                MultiWorkspaceSession::open(&root.join("Default_Metaprogram.jai"), &config)
                    .unwrap();
            let child = session.create_workspace(BuildOptions::default()).unwrap();
            session.begin_intercept(child, 0).unwrap();
            session
                .add_build_string(
                    child,
                    b"Child :: struct { payload: s64; } main :: () {}".to_vec(),
                )
                .unwrap();
            session.check_to_quiescence(child).unwrap();
            let slot = session.slot_mut(child).unwrap();
            assert!(slot.observed_table.is_none());
            assert!(
                !slot
                    .runner_mut()
                    .unwrap()
                    .scheduler
                    .workspace()
                    .reflection_abi_prerequisites()
                    .is_empty()
            );
            let _native = session.native_plan(child).unwrap();
            let slot = session.slot_mut(child).unwrap();
            assert!(slot.runner.is_none() && slot.reflection_runner.is_some());
            slot.set_phase(CompilationPhase::AllTargetCodeBuilt);
            assert!(matches!(
                session
                    .observed_type_table(WorkspaceId::BUILD, child)
                    .unwrap(),
                CleanWorkspaceReply::TypeTable(Some(_))
            ));
            assert!(session.slot_mut(child).unwrap().reflection_runner.is_none());
            session.end_intercept(child).unwrap();
        });
    }
}
