//! Emit source-selected compiler dispatch in the selected execution domain.

use jai_base::DispatchId;
use jai_jir::CompileTimeOp as Op;

use super::*;

// The generated DispatchId constants are the source ABI. Keep the mapping,
// operand order, and enum variant together; never identify a callable by name.
macro_rules! compiler_operations {
    ($( $name:ident $(= $dispatch:ident)? ($($arg:ident),*) => $emit:expr; )*) => {
        /// Compiler operation selected by an admitted declaration, before lowering operands.
        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        pub enum CompilerOperation {
            WriteString,
            WriteStrings,
            DebugBreak,
            ExecutionResource(ExecutionResource),
            CompilerGetVersionInfo,
            CompilerGetTypeTable,
            CompilerAddBuildString,
            /// A checked Code-node projection, not a declaration dispatch.
            CompilerCodeNodeCast { expected: jai_semantic_model::NominalDefinitionIdentity },
            $($name,)*
        }

        impl CompilerOperation {
            /// Translate the generated ABI identity of a **selected** compiler declaration.
            /// Lookup and authentication of that declaration belong to admission/checking.
            pub fn from_dispatch(dispatch: DispatchId) -> Option<Self> {
                Some(match dispatch {
                    jai_base::DISPATCH_COMPILE_TIME_DEBUG_BREAK => Self::DebugBreak,
                    jai_base::DISPATCH_WRITE_STRING => Self::WriteString,
                    jai_base::DISPATCH_WRITE_STRINGS => Self::WriteStrings,
                    jai_base::DISPATCH_GET_TYPE_TABLE => Self::CompilerGetTypeTable,
                    jai_base::DISPATCH_COMPILER_GET_VERSION_INFO => Self::CompilerGetVersionInfo,
                    jai_base::DISPATCH_ADD_BUILD_STRING => Self::CompilerAddBuildString,
                    $($(jai_base::$dispatch => Self::$name,)?) *
                    _ => return None,
                })
            }

            fn value_operands(self, args: &[ValueId]) -> Option<Op> {
                Some(match (self, args) {
                    $((Self::$name, &[$($arg),*]) => $emit,)*
                    _ => return None,
                })
            }
        }
    }
}

// These operations have a native (inactive) result as well as a VM provider.
macro_rules! execution_resources {
    ($( $name:ident = $dispatch:ident ($($arg:ident),*) => $emit:expr; )*) => {
        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        pub enum ExecutionResource {
            $($name,)*
        }
        impl ExecutionResource {
            /// Translate the ABI identity after admission authenticates the source.
            pub fn from_dispatch(dispatch: DispatchId) -> Option<Self> {
                Some(match dispatch {
                    $(jai_base::$dispatch => Self::$name,)*
                    _ => return None,
                })
            }
            fn operation(self, args: &[ValueId]) -> Option<jai_jir::ExecutionResourceOp> {
                Some(match (self, args) {
                    $((Self::$name, &[$($arg),*]) => $emit,)*
                    _ => return None,
                })
            }
        }
    }
}
use jai_jir::ExecutionResourceOp as Resource;
execution_resources! {
    ThreadAcquire = DISPATCH_RUN_THREAD_ACQUIRE (word, nanoseconds) => Resource::ThreadAcquire { word, nanoseconds };
    ThreadRelease = DISPATCH_RUN_THREAD_RELEASE (word, limit) => Resource::ThreadRelease { word, limit };
    ThreadWake = DISPATCH_RUN_THREAD_WAKE (condition, all) => Resource::ThreadWake { condition, all };
    ThreadConditionWait = DISPATCH_RUN_THREAD_CONDITION_WAIT (condition, mutex) => Resource::ThreadConditionWait { condition, mutex };
    ThreadCaller = DISPATCH_RUN_THREAD_CALLER () => Resource::ThreadCaller;
    ThreadStart = DISPATCH_RUN_THREAD_START (thread, entry) => Resource::ThreadStart { thread, entry };
    ThreadJoin = DISPATCH_RUN_THREAD_JOIN (thread, handle, milliseconds) => Resource::ThreadJoin { thread, handle, milliseconds };
    Release = DISPATCH_BASIC_VISUALIZATION_RELEASE_RESOURCE (owner, resource) => Resource::Release { owner, resource };
    Owner = DISPATCH_BASIC_VISUALIZATION_RESOURCE_OWNER () => Resource::Owner;
    ConnectPublisherWriter = DISPATCH_BASIC_VISUALIZATION_CONNECT_WRITER (name) => Resource::ConnectPublisherWriter { name };
    ChannelOpen = DISPATCH_CHANNEL_OPEN (name, extent) => Resource::ChannelOpen { name, extent };
    ChannelStep = DISPATCH_CHANNEL_STEP (owner, resource) => Resource::ChannelStep { owner, resource };
    ChannelAlive = DISPATCH_CHANNEL_ALIVE (owner, resource) => Resource::ChannelAlive { owner, resource };
    ChannelRelease = DISPATCH_CHANNEL_RELEASE (owner, resource, reset) => Resource::ChannelRelease { owner, resource, reset };
    AcquirePublisherGate = DISPATCH_BASIC_VISUALIZATION_ACQUIRE_PUBLISHER_GATE () => Resource::AcquirePublisherGate;
    BeginObservation = DISPATCH_BASIC_BEGIN_OBSERVATION () => Resource::BeginObservation;
    BeginPriorWriteObservation = DISPATCH_BASIC_BEGIN_PRIOR_WRITE_OBSERVATION () => Resource::BeginPriorWriteObservation;
    ObserveRange = DISPATCH_BASIC_OBSERVE_RANGE (scope, address, length, tag) => Resource::ObserveRange { scope, address, length, tag };
    PollObservation = DISPATCH_BASIC_POLL_OBSERVATION (scope) => Resource::PollObservation { scope };
    EndObservation = DISPATCH_BASIC_END_OBSERVATION (scope) => Resource::EndObservation { scope };
}

compiler_operations! {
    CompilerCreateWorkspace = DISPATCH_COMPILER_CREATE_WORKSPACE (name) => Op::CompilerCreateWorkspace { name };
    CompilerDestroyWorkspace = DISPATCH_COMPILER_DESTROY_WORKSPACE (workspace) => Op::CompilerDestroyWorkspace { workspace };
    CompilerCurrentWorkspace = DISPATCH_GET_CURRENT_WORKSPACE () => Op::CompilerCurrentWorkspace;
    CompilerWaitForMessage = DISPATCH_COMPILER_WAIT_FOR_MESSAGE () => Op::CompilerWaitForMessage;
    CompilerArgCount = DISPATCH_COMPILER_ARG_COUNT () => Op::CompilerArgCount;
    CompilerArg = DISPATCH_COMPILER_ARG (index) => Op::CompilerArg { index };
    CompilerGetCommandLineArguments = DISPATCH_COMPILER_GET_COMMAND_LINE_ARGUMENTS () => Op::CompilerGetCommandLineArguments;
    CompilerGetTopLevelCommandLine = DISPATCH_GET_TOPLEVEL_COMMAND_LINE () => Op::CompilerGetTopLevelCommandLine;
    CompilerGetSourceFiles = DISPATCH_COMPILER_GET_SOURCE_FILES () => Op::CompilerGetSourceFiles;
    CompilerGetBasePath = DISPATCH_COMPILER_GET_BASE_PATH () => Op::CompilerGetBasePath;
    CompilerGetBuildOptions = DISPATCH_GET_BUILD_OPTIONS (workspace) => Op::CompilerGetBuildOptions { workspace };
    CompilerGetHostBuildOptions = DISPATCH_GET_HOST_BUILD_OPTIONS () => Op::CompilerGetHostBuildOptions;
    CompilerSetBuildOptions = DISPATCH_SET_BUILD_OPTIONS (options, workspace) => Op::CompilerSetBuildOptions { options, workspace, during_compile: false };
    CompilerSetBuildOptionsDuringCompile = DISPATCH_SET_BUILD_OPTIONS_DC (options, workspace) => Op::CompilerSetBuildOptions { options, workspace, during_compile: true };
    CompilerRejectInput = DISPATCH_COMPILER_REJECT_INPUT (reason, value) => Op::CompilerRejectInput { reason, value };
    CompilerReport = DISPATCH_COMPILER_REPORT (message, location, mode) => Op::CompilerReport { message, location, mode };
    CompilerRemapImport = DISPATCH_REMAP_IMPORT (workspace, importer, name, replacement) => Op::CompilerRemapImport { workspace, importer, name, replacement };
    CompilerProvideImport = DISPATCH_PROVIDE_IMPORT (workspace, message, kind, payload) => Op::CompilerProvideImport { workspace, message, kind, payload };
    CompilerAddBuildFile = DISPATCH_ADD_BUILD_FILE (path, workspace) => Op::CompilerAddBuildFile { path, workspace };
    CompilerAddLibrarySearchDirectory = DISPATCH_COMPILER_ADD_LIBRARY_SEARCH_DIRECTORY (path, workspace) => Op::CompilerAddLibrarySearchDirectory { path, workspace };
    CompilerAddDataSegment = DISPATCH_ADD_DATA_SEGMENT (name, flags) => Op::CompilerAddDataSegment { name, flags };
    CompilerAddGlobalData = DISPATCH_ADD_GLOBAL_DATA (bytes, flags, segment) => Op::CompilerAddGlobalData { bytes, flags, segment };
    CompilerSetCheckMode = DISPATCH_COMPILER_SET_CHECK_MODE (workspace, name, mode, imported) => Op::CompilerSetCheckMode { workspace, name, mode, imported };
    CompilerGetCheckMode = DISPATCH_COMPILER_GET_CHECK_MODE (workspace, name, imported) => Op::CompilerGetCheckMode { workspace, name, imported };
    CompilerSetWorkspaceStatus = DISPATCH_COMPILER_SET_WORKSPACE_STATUS (status, workspace) => Op::CompilerSetWorkspaceStatus { status, workspace };
    CompilerBeginIntercept = DISPATCH_COMPILER_BEGIN_INTERCEPT (workspace, flags) => Op::CompilerBeginIntercept { workspace, flags };
    CompilerEndIntercept = DISPATCH_COMPILER_END_INTERCEPT (workspace) => Op::CompilerEndIntercept { workspace };
    CompilerCustomLinkComplete = DISPATCH_COMPILER_CUSTOM_LINK_COMMAND_IS_COMPLETE (workspace, exit_code) => Op::CompilerCustomLinkComplete { workspace, exit_code };
    CompilerGetCode = DISPATCH_COMPILER_GET_CODE (root, scope) => Op::CompilerGetCode { root, scope };
    CompilerModifyProcedure = DISPATCH_COMPILER_MODIFY_PROCEDURE (workspace, body) => Op::CompilerModifyProcedure { workspace, body };
    CompilerGetNodes = DISPATCH_COMPILER_GET_NODES (code) => Op::CompilerGetNodes { code };
    CompilerCodeToString = DISPATCH_CODE_TO_STRING (code) => Op::CompilerCodeToString { code };
    CompilerCodeNodeLocation = DISPATCH_MAKE_LOCATION (node) => Op::CompilerCodeNodeLocation { node };
    CompilerCodeArgumentExpression (argument) => Op::CompilerCodeArgumentExpression { argument };
    CompilerCodeArgumentName (argument) => Op::CompilerCodeArgumentName { argument };
    CompilerCodeDeclarationNotes (node) => Op::CompilerCodeDeclarationNotes { node };
    CompilerCodeNoteText (note) => Op::CompilerCodeNoteText { note };
}

impl Body<'_, '_, '_> {
    pub(super) fn compiler_call(
        &mut self,
        expr: LocalExprId,
        call: &ResolvedCall,
        proc: jai_check::ProcId,
        selected: CompilerOperation,
        mut values: Arguments,
    ) -> Result<Vec<ValueId>> {
        let native_table = selected == CompilerOperation::CompilerGetTypeTable
            && self.work.stage() == ExecutableStage::Runtime;
        if native_table {
            let current = call.args.first().is_some_and(|argument| {
                let value = match argument.source {
                    ArgSource::DefaultConstant(value) => Some(value),
                    ArgSource::Actual(expr) => self.expression_constant(expr),
                    _ => None,
                };
                value.is_some_and(|value| {
                    matches!(
                        self.work.bridge.inputs.pool.const_view(value),
                        jai_intern::ConstView::I64(-1 | 0) | jai_intern::ConstView::U64(0)
                    )
                })
            });
            if current {
                // The executing image owns this frontier. Keep its canonical
                // descriptors shared with type_info(T) in the same activation.
                let ty = self.checked_type(expr)?;
                let table = self.work.bridge.type_table(ty)?;
                let backend = self.work.bridge.ty(ty)?;
                return Ok(vec![self.builder.append_constant(
                    self.here()?,
                    backend,
                    table,
                    None,
                )?]);
            }
        }
        if native_table {
            return Err(self.unsupported(
                expr,
                "get_type_table requires the current workspace in a native body",
            ));
        }
        if let CompilerOperation::ExecutionResource(selected) = selected {
            let values = complete_arguments(values.slots)?;
            let operation = selected.operation(&values).ok_or(LowerError::InvalidInput(
                "execution-resource operands do not match selected dispatch",
            ))?;
            let returns = self
                .work
                .bridge
                .inputs
                .pool
                .proc_sig(call.signature)
                .returns
                .iter()
                .map(|&ty| self.work.bridge.ty(ty))
                .collect::<LowerResult<smallvec::SmallVec<[_; 2]>>>()?;
            return Ok(self.builder.append_execution_resource(
                self.here()?,
                &returns,
                operation,
                None,
            )?);
        }
        if selected != CompilerOperation::WriteString
            && self.work.stage() != ExecutableStage::CompileTime
        {
            return Err(LowerError::NativeCompilerCall {
                proc,
                fragment: self.frame.checked.fragment,
                span: self.frame.ir.expr_span(expr),
            }
            .into());
        }
        if selected == CompilerOperation::WriteStrings {
            self.pack_call(expr, call, &mut values)?;
        }
        let values = complete_arguments(values.slots)?;
        use CompilerOperation as C;
        let op = match (selected, values.as_slice()) {
            (C::DebugBreak, []) => return self.break_at(expr),
            (C::DebugBreak, &[message]) => Op::AssertionFailed { message },
            (C::WriteString, [text, error]) => return self.write_string(*text, *error),
            (C::WriteStrings, [strings, error]) => {
                return self.write_output(Vec::new(), vec![*strings], *error);
            },
            // The wait itself is #no_context, but the reply may contain
            // resizable lists even when the caller inspects only its kind.
            (C::CompilerWaitForMessage, []) => {
                let bridge = &mut self.work.bridge;
                if self.work.reply_allocator.is_none()
                    && let Some((ty, value)) = bridge
                        .inputs
                        .facts
                        .compiler_reply_allocator()
                        .map_err(LowerError::MissingReadyFacet)?
                {
                    self.work.reply_allocator = Some((bridge.ty(ty)?, bridge.constant(value)?));
                }
                Op::CompilerWaitForMessage
            },
            (C::CompilerGetTypeTable, &[workspace]) => {
                let ty = self.checked_type(expr)?;
                Op::CompilerGetTypeTable {
                    workspace,
                    current: self.work.bridge.type_table(ty)?,
                }
            },
            (C::CompilerGetVersionInfo, &[output]) => {
                // The provider accepts null, so form the address without a null check.
                let ty = self.work.bridge.inputs.pool.proc_sig(call.signature).params[0];
                let TypeView::Pointer { pointee } = self.work.bridge.inputs.pool.type_view(ty)
                else {
                    return Err(invalid("compiler output parameter is not a pointer"));
                };
                let ty = self.work.bridge.ty(pointee)?;
                Op::CompilerGetVersionInfo {
                    out_info: self.builder.append_project_dereference(
                        self.here()?,
                        output,
                        ty,
                        1,
                        None,
                    )?,
                }
            },
            (C::CompilerAddBuildString, &[source, workspace, target]) => {
                let site = jai_ir::ExprRef {
                    fragment: self.frame.checked.fragment,
                    id: expr,
                };
                let origin = self
                    .work
                    .bridge
                    .inputs
                    .facts
                    .compiler_source_origin(site)
                    .ok_or_else(|| {
                        self.unsupported(expr, "add_build_string has no retained source origin")
                    })?;
                Op::CompilerAddBuildString {
                    source,
                    workspace,
                    target,
                    origin: Some(Box::new(origin)),
                }
            },
            (C::CompilerCodeNodeCast { expected }, &[node]) => {
                let expected = expected
                    .code_node_kind()
                    .and_then(|kind| kind.into_code_node_kind())
                    .ok_or(LowerError::InvalidInput(
                        "code-node cast has no admitted schema kind",
                    ))?;
                Op::CompilerCodeNodeCast { node, expected }
            },
            _ => selected
                .value_operands(&values)
                .ok_or(LowerError::InvalidInput(
                    "compiler operation operands do not match selected dispatch",
                ))?,
        };
        let returns = self
            .work
            .bridge
            .inputs
            .pool
            .proc_sig(call.signature)
            .returns
            .as_slice();
        if op.result_count() != returns.len() {
            return Err(invalid("compiler operation ABI result count mismatch"));
        }
        let returns = returns
            .iter()
            .map(|&ty| self.work.bridge.ty(ty))
            .collect::<LowerResult<smallvec::SmallVec<[_; 2]>>>()?;
        let source = if self.work.stage() == ExecutableStage::CompileTime {
            self.retained_position(self.frame.ir.expr_span(expr))?
        } else {
            None
        };
        Ok(self
            .builder
            .append_compile_time_values(self.here()?, &returns, op, source)?)
    }
}
