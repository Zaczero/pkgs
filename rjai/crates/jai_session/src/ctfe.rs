//! Serial VM custody. Run certified calls and handle output locally; workspace
//! operations detach to the coordinator and resume the original activation.

mod callbacks;
mod code;
pub(crate) mod fault_context;
use std::io::Write;
use std::sync::Arc;

pub use callbacks::Termination;
pub(crate) use code::CodeWait;
use code::ModifyOutputs;
use jai_check::{CheckWorld, RunResult};
use jai_comptime_protocol::{HostEffectRequest, HostEffectResult};
use jai_intern::{AggregateConst, ConstId, ConstView, InternPool, PolyArg, TypeId, TypeView};
use jai_jir::{CertifiedJirProgram, JirRootKind};
use jai_lower_jir::ResultTypes;
use jai_module_libraries::ProviderInputs;
use jai_semantic_model::{ConstantValue, TargetSpec};
use jai_vm::machine::{
    CleanWorkspaceReply, ExecutableInputProduct, Fault, LoaderOutput, Machine, Outcome,
    PublishedConstant, PublishedResults, RawReturn, WorkspaceDescriptor, WorkspaceStepOutcome,
    WorkspaceYield,
};

pub(crate) fn single_descriptor(
    mut values: Vec<WorkspaceDescriptor>,
) -> Result<WorkspaceDescriptor, crate::SessionError> {
    match values.pop() {
        Some(value) if values.is_empty() => Ok(value),
        _ => Err(crate::SessionError::Entry(
            "expected one workspace descriptor".into(),
        )),
    }
}

pub(crate) struct PreparedEntries {
    pub program: Arc<CertifiedJirProgram>,
    pub data: jai_lower_jir::TypeRemap,
    pub remaining: usize,
}

// Only materialize an execution for a session that reaches the VM. Across
// workspace switches the creator and the foreground budget stay the same.
struct SessionVm {
    machine: Machine,
    budget: jai_vm::VmExecutionBudget,
}

pub(crate) struct Comptime {
    vm: Option<Box<SessionVm>>,
    options: jai_vm::CompileTimeExecutionOptions,
    pub(crate) workspace: Option<jai_vm::machine::WorkspaceIdentity>,
    provider_inputs: Arc<ProviderInputs>,
    hosted_arguments: Arc<[Vec<u8>]>,
    returned_views: u64,
    data_roots: crate::scheduler::Map<
        String,
        (Arc<CertifiedJirProgram>, jai_semantic_model::DataImageRoot),
    >,
    #[cfg(feature = "compiler-wait-fixture")]
    pub(crate) fixture_program: std::sync::Weak<CertifiedJirProgram>,
    pub(crate) yield_workspace: bool,
    /// Once the VM observes an authored process exit, the invocation cannot
    /// resume a parked activation or begin another workspace.
    pub(crate) exit: Option<i32>,
}

pub(crate) struct RunWait {
    pub request: Box<WorkspaceYield>,
    types: smallvec::SmallVec<[TypeId; 2]>,
    remap: ResultTypes,
}

pub(crate) enum RunStep {
    Returned(Result<Box<[RunResult]>, CallError>),
    Waiting(RunWait),
    Blocked(jai_check::FacetKey, Box<CodeWait>),
}

pub(crate) enum CallError {
    Fault(Fault),
    Exited(i32),
    Interrupted,
}

impl From<Fault> for CallError {
    fn from(error: Fault) -> Self {
        if matches!(
            error.kind,
            jai_vm::machine::FaultKind::Terminated(
                jai_vm::machine::ExecutionTermination::CallbackFailed
            )
        ) {
            Self::Interrupted
        } else {
            Self::Fault(error)
        }
    }
}

impl From<String> for CallError {
    fn from(error: String) -> Self {
        Self::Fault(Fault::new(error))
    }
}

impl From<&str> for CallError {
    fn from(error: &str) -> Self {
        Self::Fault(Fault::new(error))
    }
}

/// How a pre-hook row is published after the hook mutates its local. The
/// local's ABI type alone cannot distinguish a captured Type value from
/// a type binding (including the type of a runtime `$$` argument).
pub(crate) enum ModifyBinding {
    Constant(TypeId),
    Type,
    OpenType,
}

pub(crate) enum ModifyResult {
    Accepted(Vec<PolyArg>),
    Rejected(Box<str>),
    Blocked(jai_check::FacetKey, Box<CodeWait>),
}

enum PreparedProduct<'a> {
    Ready {
        machine: &'a mut Machine,
        product: jai_vm::machine::CompileTimeEntry,
        budget: Option<&'a jai_vm::VmExecutionBudget>,
    },
    Exited(Outcome),
}

impl Comptime {
    pub(crate) fn new(config: &crate::SessionConfig) -> Self {
        Self {
            vm: None,
            workspace: None,
            provider_inputs: Arc::clone(&config.provider_inputs),
            hosted_arguments: Arc::clone(&config.arguments.top_level),
            options: config.ctfe.clone(),
            returned_views: 0,
            data_roots: crate::scheduler::Map::default(),
            #[cfg(feature = "compiler-wait-fixture")]
            fixture_program: Default::default(),
            yield_workspace: false,
            exit: None,
        }
    }

    pub(crate) fn working_machine(&self) -> Option<&Machine> {
        self.vm.as_ref().map(|vm| &vm.machine)
    }

    pub(crate) fn baked_global(
        &self,
        owner: jai_semantic_model::MetadataOwnerId,
        symbol: &str,
    ) -> Result<Option<jai_vm::machine::MachineValue>, jai_lower_jir::LowerError> {
        let Some((program, root)) = self
            .data_roots
            .get(&jai_lower_jir::ctfe_global_symbol(owner, symbol))
        else {
            return Ok(None);
        };
        self.working_machine()
            .expect("placed root has a machine")
            .loaded_data_projection(Arc::clone(program), root)
            .map(Some)
            .map_err(|error| {
                jai_vm::DataImageError::InvalidValue {
                    path: symbol.into(),
                    message: error.to_string(),
                }
                .into()
            })
    }

    pub(crate) fn call(
        &mut self,
        program: CertifiedJirProgram,
        target: TargetSpec,
        types: smallvec::SmallVec<[TypeId; 2]>,
        world: &mut crate::workspace::Workspace,
        data: &jai_lower_jir::TypeRemap,
    ) -> RunStep {
        let stopped = self.enter(
            Arc::new(program),
            target,
            None,
            &[],
            data,
            (world, self.yield_workspace),
        );
        self.run_stop(stopped, types, data.result_types(), world)
    }

    pub(crate) fn call_entry(
        &mut self,
        batch: &PreparedEntries,
        facet: jai_check::FacetKey,
        target: TargetSpec,
        types: smallvec::SmallVec<[TypeId; 2]>,
        world: &mut crate::workspace::Workspace,
    ) -> RunStep {
        let entry = batch.data.entry(facet).expect("member of prepared batch");
        let stopped = self.enter(
            Arc::clone(&batch.program),
            target,
            Some(entry),
            &[],
            &batch.data,
            (world, self.yield_workspace),
        );
        self.run_stop(stopped, types, batch.data.result_types(), world)
    }

    pub(crate) fn resume_run(
        &mut self,
        pending: RunWait,
        reply: CleanWorkspaceReply,
        world: &mut crate::workspace::Workspace,
    ) -> RunStep {
        let vm = self
            .vm
            .as_mut()
            .expect("request belongs to the session machine");
        let budget = Some(&vm.budget);
        let stopped = world
            .measure_comptime_vm(&mut vm.machine, |machine| {
                machine.resume_workspace(pending.request.continuation, reply, budget)
            })
            .and_then(|stopped| Self::serve_output(&mut vm.machine, stopped, budget, world));
        self.run_stop(stopped, pending.types, &pending.remap, world)
    }

    fn report_warnings(&mut self, world: &mut crate::workspace::Workspace) {
        let Some(vm) = &mut self.vm else {
            return;
        };
        for (site, message) in vm.machine.drain_warnings() {
            world.report_vm_warning(site, message);
        }
    }

    pub(crate) fn run_stop(
        &mut self,
        stopped: Result<WorkspaceStepOutcome, Fault>,
        types: smallvec::SmallVec<[TypeId; 2]>,
        remap: &ResultTypes,
        world: &mut crate::workspace::Workspace,
    ) -> RunStep {
        let stopped = self.serve_code(stopped, world);
        self.report_warnings(world);
        let stopped = match stopped {
            Ok(stopped) => stopped,
            Err((key, read)) => {
                return RunStep::Blocked(
                    key,
                    Box::new(CodeWait::Eval {
                        read,
                        types,
                        remap: remap.clone(),
                    }),
                );
            },
        };
        match stopped {
            Ok(WorkspaceStepOutcome::Workspace(request)) => RunStep::Waiting(RunWait {
                request,
                types,
                remap: remap.clone(),
            }),
            Ok(WorkspaceStepOutcome::Vm(outcome)) => {
                RunStep::Returned(self.returned(outcome).and_then(|raw| {
                    self.decode_return(raw, &types, remap, world)
                        .map_err(Into::into)
                }))
            },
            Err(error) => RunStep::Returned(Err(error.into())),
        }
    }

    fn decode_return(
        &mut self,
        raw: RawReturn,
        types: &[TypeId],
        remap: &ResultTypes,
        world: &mut crate::workspace::Workspace,
    ) -> Result<Box<[RunResult]>, String> {
        let mut raw = raw;
        if raw.len() != types.len() {
            return Err("#run returned a different number of values than its signature".into());
        }
        let Some(PublishedResults::Values(values)) = raw.take_publication() else {
            return Err("#run did not publish its results".into());
        };
        let context = ResultContext {
            raw: &raw,
            remap,
            strings: None,
        };
        let mut values = values.into_iter();
        types
            .iter()
            .enumerate()
            .map(|(index, &ty)| {
                let result = values.next().ok_or("missing #run result")?;
                let value = self
                    .intern_result(world, ty, result, &context)
                    .map_err(|error| format!("#run result {}: {error}", index + 1))?;
                Ok(RunResult { ty, value })
            })
            .collect()
    }

    // Only the source declaration assigns a nominal TypeId to a publication.
    // Physical layout and data validity have already been checked by the VM.
    fn intern_result(
        &mut self,
        world: &mut crate::workspace::Workspace,
        ty: TypeId,
        result: PublishedConstant,
        context: &ResultContext<'_>,
    ) -> Result<ConstId, String> {
        use PublishedConstant as Value;
        let pool = world.pool();
        let storage = pool.representation(ty);
        let view = pool.type_view(storage);
        let mismatch = "returned value differs from its declared type";
        let elements: Box<[ConstId]> = match result {
            Value::Scalar { bytes, width } => {
                let repr = match view {
                    TypeView::Nominal(id) => world
                        .aggregate_shape(id)
                        .ok()
                        .and_then(|s| s.backing)
                        .ok_or(mismatch)?,
                    _ => storage,
                };
                return decode_scalar(pool, repr, &bytes[..usize::from(width)]);
            },
            Value::NonNullPointer | Value::InputPointer(_) => {
                if let Value::InputPointer(allocation) = result
                    && matches!(view, TypeView::Pointer {
                        pointee: TypeId::U8 | TypeId::S8
                    })
                    && let Some(strings) = context.strings
                    && let Some(machine) = self.working_machine()
                    && let Some(id) = strings.resolve(machine, allocation)
                {
                    return Ok(id);
                }
                return Err(format!(
                    "cannot use a compile-time address as a `{}` constant",
                    pool.display_type(ty)
                ));
            },
            Value::Type(value) => {
                let denoted = context
                    .returned_type(world, value.as_deref())?
                    .ok_or("returned Type has no certified value")?;
                return Ok(pool.intern_const(ConstView::Type(denoted)));
            },
            Value::Code(value) => {
                return Ok(match value {
                    Some(pin) => world.retain_returned_code(*pin),
                    None => ConstId::NULL,
                });
            },
            Value::Procedure(reference) => {
                let TypeView::Procedure(signature) = view else {
                    return Err(mismatch.into());
                };
                return match reference {
                    Some(reference) => world
                        .lower_inputs()
                        .retain_procedure(&reference, signature)
                        .map_err(|e| e.to_string()),
                    None => Ok(ConstId::NULL),
                };
            },
            Value::Text(bytes) => return Ok(pool.intern_const(ConstView::Bytes(&bytes))),
            Value::CompilerBytes {
                symbol,
                offset,
                count,
            } => {
                return Ok(pool.intern_const(ConstView::CompilerBytes(
                    &jai_intern::consts::CompilerByteView {
                        symbol: jai_core::SymId::intern(&symbol),
                        offset,
                        count,
                    },
                )));
            },
            Value::Overlay => return Ok(ConstId::VOID),
            Value::Marker => {
                if !matches!(view, TypeView::Void) {
                    return Err(mismatch.into());
                }
                // The only value of this type is its empty storage. Unlike the
                // VOID sentinel, this typed constant can be lowered as a value.
                return Ok(pool.intern_const(ConstView::Default(ty)));
            },
            Value::Struct(fields) => {
                let shape = record_fields(world, ty)?;
                return self.intern_record(world, ty, &shape, fields, context);
            },
            Value::Fixed(fields) => {
                let TypeView::FixedArray { elem, len } = view else {
                    return Err(mismatch.into());
                };
                if len != fields.len() as u64 {
                    return Err(mismatch.into());
                }
                let elements = fields
                    .into_vec()
                    .into_iter()
                    .map(|field| self.intern_result(world, elem, field, context))
                    .collect::<Result<_, _>>()?;
                return Ok(world
                    .pool()
                    .intern_const(ConstView::Aggregate(&AggregateConst { ty, elements })));
            },
            Value::Bytes(bytes) => bytes.into_iter().map(|b| pool.intern_byte(b)).collect(),
            Value::Strings(strings) => strings
                .iter()
                .map(|bytes| pool.intern_const(ConstView::Bytes(bytes)))
                .collect(),
            Value::Records(rows) => {
                let TypeView::Slice { elem } = view else {
                    return Err(mismatch.into());
                };
                let shape = record_fields(world, elem)?;
                rows.into_iter()
                    .enumerate()
                    .map(|(index, row)| {
                        self.intern_record(world, elem, &shape, row, context)
                            .map_err(|e| format!("record {index}: {e}"))
                    })
                    .collect::<Result<_, _>>()?
            },
            Value::Unsupported => {
                return Err(format!(
                    "unsupported #run result type {}",
                    pool.display_type(ty)
                ));
            },
        };
        let pool = world.pool();
        let TypeView::Slice { elem } = pool.type_view(pool.representation(ty)) else {
            return Err(mismatch.into());
        };
        let backing = pool.intern_type(TypeView::FixedArray {
            elem,
            len: elements.len() as u64,
        });
        let empty = elements.is_empty();
        let backing = pool.intern_const(ConstView::Aggregate(&AggregateConst {
            ty: backing,
            elements,
        }));
        if empty {
            return Ok(backing);
        }
        // Equal payloads from independent publications are not writable aliases.
        self.returned_views += 1;
        Ok(pool.intern_const(ConstView::LiteralView(
            &jai_intern::consts::LiteralReference {
                ty,
                backing,
                owner: jai_intern::consts::ViewOwner::Returned(self.returned_views),
            },
        )))
    }

    fn intern_record(
        &mut self,
        world: &mut crate::workspace::Workspace,
        ty: TypeId,
        fields: &[TypeId],
        values: Box<[PublishedConstant]>,
        context: &ResultContext<'_>,
    ) -> Result<ConstId, String> {
        if fields.len() != values.len() {
            return Err(
                "returned aggregate has a different number of fields than its declaration".into(),
            );
        }
        let elements = fields
            .iter()
            .zip(values.into_vec())
            .map(|(&field, value)| self.intern_result(world, field, value, context))
            .collect::<Result<_, _>>()?;
        Ok(world
            .pool()
            .intern_const(ConstView::Aggregate(&AggregateConst { ty, elements })))
    }

    /// Materialize the selected workspace's already-checked descriptors in
    /// the same memory world as the parked caller, without running user code.
    pub(crate) fn workspace_descriptors(
        &mut self,
        world: &mut crate::workspace::Workspace,
        selection: jai_lower_jir::TypeSelection<'_>,
    ) -> Result<Option<(Vec<WorkspaceDescriptor>, ResultTypes)>, crate::SessionError> {
        let Some(info) = world.checked_type_info_abi() else {
            // A new workspace need not have indexed or checked Preload yet.
            return Ok(None);
        };
        let (program, remap) = world
            .prepare_ctfe(|inputs, publisher| {
                jai_lower_jir::prepare_type_table(inputs, info, selection, publisher)
            })
            .map_err(|error| match error {
                error
                    if matches!(selection, jai_lower_jir::TypeSelection::Workspace)
                        && let Some((key, _)) = error.missing_facets() =>
                {
                    crate::SessionError::Entry(format!(
                        "get_type_table cannot reflect an unchecked dependency: {}",
                        crate::scheduler::Executor::facet_label(world, key)
                    ))
                },
                error => error.into(),
            })?;
        let table = self
            .prepare_product(Arc::new(program), world.target_spec(), None, &remap, None)
            .and_then(|prepared| match prepared {
                PreparedProduct::Ready {
                    machine,
                    product,
                    budget,
                } => machine.workspace_descriptors(product.into_inputs(), budget),
                PreparedProduct::Exited(_) => Err(Fault::new(
                    "workspace descriptor preparation cannot exit Jai",
                )),
            })
            .map_err(|error| crate::SessionError::Entry(error.to_string()))?;
        Ok(Some((table, remap.result_types().clone())))
    }

    // Reflection can reach globals and callable relocations just like an
    // activation. Share their preparation, not the execution of the root.
    fn prepare_product(
        &mut self,
        program: Arc<CertifiedJirProgram>,
        target: TargetSpec,
        selected: Option<&jai_jir::ExecutableBodyKey>,
        data: &jai_lower_jir::TypeRemap,
        output: Option<LoaderOutput>,
    ) -> Result<PreparedProduct<'_>, Fault> {
        let JirRootKind::Program { entry } = program.root_kind() else {
            return Err(Fault::new("compile-time product has no program entry"));
        };
        let entry = selected.unwrap_or(entry).clone();
        let product = ExecutableInputProduct::new(program.clone(), None, target, None, entry, None)
            .with_hosted_arguments(Arc::clone(&self.hosted_arguments));
        let product = if let Some(owner) = self.workspace {
            product.with_yielding_workspace(owner)
        } else {
            product
        };
        let product = match data.type_info_data() {
            Some(data) => product.with_type_info_data(Arc::clone(data)),
            None => product,
        };
        let vm = match &mut self.vm {
            Some(vm) => vm,
            slot @ None => {
                let machine =
                    Machine::for_session(Arc::clone(&self.provider_inputs), self.options.clone())?;
                let budget = machine.execution_policy().budget();
                slot.insert(Box::new(SessionVm { machine, budget }))
            },
        };
        let machine = &mut vm.machine;
        let budget = Some(&vm.budget);
        let mut product = jai_vm::machine::CompileTimeEntry::from(product);
        if let Some((globals, reflection)) = data.global_data() {
            if let Some(exit) = machine.initialize_ctfe_global_data(
                globals,
                reflection,
                &mut product,
                budget,
                output,
            )? {
                return Ok(PreparedProduct::Exited(exit));
            }
            let prefix = jai_lower_jir::ctfe_global_symbol(program.image().execution_owner(), "");
            for (symbol, key) in data.global_bindings() {
                let native = symbol.strip_prefix(&prefix).ok_or_else(|| {
                    Fault::new("compile-time cell has a foreign storage namespace")
                })?;
                machine.bind_loaded_global(symbol, native, key)?;
            }
            for root in data.no_reset_roots() {
                if !self.data_roots.contains_key(&root.symbol) {
                    self.data_roots
                        .insert(root.symbol.clone(), (Arc::clone(&program), root.clone()));
                }
            }
        }
        Ok(PreparedProduct::Ready {
            machine,
            product,
            budget,
        })
    }

    fn enter(
        &mut self,
        program: Arc<CertifiedJirProgram>,
        target: TargetSpec,
        selected: Option<&jai_jir::ExecutableBodyKey>,
        values: &[ConstantValue],
        data: &jai_lower_jir::TypeRemap,
        (world, yields): (&mut crate::workspace::Workspace, bool),
    ) -> Result<WorkspaceStepOutcome, Fault> {
        #[cfg(feature = "compiler-wait-fixture")]
        if yields {
            self.fixture_program = Arc::downgrade(&program);
        }
        let (machine, product, budget) = match self.prepare_product(
            program,
            target,
            selected,
            data,
            Some(Self::write_output),
        )? {
            PreparedProduct::Ready {
                machine,
                product,
                budget,
            } => (machine, product, budget),
            PreparedProduct::Exited(exit) => return Ok(WorkspaceStepOutcome::Vm(exit)),
        };
        let mode = jai_engine::RuntimeCheckMode::NONFATAL;
        let stopped = world.measure_comptime_vm(machine, |machine| {
            machine.run_compile_time(product, yields, values, budget, mode)
        })?;
        Self::serve_output(machine, stopped, budget, world)
    }

    fn write_output(bytes: &[u8], error: bool) -> Result<(), Fault> {
        let written = if error {
            std::io::stderr().lock().write_all(bytes)
        } else {
            std::io::stdout().lock().write_all(bytes)
        };
        if let Err(error) = written
            && error.kind() != std::io::ErrorKind::BrokenPipe
        {
            return Err(Fault::new(format!("compile-time output: {error}")));
        }
        Ok(())
    }

    fn serve_output(
        machine: &mut Machine,
        mut stopped: WorkspaceStepOutcome,
        budget: Option<&jai_vm::VmExecutionBudget>,
        world: &mut crate::workspace::Workspace,
    ) -> Result<WorkspaceStepOutcome, Fault> {
        while let WorkspaceStepOutcome::Vm(Outcome::Effect { request, run }) = stopped {
            let HostEffectRequest::Output { bytes, error } = *request else {
                return Ok(WorkspaceStepOutcome::Vm(Outcome::Effect { request, run }));
            };
            // The foreground may just have joined a worker that wrote first.
            machine
                .execution_policy()
                .write_callback_output(Self::write_output);
            let inputs = machine.services_for_run(&run)?;
            Self::write_output(&bytes, error)?;
            let outcome = world
                .measure_comptime_vm(machine, |machine| {
                    machine.resume_effect(
                        inputs.as_ref(),
                        run,
                        HostEffectResult::Output {
                            bytes_written: bytes.len() as u64,
                        },
                        budget,
                    )
                })
                .map_err(|error| match error {
                    jai_vm::machine::ResumeFailure::Fault(fault) => fault,
                    jai_vm::machine::ResumeFailure::Refused(_) => {
                        Fault::new("compile-time output reply was refused")
                    },
                })?;
            stopped = machine.workspace_step(outcome)?;
        }
        Ok(stopped)
    }

    fn returned(&mut self, stopped: Outcome) -> Result<RawReturn, CallError> {
        match stopped {
            Outcome::Returned(raw) => Ok(raw),
            Outcome::Exited { code, .. } => {
                self.exit = Some(code);
                Err(CallError::Exited(code))
            },
            Outcome::Effect { .. } => {
                Err("the clean coordinator does not yet serve this host effect".into())
            },
            Outcome::Suspended { dependency, .. } => {
                Err(format!("compile-time code suspended on {dependency}").into())
            },
            Outcome::BinderInput { .. } | Outcome::GlobalInput { .. } => {
                Err("compile-time code needs an unbound value input".into())
            },
        }
    }

    pub(crate) fn call_modify(
        &mut self,
        program: CertifiedJirProgram,
        target: TargetSpec,
        world: &mut crate::workspace::Workspace,
        arguments: jai_lower_jir::CtfeArguments,
        slots: smallvec::SmallVec<[(jai_core::SymId, ModifyBinding); 4]>,
        type_remap: jai_lower_jir::TypeRemap,
    ) -> Result<ModifyResult, CallError> {
        let stopped = self.enter(
            Arc::new(program),
            target,
            None,
            &arguments.values,
            &type_remap,
            (world, false),
        );
        self.modify_stop(stopped, world, ModifyOutputs {
            slots,
            strings: arguments.strings,
            remap: type_remap.result_types().clone(),
        })
    }

    pub(crate) fn modify_stop(
        &mut self,
        stopped: Result<WorkspaceStepOutcome, Fault>,
        world: &mut crate::workspace::Workspace,
        outputs: ModifyOutputs,
    ) -> Result<ModifyResult, CallError> {
        let stopped = self.serve_code(stopped, world);
        self.report_warnings(world);
        let stopped = match stopped {
            Ok(stopped) => stopped?,
            Err((key, read)) => {
                return Ok(ModifyResult::Blocked(
                    key,
                    Box::new(CodeWait::Modify {
                        read,
                        outputs: Box::new(outputs),
                    }),
                ));
            },
        };
        let WorkspaceStepOutcome::Vm(outcome) = stopped else {
            unreachable!("#modify does not enable workspace operations")
        };
        let mut raw = self.returned(outcome)?;
        let ModifyOutputs {
            slots,
            remap,
            strings,
        } = outputs;
        if raw.len() != slots.len() + 2 {
            return Err("#modify returned the wrong number of bindings".into());
        }
        let values = match raw
            .take_publication()
            .ok_or("missing #modify publication")?
        {
            PublishedResults::Rejected(reason) => {
                return Ok(ModifyResult::Rejected(
                    String::from_utf8_lossy(&reason)
                        .into_owned()
                        .into_boxed_str(),
                ));
            },
            PublishedResults::Values(values) => values,
        };
        let strings = HookStrings {
            owner: world.metadata_owner(),
            sites: strings,
            allocations: Default::default(),
        };
        let context = ResultContext {
            raw: &raw,
            remap: &remap,
            strings: Some(&strings),
        };
        let mut values = values.into_iter();
        let mut post = Vec::with_capacity(slots.len());
        for (name, role) in slots {
            let value = values
                .next()
                .ok_or("#modify did not publish all bindings")?;
            let binding = match role {
                ModifyBinding::Constant(ty) => {
                    PolyArg::Const(self.intern_result(world, ty, value, &context)?)
                },
                ModifyBinding::Type | ModifyBinding::OpenType => {
                    let PublishedConstant::Type(value) = value else {
                        return Err("#modify returned a non-Type binding".into());
                    };
                    let value = context.returned_type(world, value.as_deref())?;
                    if value.is_none() && matches!(role, ModifyBinding::OpenType) {
                        return Ok(ModifyResult::Rejected(
                            format!("missing binding for ${name} after #modify").into_boxed_str(),
                        ));
                    }
                    PolyArg::Type(
                        value.ok_or("#modify returned a Type outside its certified product")?,
                    )
                },
            };
            post.push(binding);
        }
        Ok(ModifyResult::Accepted(post))
    }
}

fn record_fields(
    world: &crate::workspace::Workspace,
    ty: TypeId,
) -> Result<smallvec::SmallVec<[TypeId; 8]>, String> {
    let pool = world.pool();
    let TypeView::Nominal(id) = pool.type_view(pool.representation(ty)) else {
        return Err("returned value is not a record".into());
    };
    let shape = world
        .aggregate_shape(id)
        .map_err(|_| "returned aggregate shape was not checked")?;
    Ok(shape.fields.iter().map(|field| field.ty).collect())
}

/// The VM proves a pointer is an unadjusted copy of an admitted input.
/// Only a selected C string can supply its source constant, never current
/// payload bytes or a raw address. Resolve sites only on the first such read.
struct HookStrings {
    owner: jai_semantic_model::MetadataOwnerId,
    sites: Vec<ConstId>,
    allocations:
        std::cell::OnceCell<jai_base::HashMap<jai_semantic_model::AllocationIdentity, ConstId>>,
}

impl HookStrings {
    fn resolve(
        &self,
        machine: &Machine,
        allocation: jai_semantic_model::AllocationIdentity,
    ) -> Option<ConstId> {
        self.allocations
            .get_or_init(|| {
                self.sites
                    .iter()
                    .filter_map(|&id| {
                        let symbol = jai_jir::ctfe_literal_symbol(self.owner, id.to_u32());
                        Some((machine.image_backing(&symbol)?.allocation(), id))
                    })
                    .collect()
            })
            .get(&allocation)
            .copied()
    }
}

struct ResultContext<'a> {
    raw: &'a RawReturn,
    remap: &'a ResultTypes,
    strings: Option<&'a HookStrings>,
}

impl ResultContext<'_> {
    // An unfilled #modify binding is distinct from a foreign Type.
    fn returned_type(
        &self,
        world: &crate::workspace::Workspace,
        value: Option<&jai_vm::RetainedTypeValue>,
    ) -> Result<Option<TypeId>, String> {
        let Some(value) = value else {
            return Ok(None);
        };
        self.remap
            .resolve(value.reference())
            .or_else(|| {
                let revision = self.raw.observed_type_source(value)?;
                world
                    .code_result_types
                    .get(&revision)?
                    .resolve(value.reference())
            })
            .map(Some)
            .ok_or_else(|| "returned Type is outside its certified product".into())
    }
}

fn decode_bool(bytes: &[u8]) -> Option<bool> {
    let [byte] = bytes else { return None };
    Some(*byte != 0)
}

fn decode_scalar(pool: &InternPool, ty: TypeId, bytes: &[u8]) -> Result<ConstId, String> {
    let bad_width = || {
        format!(
            "invalid #run result width {} for {}",
            bytes.len(),
            pool.display_type(ty)
        )
    };
    let value = match pool.type_view(ty) {
        TypeView::Procedure(_) | TypeView::Pointer { .. } if bytes == [0; 8] => ConstView::Null,
        TypeView::Pointer { .. } => {
            return Err(format!(
                "cannot use a compile-time address as a `{}` constant",
                pool.display_type(ty)
            ));
        },
        TypeView::Bool => ConstView::Bool(decode_bool(bytes).ok_or_else(bad_width)?),
        view @ TypeView::Int { .. } => {
            let repr = view.int_repr().ok_or_else(bad_width)?;
            if bytes.len() != repr.bytes() as usize {
                return Err(bad_width());
            }
            // Use the same mathematical value as a folded expression. The
            // declaration carries the type, including for #modify outputs.
            let mut word = [0; 16];
            word[..bytes.len()].copy_from_slice(bytes);
            ConstView::from_word(repr, u128::from_le_bytes(word))
        },
        TypeView::Float { bits: 32 } => ConstView::F32(f32::from_le_bytes(
            bytes.try_into().map_err(|_| bad_width())?,
        )),
        TypeView::Float { bits: 64 } => ConstView::F64(f64::from_le_bytes(
            bytes.try_into().map_err(|_| bad_width())?,
        )),
        _ => {
            return Err(format!(
                "unsupported #run result type {}",
                pool.display_type(ty)
            ));
        },
    };
    Ok(pool.intern_const(value))
}

#[cfg(test)]
mod tests {
    use jai_intern::TargetLayoutSpec;

    use super::*;

    #[test]
    fn scalar_decoding_preserves_sign_width_and_negative_zero() {
        let pool = InternPool::new(TargetLayoutSpec::linux_x86_64());
        assert_eq!(
            pool.const_view(decode_scalar(&pool, TypeId::S8, &[0xFF]).unwrap()),
            ConstView::I64(-1)
        );
        assert_eq!(
            pool.const_view(decode_scalar(&pool, TypeId::U8, &[0xFF]).unwrap()),
            ConstView::I64(255)
        );
        assert_eq!(
            pool.const_view(decode_scalar(&pool, TypeId::U64, &[0xFF; 8]).unwrap()),
            ConstView::U64(u64::MAX)
        );
        assert_eq!(
            pool.const_view(decode_scalar(&pool, TypeId::S64, &[0xFF; 8]).unwrap()),
            ConstView::I64(-1)
        );
        assert_eq!(
            pool.const_view(decode_scalar(&pool, TypeId::F64, &(-0.0_f64).to_le_bytes()).unwrap()),
            ConstView::F64(-0.0)
        );
        for byte in [0, 1, 2, 255] {
            assert_eq!(
                pool.const_view(decode_scalar(&pool, TypeId::BOOL, &[byte]).unwrap()),
                ConstView::Bool(byte != 0)
            );
        }
        assert!(decode_scalar(&pool, TypeId::BOOL, &[]).is_err());
        assert!(decode_scalar(&pool, TypeId::BOOL, &[0, 1]).is_err());
        assert!(decode_scalar(&pool, TypeId::S32, &[1, 2]).is_err());
    }
}
