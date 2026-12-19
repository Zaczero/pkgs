use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;

use jai_jir::{
    BinaryOp, Callee, CastKind, CompareOp, DirectCallTarget, ExecutableBodyKey, Function,
    FunctionBuilder, GlobalDeclarationId, GlobalKey, InstId, OverflowMode, SignatureId, Terminator,
};
use jai_memory::{Arena, Representation};
use jai_semantic_model::{
    AggregateId, AggregateMemberId, AggregateMemberRecord, AggregateSourceId, AggregateStore,
    ConstId, ConstantInterner, ConstantValue, DataImage, DataImageAllocation, DataImageRoot,
    EnumValue, ExecutableSignature, PrimitiveType, TargetSpec, Type, TypeId, TypeInfoId,
    TypeInfoStore, TypeInterner,
};

use super::memory::StorageReference;
use super::{ExecutableImage, Global, Image, Machine, Memory, Program};

// A cold callback lookup must refuse entry while any other thread owns the
// process-wide native loader. Keep unrelated tests (including intentionally
// blocking constructors) out of fixtures that require successful admission.
// Mapping probes also need an exclusive address space: an unrelated test
// can reuse a just-unmapped address before the probe runs.
pub(super) fn run_isolated(test: &str, check: fn()) {
    const CHILD: &str = "JAI_VM_ISOLATED_TEST";
    if std::env::var_os(CHILD).as_deref() == Some(std::ffi::OsStr::new(test)) {
        check();
        println!("isolated VM check completed");
        return;
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env(CHILD, test)
        .output()
        .unwrap();
    assert!(
        output.status.success()
            && String::from_utf8_lossy(&output.stdout).contains("isolated VM check completed"),
        "{output:?}"
    );
}

type WorkspaceMutationAfterSend =
    Rc<RefCell<Option<(super::memory::MemoryAccess, StorageReference, Vec<u8>)>>>;

mod binder_inputs;
mod bytecode;
mod bytecode_calls;
mod callback_admission;
mod cold_load;
mod compiler_data;
mod data_callable_images;
mod execution_width;
mod fault_source;
mod file_inputs;
mod floating_point;
mod foreign_memory;
mod marshal;
mod native_activation;
mod native_memory;
mod native_resource_owner;
mod normalization;
mod null_check;
mod procedure_edit;
mod procedure_values;
mod returned_views;
mod runtime_services;
mod service_progress;
mod shared_callbacks;
mod shared_execution;
mod shared_globals;
mod type_info_placement;
mod unentered_activation;
mod wide_integer_results;
mod workspace_step;

#[test]
fn exact_procedure_executable_product_is_send_sync() {
    fn assert_send_sync<T: Send + Sync>() {}

    assert_send_sync::<super::ExecutableInputProduct>();
    assert_send_sync::<super::ExactProcedureRef>();
    assert_send_sync::<super::decode::Code>();
}

#[test]
fn native_boundary_carriers_do_not_retain_thread_local_world_owners() {
    fn assert_send<T: Send>() {}
    fn assert_send_sync<T: Send + Sync>() {}

    assert_send::<super::foreign::NativeInvocation>();
    assert_send::<super::foreign::NativeOperation>();
    assert_send::<super::foreign::NativeCompletion>();
    assert_send::<super::callback::CallReturn<jai_ffi::FfiValue>>();
    assert_send_sync::<super::ReferenceInterpretation>();
    assert_send_sync::<super::exec::ExecutionSite>();
}

fn debug_test_position(span: jai_jir::SourceSpan) -> jai_jir::DebugSourcePosition {
    let owner = jai_test_support::standalone_owner(span.file);
    let path = format!("standalone/{}", span.file.0);
    let bytes = vec![b' '; span.range.end as usize];
    let source = jai_base::SourceFile {
        id: span.file,
        path,
        kind: jai_base::SourceKind::Physical,
        revision: jai_base::SourceRevision(1),
        source: Arc::from(bytes.as_slice()),
        lines: jai_base::LineIndex::new(&bytes),
        origin: None,
    };
    let context = jai_base::SourceAdmissionProjection::identity(Arc::new(source), &[])
        .unwrap()
        .bind(owner)
        .unwrap();
    jai_jir::DebugSourcePosition::buffer(span, Arc::new(context)).unwrap()
}

// A passive LibraryStore drop deliberately retains loaded providers. Once the
// fixture has issued its final lookup, keep the store outside the VM until all
// workers have joined and the world's cached symbol leases have been released.
fn take_test_libraries(world: &super::MachineWorld) -> jai_ffi::LibraryStore {
    std::mem::take(&mut world.native_libraries().store)
}

fn close_test_machine(machine: Machine) {
    let mut libraries = take_test_libraries(&machine.world);
    drop(machine);
    libraries.close_all().unwrap();
}

fn load_test_library(
    machine: &mut Machine,
    request: &jai_semantic_model::ResolvedLibraryRequest,
) -> jai_ffi::LibraryId {
    let preparation = machine
        .native_libraries()
        .store
        .prepare_load(request)
        .unwrap();
    match preparation {
        jai_ffi::LibraryLoadPreparation::Ready(library) => library,
        jai_ffi::LibraryLoadPreparation::Open(load) => {
            let returned = machine
                .call_native_function(None, jai_engine::RuntimeCheckMode::NONFATAL, &[], || {
                    load.perform(
                        jai_ffi::NativeLoaderAdmission::Ordinary,
                        &jai_ffi::NativeEnvironment::ordinary(),
                    )
                })
                .unwrap();
            assert!(returned.trap.is_none());
            assert!(
                returned.output.is_empty(),
                "fixture setup produced unexpected Jai output"
            );
            let completed = machine
                .native_libraries()
                .store
                .complete_load(returned.value);
            completed.unwrap().unwrap()
        },
    }
}

fn lookup_test_symbol(
    machine: &mut Machine,
    library: jai_ffi::LibraryId,
    name: &str,
) -> jai_ffi::LoadedSymbol {
    let lookup = machine
        .native_libraries()
        .store
        .prepare_symbol(library, name)
        .unwrap();
    let returned = machine
        .call_native_function(None, jai_engine::RuntimeCheckMode::NONFATAL, &[], || {
            lookup.perform(
                jai_ffi::NativeLoaderAdmission::Ordinary,
                &jai_ffi::NativeEnvironment::ordinary(),
            )
        })
        .unwrap();
    assert!(returned.trap.is_none());
    assert!(
        returned.output.is_empty(),
        "fixture lookup produced unexpected Jai output"
    );
    returned.value.unwrap()
}

thread_local! {
    static UNIVERSE: jai_semantic_model::SemanticUniverseId = jai_semantic_model::SemanticUniverseId::fresh();
}

fn key(slot: u32) -> ExecutableBodyKey {
    ExecutableBodyKey::from(jai_jir::ExecutableBodyIdentity {
        universe: UNIVERSE.with(|universe| *universe),
        origin: jai_jir::ExecutableBodyOrigin::CallerSensitive {
            source_identity: jai_semantic_model::SemanticFingerprint([slot as u8; 32]),
            caller_fingerprint: [0; 32],
            instruction: InstId(slot),
            base_fingerprint: [0; 32],
        },
        stage: jai_jir::ExecutableStage::CompileTime,
        specialization: None,
    })
}

struct Fixture {
    stores: jai_semantic_model::SemanticStoresBuilder,
    target: TargetSpec,
}

impl Fixture {
    fn new() -> Self {
        Self {
            stores: jai_semantic_model::SemanticStoreOwner::new()
                .snapshot()
                .builder(),
            target: TargetSpec::linux_x86_64(),
        }
    }

    fn primitive(&mut self, primitive: PrimitiveType) -> TypeId {
        self.types.intern(Type::Primitive(primitive))
    }

    fn integer(&mut self, value: i64) -> jai_semantic_model::ConstId {
        self.constants.intern(ConstantValue::Integer(value.into()))
    }

    fn image(&self) -> Image<'_> {
        Image {
            owner: self.stores.owner_id(),
            types: &self.types,
            aggregates: &self.aggregates,
            constants: &self.constants,
            target: &self.target,
            type_infos: None,
            semantic: None,
        }
    }
}

fn compiler_owned_enum_member(
    aggregate: AggregateId,
    ordinal: u32,
    name: &str,
    value: ConstId,
) -> AggregateMemberRecord<EnumValue> {
    let source = AggregateSourceId::new(u64::from(aggregate.0), jai_base::TextRange::new(0, 0));
    AggregateMemberRecord::compiler_owned(
        AggregateMemberId {
            source,
            range: jai_base::TextRange::new(0, 0),
            ordinal,
        },
        name.to_owned(),
        EnumValue { value },
    )
}

impl std::ops::Deref for Fixture {
    type Target = jai_semantic_model::SemanticSourceStores;
    fn deref(&self) -> &Self::Target {
        &self.stores
    }
}

impl std::ops::DerefMut for Fixture {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.stores
    }
}

#[derive(Clone, Default)]
struct Bodies {
    functions: BTreeMap<ExecutableBodyKey, Function>,
    calls: BTreeMap<(ExecutableBodyKey, InstId), DirectCallTarget>,
    record_types: BTreeMap<String, TypeId>,
    globals: Rc<std::cell::RefCell<BTreeMap<GlobalKey, Global>>>,
    published_type_info_images: BTreeMap<TypeInfoId, super::TypeInfoImage>,
    workspaces: Rc<std::cell::RefCell<jai_engine::WorkspaceStore>>,
    workspace: Option<jai_engine::WorkspaceHandle>,
    compiler_backings: Rc<
        RefCell<
            BTreeMap<super::CompilerDataRequestHandle, Rc<dyn jai_engine::CompilerDataBacking>>,
        >,
    >,
    workspace_mutation_after_send: WorkspaceMutationAfterSend,
    captured_workspace_build_strings: Rc<RefCell<Vec<Vec<u8>>>>,
    captured_procedure_edits: Rc<RefCell<Vec<(i64, super::ProcedureBodyEdit)>>>,
    workspace_probe: Option<WorkspaceWorldProbe>,
    incarnation: Option<jai_jir::JirProgramIncarnation>,
    activation_identity: Option<super::ActivationIdentity>,
    code_cells: Option<crate::CodeCells>,
}

#[derive(Clone)]
struct WorkspaceWorldProbe {
    execution: std::rc::Weak<super::local::Execution>,
    requests: Rc<RefCell<Vec<u64>>>,
    drafts: Rc<RefCell<Vec<super::memory::StorageReference>>>,
    failure_at: Option<u64>,
    panic_at: Option<u64>,
}

impl WorkspaceWorldProbe {
    fn observe(&self, request: &super::WorkspaceRequest) {
        let execution = self
            .execution
            .upgrade()
            .expect("the entering executor remains live");
        let parked = execution
            .parked_runs
            .borrow()
            .values()
            .map(|run| {
                (
                    run.activation_identity,
                    run.stack.is_some(),
                    run.frames.len(),
                    run.registers.instructions,
                )
            })
            .collect::<Vec<_>>();
        if let super::WorkspaceOperation::RetainCompilerDataBacking { backing, .. } =
            &request.operation
        {
            self.drafts.borrow_mut().push(backing.storage.clone());
        }
        assert_eq!(parked.len(), 1);
        assert_eq!(parked[0].0, request.identity.activation);
        assert!(
            parked[0].1,
            "the complete live stack stays on its entering executor"
        );
        assert_eq!(parked[0].2, 1);
        assert!(parked[0].3 > 0);
        self.requests.borrow_mut().push(request.identity.operation);
    }
}

impl Program for Bodies {
    fn type_info(
        &self,
        ty: jai_semantic_model::TypeId,
    ) -> Result<crate::machine::TypeInfoImage, crate::machine::Fault> {
        Err(crate::machine::Fault::new(format!(
            "this program makes no Type_Info records (type {})",
            ty.0
        )))
    }

    fn code_cells(&self) -> Option<crate::CodeCells> {
        self.code_cells.clone()
    }

    fn activation_identity(&self) -> Option<super::ActivationIdentity> {
        self.activation_identity
    }

    fn function(&self, key: &ExecutableBodyKey) -> Option<&Function> {
        self.functions.get(key)
    }
    fn call_target(
        &self,
        caller: &ExecutableBodyKey,
        instruction: InstId,
    ) -> Option<&DirectCallTarget> {
        self.calls.get(&(caller.clone(), instruction))
    }
    fn function_ref_target(
        &self,
        caller: &ExecutableBodyKey,
        instruction: InstId,
    ) -> Option<&DirectCallTarget> {
        self.calls.get(&(caller.clone(), instruction))
    }
    fn global(&self, key: GlobalKey) -> Option<Global> {
        self.globals.borrow().get(&key).cloned()
    }
    fn global_named(&self, symbol: &str) -> Option<GlobalKey> {
        self.globals.borrow().iter().find_map(|(key, global)| {
            (global.symbol.as_deref() == Some(symbol)).then(|| key.clone())
        })
    }
    fn record_type(&self, name: &str) -> Option<TypeId> {
        self.record_types.get(name).copied()
    }
    fn incarnation(&self) -> Option<jai_jir::JirProgramIncarnation> {
        self.incarnation
    }
    fn workspace_store_identity(&self) -> Option<u64> {
        self.workspace.map(|_| self.workspaces.borrow().identity())
    }
    fn workspace_identity(&self) -> Option<super::WorkspaceIdentity> {
        self.workspace.map(|handle| super::WorkspaceIdentity {
            store: self.workspaces.borrow().identity(),
            handle,
        })
    }
    fn workspace_store(&self) -> Option<&RefCell<jai_engine::WorkspaceStore>> {
        self.workspace.map(|_| &*self.workspaces)
    }
    fn serve_workspace(
        &self,
        request: super::WorkspaceRequest,
    ) -> Result<super::WorkspaceReply, super::Fault> {
        use super::{RetainedWorkspaceReply, WorkspaceOperation, WorkspaceReply};

        if let Some(probe) = &self.workspace_probe {
            probe.observe(&request);
        }
        if let Some(retained) = request.begin()? {
            return match retained.map_err(super::WorkspaceFailure::into_fault)? {
                RetainedWorkspaceReply::PublicWorkspace(handle) => {
                    Ok(WorkspaceReply::PublicWorkspace(handle))
                },
                RetainedWorkspaceReply::Unit => Ok(WorkspaceReply::Unit),
                _ => Err(super::Fault::new(
                    "test workspace service received an unsupported retained reply",
                )),
            };
        }
        if self
            .workspace_probe
            .as_ref()
            .is_some_and(|probe| probe.failure_at == Some(request.identity.operation))
        {
            let fault = super::Fault::new("injected workspace service failure");
            request.finish(Err(super::WorkspaceFailure::from_fault(&fault)))?;
            return Err(fault);
        }
        if let Some((memory, storage, replacement)) =
            self.workspace_mutation_after_send.borrow_mut().take()
        {
            memory.with_service_owner(|owner| {
                let value = Representation::initialized(&replacement)
                    .map_err(|error| super::Fault::new(error.to_string()))?;
                owner.write_reference(&storage, &value)
            })?;
        }
        if let super::WorkspaceOperation::AddBuildString { bytes, .. } = &request.operation {
            self.captured_workspace_build_strings
                .borrow_mut()
                .push(bytes.clone());
        }
        let result = match request.operation.clone() {
            WorkspaceOperation::RetainCompilerDataBacking { handle, backing } => {
                let mut retained = self.compiler_backings.borrow_mut();
                match retained.get(&handle) {
                    Some(existing) if !super::CompilerBacking::is_provider(&backing, existing) => {
                        Err(super::Fault::new("a test backing handle was reused"))
                    },
                    Some(_) => Ok(WorkspaceReply::Unit),
                    None => {
                        retained.insert(handle, super::CompilerBacking::provider(&backing));
                        Ok(WorkspaceReply::Unit)
                    },
                }
            },
            WorkspaceOperation::AddDataSegment {
                name,
                flags,
                backing,
            } => (|| {
                let workspace = self
                    .workspace
                    .ok_or_else(|| super::Fault::new("no test workspace"))?;
                let provider = self
                    .compiler_backings
                    .borrow()
                    .get(&backing)
                    .cloned()
                    .ok_or_else(|| super::Fault::new("no retained test backing"))?;
                let mut store = self.workspaces.borrow_mut();
                let mut prepared = store
                    .prepare_data_segment_operation(workspace, name, flags, provider)
                    .map_err(|error| super::Fault::new(format!("{error:?}")))?;
                let jai_engine::CompilerOperationOutcome::Reply(committed) = store
                    .commit_operation(&mut prepared)
                    .map_err(|error| super::Fault::new(format!("{error:?}")))?
                else {
                    return Err(super::Fault::new("test data segment unexpectedly pending"));
                };
                let (reply, _) = committed
                    .into_parts_for(&store)
                    .map_err(|error| super::Fault::new(format!("{error:?}")))?;
                let jai_engine::CompilerOperationReply::Intrinsic(
                    jai_engine::CompilerIntrinsicResponse::DataSegment {
                        handle,
                        will_be_created,
                    },
                ) = reply
                else {
                    return Err(super::Fault::new(
                        "test data segment returned the wrong reply",
                    ));
                };
                self.compiler_backings.borrow_mut().remove(&backing);
                let provider = store
                    .data_segment_backing(handle)
                    .map_err(|error| super::Fault::new(format!("{error:?}")))?
                    .ok_or_else(|| super::Fault::new("test data segment lost its backing"))?;
                let token = super::CompilerBacking::from_provider(provider)?.token()?;
                Ok(WorkspaceReply::DataSegment {
                    handle: super::WorkspaceDataSegment {
                        workspace_slot: handle.workspace.slot,
                        workspace_generation: handle.workspace.generation,
                        slot: handle.slot,
                    },
                    will_be_created,
                    token,
                })
            })(),
            WorkspaceOperation::Create { name } => {
                let mut store = self.workspaces.borrow_mut();
                let handle = store
                    .create(name)
                    .map_err(|error| super::Fault::new(format!("{error:?}")))?;
                store
                    .public_handle(handle)
                    .map(WorkspaceReply::PublicWorkspace)
                    .map_err(|error| super::Fault::new(format!("{error:?}")))
            },
            WorkspaceOperation::ModifyProcedure { workspace, body } => {
                self.captured_procedure_edits
                    .borrow_mut()
                    .push((workspace, body));
                Ok(WorkspaceReply::Unit)
            },
            WorkspaceOperation::AddBuildString {
                workspace,
                target,
                bytes,
                origin,
            } => {
                let mut store = self.workspaces.borrow_mut();
                let handle = store
                    .resolve_public_handle(workspace)
                    .map_err(|error| super::Fault::new(format!("{error:?}")))?;
                let name = format!(
                    "<build-string-{}>",
                    store
                        .sources(handle)
                        .map_err(|error| super::Fault::new(format!("{error:?}")))?
                        .len()
                )
                .into_bytes();
                let destination = target
                    .as_ref()
                    .map(|target| match target {
                        super::IssuedMessage::Stored(identity) => {
                            identity.source_destination(&store, handle)
                        },
                        super::IssuedMessage::Session { .. } => {
                            Err(jai_engine::WorkspaceError::InvalidMessage(
                                "target is not a store-issued message".into(),
                            ))
                        },
                    })
                    .transpose()
                    .map_err(|error| super::Fault::new(format!("{error:?}")))?
                    .unwrap_or(jai_base::WorkspaceSourceDestination::Program);
                let mut prepared = store
                    .prepare_operation(jai_engine::CompilerIntrinsicRequest::AddBuildString {
                        destination,
                        workspace: handle,
                        name,
                        bytes,
                        origin: Some(origin),
                        owner: request
                            .identity
                            .report_source
                            .as_ref()
                            .map(|source| source.owner),
                    })
                    .map_err(|error| super::Fault::new(format!("{error:?}")))?;
                let committed = match store
                    .commit_operation(&mut prepared)
                    .map_err(|error| super::Fault::new(format!("{error:?}")))?
                {
                    jai_engine::CompilerOperationOutcome::Reply(committed) => committed,
                    jai_engine::CompilerOperationOutcome::Pending(_) => {
                        return Err(super::Fault::new(
                            "test workspace service operation unexpectedly became pending",
                        ));
                    },
                };
                let (reply, _) = committed
                    .into_parts_for(&store)
                    .map_err(|error| super::Fault::new(format!("{error:?}")))?;
                if reply
                    != jai_engine::CompilerOperationReply::Intrinsic(
                        jai_engine::CompilerIntrinsicResponse::Unit,
                    )
                {
                    return Err(super::Fault::new(
                        "test build-string operation returned an unexpected reply",
                    ));
                }
                Ok(WorkspaceReply::Unit)
            },
            _ => Err(super::Fault::new(
                "test workspace service received an unsupported request",
            )),
        };
        if self
            .workspace_probe
            .as_ref()
            .is_some_and(|probe| probe.panic_at == Some(request.identity.operation))
        {
            panic!("workspace service interrupted");
        }
        request.finish(
            result
                .as_ref()
                .cloned()
                .map_err(super::WorkspaceFailure::from_fault),
        )?;
        result
    }
    fn published_type_info_image(
        &self,
        id: TypeInfoId,
    ) -> Result<super::TypeInfoImage, super::Fault> {
        self.published_type_info_images
            .get(&id)
            .cloned()
            .ok_or_else(|| super::Fault::new(format!("published Type_Info image {id} is missing")))
    }
}

#[test]
fn workspace_service_reply_refusal_retry_performs_effect_once() {
    let bodies = Bodies::default();
    let request = super::WorkspaceRequest::new(
        super::WorkspaceRequestIdentity {
            workspace_store: None,
            workspace: None,
            executable: None,
            source_owner: None,
            activation: super::ActivationIdentity::fresh(),
            operation: 1,
            source_span: None,
            source_origin: None,
            report_source: None,
        },
        super::WorkspaceOperation::Create {
            name: "one-effect".into(),
        },
    );

    let first = Program::serve_workspace(&bodies, request.clone()).unwrap();
    let first_handle = match first {
        super::WorkspaceReply::PublicWorkspace(handle) => handle,
        _ => panic!("workspace creation returned the wrong reply"),
    };
    let count_after_first = bodies.workspaces.borrow().live_workspaces().len();

    // The caller declines to install the reply on this attempt and retries
    // with the same request cell.
    let retry = Program::serve_workspace(&bodies, request).unwrap();
    let retry_handle = match retry {
        super::WorkspaceReply::PublicWorkspace(handle) => handle,
        _ => panic!("workspace retry returned the wrong reply"),
    };
    assert_eq!(retry_handle, first_handle);
    assert_eq!(
        bodies.workspaces.borrow().live_workspaces().len(),
        count_after_first,
        "the service must not create a second workspace for a retained reply"
    );
}

#[test]
fn workspace_request_captures_guest_text_before_service_mutation() {
    let mut fixture = Fixture::new();
    let string = fixture.primitive(PrimitiveType::String);
    let s64 = fixture.primitive(PrimitiveType::S64);
    let null_type = fixture.types.intern(Type::Null);
    let null = fixture.constants.intern(ConstantValue::Null);
    let mut machine = Machine::new().unwrap();

    let image = fixture.image();
    let mut descriptor = Representation::initialized(&[0; 16]).unwrap();
    machine
        .encode_text(&image, string, b"before", &mut descriptor)
        .unwrap();
    let (data_offset, _) = machine.descriptor_fields(&image, string).unwrap();
    let Some(super::ReferenceInterpretation::Storage(source)) =
        machine.reference_at(&descriptor, data_offset).unwrap()
    else {
        panic!("encoded string data has no storage reference");
    };

    let mut store = jai_engine::WorkspaceStore::new();
    let workspace = store.create("captured-text").unwrap();
    let public = store.public_handle(workspace).unwrap();
    let mut bodies = Bodies {
        workspaces: Rc::new(RefCell::new(store)),
        workspace_mutation_after_send: Rc::new(RefCell::new(Some((
            super::memory::MemoryAccess::new(&machine),
            source.clone(),
            b"mutate".to_vec(),
        )))),
        ..Bodies::default()
    };

    let mut builder = FunctionBuilder::new(SignatureId(1), signature(vec![string, s64], vec![]));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let text = builder
        .add_block_parameter(entry, string, jai_jir::ValueClass::Runtime)
        .unwrap();
    let workspace_arg = builder
        .add_block_parameter(entry, s64, jai_jir::ValueClass::Runtime)
        .unwrap();
    let target = builder
        .append_constant(entry, null_type, null, None)
        .unwrap();
    builder
        .append_compile_time(
            entry,
            jai_jir::CompileTimeOp::CompilerAddBuildString {
                source: text,
                workspace: workspace_arg,
                target,
                origin: Some(Box::new(jai_base::SourceOrigin {
                    parent: jai_base::SourceOriginParent::Local(jai_base::FileId(1)),
                    call_site: jai_base::TextRange::new(0, 0),
                    definition_site: None,
                    label: "add_build_string".into(),
                })),
            },
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![] }, None)
        .unwrap();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&image);
    let arguments = [
        super::ExecutionArgument::encoded(descriptor, &machine),
        super::ExecutionArgument::scalar(&public.to_le_bytes()).unwrap(),
    ];
    assert!(matches!(
        machine
            .run(
                inputs,
                &key(1),
                &arguments,
                None,
                jai_engine::RuntimeCheckMode::NONFATAL
            )
            .unwrap(),
        super::Outcome::Returned(_)
    ));

    assert_eq!(
        bodies.captured_workspace_build_strings.borrow().as_slice(),
        [b"before".to_vec()],
        "the coordinator must receive bytes captured before it can mutate guest memory"
    );
    let mut changed = [0; 6];
    machine.memory.read(source.address(), &mut changed).unwrap();
    assert_eq!(&changed, b"mutate");
    assert_eq!(
        bodies.workspaces.borrow().sources(workspace).unwrap()[0].bytes,
        b"before"
    );
}

struct TestInputs {
    owner: jai_semantic_model::SemanticStoreOwnerId,
    bodies: Bodies,
    service_owner: Option<Arc<super::ExecutionServiceOwner>>,
    executable: std::sync::Arc<dyn ExecutableImage>,
    types: TypeInterner,
    aggregates: AggregateStore,
    constants: ConstantInterner,
    target: TargetSpec,
    type_infos: Option<jai_semantic_model::TypeInfoGraph>,
    semantic: Option<jai_jir::FrozenSemanticImage>,
}

struct TestExecutableImage {
    owner: jai_semantic_model::SemanticStoreOwnerId,
    functions: BTreeMap<ExecutableBodyKey, Function>,
    calls: BTreeMap<(ExecutableBodyKey, InstId), DirectCallTarget>,
    types: TypeInterner,
    aggregates: AggregateStore,
    constants: ConstantInterner,
    target: TargetSpec,
    type_infos: Option<jai_semantic_model::TypeInfoGraph>,
    semantic: Option<jai_jir::FrozenSemanticImage>,
    uses_frozen_stores: bool,
    incarnation: Option<jai_jir::JirProgramIncarnation>,
}

impl ExecutableImage for TestExecutableImage {
    fn function(&self, key: &ExecutableBodyKey) -> Option<&Function> {
        self.functions.get(key)
    }

    fn call_target(
        &self,
        caller: &ExecutableBodyKey,
        instruction: InstId,
    ) -> Option<&DirectCallTarget> {
        self.calls.get(&(caller.clone(), instruction))
    }

    fn function_ref_target(
        &self,
        caller: &ExecutableBodyKey,
        instruction: InstId,
    ) -> Option<&DirectCallTarget> {
        self.calls.get(&(caller.clone(), instruction))
    }

    fn callable(
        &self,
        _identity: &jai_semantic_model::ExecutableCallableIdentity,
    ) -> Option<&ExecutableBodyKey> {
        None
    }

    fn image(&self) -> Image<'_> {
        let frozen = self.semantic.as_ref().filter(|_| self.uses_frozen_stores);
        Image {
            owner: self.owner,
            types: frozen.map_or(&self.types, |s| s.types()),
            aggregates: frozen.map_or(&self.aggregates, |s| s.aggregates()),
            constants: frozen.map_or(&self.constants, |s| s.constants()),
            target: &self.target,
            type_infos: self
                .type_infos
                .as_ref()
                .map(|graph| graph as &dyn jai_semantic_model::TypeInfoRead),
            semantic: self.semantic.as_ref(),
        }
    }

    fn incarnation(&self) -> Option<jai_jir::JirProgramIncarnation> {
        self.incarnation
    }
}

impl Bodies {
    fn execution_inputs(&self, image: &Image<'_>) -> Rc<dyn super::ExecutionInputs> {
        let type_infos = image
            .type_infos
            .map(|read| read.select_records(&mut read.iter().map(|info| info.id)));
        Rc::new(TestInputs {
            owner: image.owner,
            bodies: self.clone(),
            service_owner: self
                .compiler_service_owner()
                .map(|owner| Arc::new(super::ExecutionServiceOwner::new(owner))),
            executable: std::sync::Arc::new(TestExecutableImage {
                owner: image.owner,
                functions: self.functions.clone(),
                calls: self.calls.clone(),
                types: image.types.clone(),
                aggregates: image.aggregates.clone(),
                constants: image.constants.clone(),
                target: *image.target,
                type_infos: type_infos.clone(),
                semantic: image.semantic.cloned(),
                uses_frozen_stores: image.semantic.is_some_and(|s| {
                    std::ptr::eq(s.types(), image.types)
                        && std::ptr::eq(s.aggregates(), image.aggregates)
                        && std::ptr::eq(s.constants(), image.constants)
                }),
                incarnation: self.incarnation(),
            }),
            types: image.types.clone(),
            aggregates: image.aggregates.clone(),
            constants: image.constants.clone(),
            target: *image.target,
            type_infos,
            semantic: image.semantic.cloned(),
        })
    }
}

impl Program for TestInputs {
    fn type_info(&self, ty: TypeId) -> Result<super::TypeInfoImage, super::Fault> {
        self.bodies.type_info(ty)
    }

    fn code_cells(&self) -> Option<crate::CodeCells> {
        self.bodies.code_cells()
    }

    fn activation_identity(&self) -> Option<super::ActivationIdentity> {
        self.bodies.activation_identity()
    }

    fn execution_input_identity(&self) -> Option<super::ExecutableInputIdentity> {
        Some(super::ExecutableInputIdentity::Captured(
            std::sync::Arc::as_ptr(&self.executable).cast::<()>() as usize,
        ))
    }

    fn function(&self, key: &ExecutableBodyKey) -> Option<&Function> {
        self.bodies.function(key)
    }
    fn call_target(
        &self,
        caller: &ExecutableBodyKey,
        instruction: InstId,
    ) -> Option<&DirectCallTarget> {
        self.bodies.call_target(caller, instruction)
    }
    fn function_ref_target(
        &self,
        caller: &ExecutableBodyKey,
        instruction: InstId,
    ) -> Option<&DirectCallTarget> {
        self.bodies.function_ref_target(caller, instruction)
    }
    fn global(&self, key: GlobalKey) -> Option<Global> {
        self.bodies.global(key)
    }
    fn global_named(&self, symbol: &str) -> Option<GlobalKey> {
        self.bodies.global_named(symbol)
    }
    fn record_type(&self, name: &str) -> Option<TypeId> {
        self.bodies.record_type(name)
    }
    fn incarnation(&self) -> Option<jai_jir::JirProgramIncarnation> {
        self.bodies.incarnation()
    }
    fn workspace_store_identity(&self) -> Option<u64> {
        self.bodies.workspace_store_identity()
    }
    fn workspace_identity(&self) -> Option<super::WorkspaceIdentity> {
        self.bodies.workspace_identity()
    }
    fn workspace_store(&self) -> Option<&RefCell<jai_engine::WorkspaceStore>> {
        self.bodies.workspace.map(|_| &*self.bodies.workspaces)
    }
    fn serve_workspace(
        &self,
        request: super::WorkspaceRequest,
    ) -> Result<super::WorkspaceReply, super::Fault> {
        self.bodies.serve_workspace(request)
    }
    fn published_type_info_image(
        &self,
        id: TypeInfoId,
    ) -> Result<super::TypeInfoImage, super::Fault> {
        self.bodies.published_type_info_image(id)
    }
}
impl super::ExecutionInputs for TestInputs {
    fn executable_image(&self) -> std::sync::Arc<dyn ExecutableImage> {
        self.executable.clone()
    }

    fn image(&self) -> Image<'_> {
        Image {
            owner: self.owner,
            types: &self.types,
            aggregates: &self.aggregates,
            constants: &self.constants,
            target: &self.target,
            type_infos: self
                .type_infos
                .as_ref()
                .map(|graph| graph as &dyn jai_semantic_model::TypeInfoRead),
            semantic: self.semantic.as_ref(),
        }
    }

    fn executable_product(
        &self,
        body: &ExecutableBodyKey,
    ) -> std::sync::Arc<super::ExecutableInputProduct> {
        let image: std::sync::Arc<dyn ExecutableImage> = self.executable.clone();
        std::sync::Arc::new(super::ExecutableInputProduct::new(
            image,
            None,
            self.target,
            crate::machine::Program::source_owner(self),
            body.clone(),
            self.service_owner.clone(),
        ))
    }
}

fn signature(parameters: Vec<TypeId>, returns: Vec<TypeId>) -> ExecutableSignature {
    ExecutableSignature {
        parameters,
        returns,
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    }
}

fn start_input(
    inputs: Rc<dyn super::ExecutionInputs>,
    entry: ExecutableBodyKey,
) -> super::StartInput {
    super::StartInput {
        inputs,
        entry,
        context: None,
        budget: None,
        overflow: jai_engine::RuntimeCheckMode::NONFATAL,
    }
}

fn callback_output_body(fixture: &mut Fixture, slot: u32, outputs: &[&[u8]]) -> Function {
    let s64 = fixture.primitive(PrimitiveType::S64);
    let mut callback_signature = signature(Vec::new(), vec![s64]);
    callback_signature.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
    callback_signature.compile_time_only = true;
    let mut builder = FunctionBuilder::new(SignatureId(slot), callback_signature);
    builder.set_runtime(false);
    let blocks = (0..=outputs.len())
        .map(|_| builder.create_block())
        .collect::<Vec<_>>();
    for (index, bytes) in outputs.iter().enumerate() {
        builder
            .set_terminator(
                blocks[index],
                Terminator::HostEffect(Box::new(jai_jir::HostEffect {
                    request: jai_comptime_protocol::HostEffectRequest::Output {
                        bytes: bytes.to_vec(),
                        error: false,
                    },
                    arguments: Vec::new(),
                    result: None,
                    additional_results: Vec::new(),
                    resume: blocks[index + 1],
                    resume_arguments: Vec::new(),
                })),
                None,
            )
            .unwrap();
    }
    let returned = builder
        .append_constant(blocks[outputs.len()], s64, fixture.integer(37), None)
        .unwrap();
    builder
        .set_terminator(
            blocks[outputs.len()],
            Terminator::Return {
                values: vec![returned],
            },
            None,
        )
        .unwrap();
    builder.finish().unwrap()
}

fn callback_output_fault_body(fixture: &mut Fixture, slot: u32, output: &[u8]) -> Function {
    let s64 = fixture.primitive(PrimitiveType::S64);
    let mut callback_signature = signature(Vec::new(), vec![s64]);
    callback_signature.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
    callback_signature.compile_time_only = true;
    let mut builder = FunctionBuilder::new(SignatureId(slot), callback_signature);
    builder.set_runtime(false);
    let entry = builder.create_block();
    let after_output = builder.create_block();
    builder
        .set_terminator(
            entry,
            Terminator::HostEffect(Box::new(jai_jir::HostEffect {
                request: jai_comptime_protocol::HostEffectRequest::Output {
                    bytes: output.to_vec(),
                    error: false,
                },
                arguments: Vec::new(),
                result: None,
                additional_results: Vec::new(),
                resume: after_output,
                resume_arguments: Vec::new(),
            })),
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            after_output,
            Terminator::Trap {
                kind: jai_jir::CheckKind::Assert,
            },
            Some(debug_test_position(jai_jir::SourceSpan {
                file: jai_base::FileId(0),
                range: jai_base::TextRange::new(0, 1),
            })),
        )
        .unwrap();
    builder.finish().unwrap()
}

fn machine_with_heap_bytes(bytes: usize) -> Machine {
    let reserved = (super::CODE_CELLS * 16) as usize + bytes;
    Machine::with_arena(Arena::reserve(reserved).expect("small test arena"))
        .expect("machine memory")
}

fn call_default_allocator(
    machine: &mut Machine,
    mode: i64,
    size: i64,
    old_size: i64,
    memory: u64,
) -> Result<u64, super::Fault> {
    let arguments = [mode as u64, size as u64, old_size as u64, memory, 0]
        .map(|word| jai_memory::Representation::initialized(&word.to_le_bytes()).unwrap());
    let activation = super::ActivationIdentity::fresh();
    let mut operation = 1;
    let mut applied = None;
    let results = super::exec::call_host(
        machine,
        &Bodies::default(),
        super::Host::DefaultAllocator,
        activation,
        &mut operation,
        &mut applied,
        &arguments,
    )?;
    Ok(u64::from_le_bytes(
        results[0]
            .initialized_bytes(0..8)
            .map_err(|error| super::Fault::new(error.to_string()))?
            .try_into()
            .expect("allocator pointer result"),
    ))
}

#[test]
fn retained_native_callback_is_zero_outside_publication_and_after_machine_drop() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let value = fixture.integer(37);
    let mut c_signature = signature(Vec::new(), vec![s64]);
    c_signature.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
    let mut builder = FunctionBuilder::new(SignatureId(1), c_signature);
    let entry = builder.create_block();
    let value = builder.append_constant(entry, s64, value, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let mut machine = Machine::new().unwrap();
    let image = fixture.image();
    let inputs = bodies.execution_inputs(&image);
    let owner = Rc::downgrade(&inputs);
    let address = machine
        .procedure_address(&inputs, &key(1), "retained")
        .unwrap();
    assert_eq!(
        machine
            .procedure_address(&inputs, &key(1), "retained")
            .unwrap(),
        address
    );
    machine
        .creator_services()
        .unwrap()
        .executables
        .borrow_mut()
        .clear();
    drop(inputs);
    assert!(
        owner.upgrade().is_none(),
        "a callback retains executable facts without its coordinator services"
    );
    // SAFETY: this entry's source signature is a contextless C () -> s64.
    let callback: unsafe extern "C" fn() -> i64 = unsafe { std::mem::transmute(address) };
    // SAFETY: the callback has the stated C signature and its published
    // trampoline remains callable outside an active native publication.
    let before = unsafe { callback() };
    assert_eq!(before, 0);
    let returned = machine
        .call_native_function(None, jai_engine::RuntimeCheckMode::NONFATAL, &[], || {
            // SAFETY: the retained callback has the stated C signature and
            // this machine publishes the active native call.
            unsafe { callback() }
        })
        .unwrap();
    if let Some(trap) = &returned.trap {
        match trap {
            super::callback::Trap::Fault(fault) => panic!("callback fault: {}", fault.message),
            super::callback::Trap::Exit(code) => panic!("callback exit {code}"),
            super::callback::Trap::Panic(_) => panic!("callback panic"),
        }
    }
    assert_eq!(returned.value, 37);
    drop(machine);
    // SAFETY: published trampoline storage outlives the retired route; calls
    // after retirement return the ABI zero without accessing the machine.
    let after = unsafe { callback() };
    assert_eq!(after, 0);
}

#[test]
fn callback_fault_is_reported_after_the_native_caller_finishes() {
    let mut fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies.functions.insert(
        key(1),
        callback_output_fault_body(&mut fixture, 1, b"before fault\n"),
    );
    let mut machine = Machine::new().unwrap();
    let image = fixture.image();
    let address = machine
        .procedure_address(&bodies.execution_inputs(&image), &key(1), "faulting")
        .unwrap();
    // SAFETY: this entry's source signature is a contextless C () -> s64.
    let callback: unsafe extern "C" fn() -> i64 = unsafe { std::mem::transmute(address) };
    let finished = std::cell::Cell::new(false);
    let returned =
        machine.call_native_function(None, jai_engine::RuntimeCheckMode::NONFATAL, &[], || {
            // SAFETY: callback has the stated C signature and its machine is
            // retained for this active native call.
            let value = unsafe { callback() };
            assert_eq!(value, 0);
            finished.set(true);
            91
        });
    assert!(finished.get());
    let returned = returned.expect("native call returned despite the callback fault");
    assert_eq!(
        returned.value, 91,
        "the native return survives callback failure"
    );
    assert_eq!(returned.output.len(), 1);
    assert_eq!(
        returned.output[0].request,
        jai_comptime_protocol::HostEffectRequest::Output {
            bytes: b"before fault\n".to_vec(),
            error: false,
        }
    );
    let error = match returned.trap {
        Some(super::callback::Trap::Fault(error)) => error,
        _ => panic!("deferred assertion fault"),
    };
    assert!(
        error.message.contains("assertion failed"),
        "{}",
        error.message
    );
}

#[test]
fn callback_output_queue_keeps_the_exact_body_and_effect_site() {
    let mut fixture = Fixture::new();
    let callback_key = key(31);
    let mut bodies = Bodies::default();
    bodies.functions.insert(
        callback_key.clone(),
        callback_output_body(&mut fixture, 31, &[b"first\n", b"second\n"]),
    );
    let mut machine = Machine::new().expect("machine");
    machine.record_instructions(100);
    let image = fixture.image();
    let address = machine
        .procedure_address(
            &bodies.execution_inputs(&image),
            &callback_key,
            "output_callback",
        )
        .expect("callback entry");
    // SAFETY: the callback body has a contextless C () -> s64 signature.
    let callback: unsafe extern "C" fn() -> i64 = unsafe { std::mem::transmute(address) };
    let returned = machine
        .call_native_function(None, jai_engine::RuntimeCheckMode::NONFATAL, &[], || {
            // SAFETY: the live callback has the stated contextless C signature.
            unsafe { callback() }
        })
        .expect("callback returns");
    assert!(returned.trap.is_none());
    assert_eq!(returned.value, 37);
    assert!(
        machine.instructions() > 100,
        "the nested callback retains the parent's instruction accounting"
    );
    let subsequent = machine
        .call_native_function(None, jai_engine::RuntimeCheckMode::NONFATAL, &[], || 83)
        .expect("an independent completed call");
    assert_eq!(subsequent.value, 83);
    assert!(subsequent.trap.is_none());
    assert!(
        subsequent.output.is_empty(),
        "another call must not consume the earlier call's output"
    );
    let outputs = returned.output;
    assert_eq!(outputs.len(), 2);
    for (index, (output, expected)) in outputs
        .iter()
        .zip([b"first\n".as_slice(), b"second\n".as_slice()])
        .enumerate()
    {
        assert_eq!(
            output.request,
            jai_comptime_protocol::HostEffectRequest::Output {
                bytes: expected.to_vec(),
                error: false,
            }
        );
        assert_eq!(
            output
                .trace
                .iter()
                .map(|frame| (frame.body().clone(), frame.site()))
                .collect::<Vec<_>>(),
            vec![(
                callback_key.clone(),
                Some(super::exec::FaultSite::Terminator(jai_jir::BlockId(
                    index as u32
                ))),
            )],
            "deferred output {index} lost its exact callback effect site"
        );
    }
}

#[test]
fn callback_output_stays_with_an_independent_native_invocation() {
    let mut fixture = Fixture::new();
    let callback_key = key(35);
    let mut bodies = Bodies::default();
    bodies.functions.insert(
        callback_key.clone(),
        callback_output_body(&mut fixture, 35, &[b"independent\n"]),
    );
    let mut machine = Machine::new().unwrap();
    let address = machine
        .procedure_address(
            &bodies.execution_inputs(&fixture.image()),
            &callback_key,
            "independent_callback",
        )
        .unwrap();
    // SAFETY: the callback's source ABI is contextless C () -> s64.
    let callback: unsafe extern "C" fn() -> i64 = unsafe { std::mem::transmute(address) };
    let world = Arc::clone(&machine.world);
    let services = Rc::clone(machine.creator_services().unwrap());
    let execution_policy = Arc::clone(machine.execution_policy());
    let outer_budget = crate::VmExecutionBudget::with_instruction_limit(0);
    let independent_budget = crate::VmExecutionBudget::unlimited();
    let returned = machine
        .call_native_function(
            Some(&outer_budget),
            jai_engine::RuntimeCheckMode::NONFATAL,
            &[],
            || {
                let mut independent = Machine::from_world(
                    Arc::clone(&world),
                    Rc::new(super::local::Execution::new(world.memory.clone())),
                    Arc::clone(&execution_policy),
                    Some(Rc::clone(&services)),
                    None,
                );
                let completed = independent
                    .call_native_function(
                        Some(&independent_budget),
                        jai_engine::RuntimeCheckMode::NONFATAL,
                        &[],
                        || {
                            // SAFETY: the retained callback has the stated C
                            // signature and independent is actively published.
                            unsafe { callback() }
                        },
                    )
                    .unwrap();
                assert!(completed.trap.is_none());
                assert_eq!(completed.value, 37);
                assert_eq!(
                    completed.output.len(),
                    1,
                    "independent work must not give its output to the published caller"
                );
                assert_eq!(
                    completed.output[0].request,
                    jai_comptime_protocol::HostEffectRequest::Output {
                        bytes: b"independent\n".to_vec(),
                        error: false,
                    }
                );
                assert_eq!(completed.output[0].trace[0].body(), &callback_key);
                drop(independent);
                83
            },
        )
        .unwrap();
    assert!(returned.trap.is_none());
    assert_eq!(returned.value, 83);
    assert!(returned.output.is_empty());
    assert_eq!(outer_budget.metrics().instructions, 0);
    assert!(independent_budget.metrics().instructions > 0);
}

#[test]
fn callback_output_survives_native_unwind_with_its_original_source() {
    let mut fixture = Fixture::new();
    let callback_key = key(32);
    let mut bodies = Bodies::default();
    bodies.functions.insert(
        callback_key.clone(),
        callback_output_body(&mut fixture, 32, &[b"unpublished\n"]),
    );
    let mut machine = Machine::new().expect("machine");
    let image = fixture.image();
    let address = machine
        .procedure_address(
            &bodies.execution_inputs(&image),
            &callback_key,
            "output_callback",
        )
        .expect("callback entry");
    // SAFETY: the callback body has a contextless C () -> s64 signature.
    let callback: unsafe extern "C" fn() -> i64 = unsafe { std::mem::transmute(address) };
    let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        machine.call_native_function::<()>(
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
            &[],
            || {
                // SAFETY: the retained callback has the stated C signature and
                // is called during its machine's native publication.
                let result = unsafe { callback() };
                assert_eq!(result, 37);
                panic!("native call unwinds after the callback returned");
            },
        )
    }));
    assert!(unwound.is_err(), "native unwind was swallowed");
    let output = machine.execution_policy().take_callback_output();
    assert_eq!(output.len(), 1, "accepted output survives native unwind");
    assert_eq!(output[0].output.trace.last().unwrap().body(), &callback_key);
    drop(output);

    let returned = machine
        .call_native_function(None, jai_engine::RuntimeCheckMode::NONFATAL, &[], || {
            // SAFETY: callback remains live after unwinding and has the stated
            // C signature for this new native publication.
            unsafe { callback() }
        })
        .expect("subsequent native call");
    assert!(returned.trap.is_none());
    assert_eq!(returned.value, 37);
    assert_eq!(
        returned.output.len(),
        1,
        "a later callback must not replay consumed output"
    );
}

#[test]
fn native_panic_keeps_accepted_output_without_leaking_the_callback_fault() {
    let mut fixture = Fixture::new();
    let faulting_key = key(33);
    let healthy_key = key(34);
    let mut bodies = Bodies::default();
    bodies.functions.insert(
        faulting_key.clone(),
        callback_output_fault_body(&mut fixture, 33, b"abandoned\n"),
    );
    bodies.functions.insert(
        healthy_key.clone(),
        callback_output_body(&mut fixture, 34, &[b"fresh\n"]),
    );
    let root = jai_test_support::TestRoot::new("callback-trap-cleanup");
    let library_source = "#include <stdint.h>\n\
typedef int64_t (*Callback)(void);\n\
EXPORT int64_t invoke_then_add(Callback callback) {\n\
    int64_t value = callback();\n\
    return value + 54;\n\
}\n";
    let library_path =
        cold_load::compile_shared(&root, "callback_trap_cleanup", library_source, false);
    let mut libraries = jai_ffi::LibraryStore::new();
    let library = libraries
        .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
            jai_semantic_model::LinkerLibraryIdentity::Path(library_path),
        ))
        .expect("load C callback wrapper");
    let invoke_symbol = libraries
        .symbol(library, "invoke_then_add")
        .expect("resolve C callback wrapper");
    let address = invoke_symbol.address().as_u64();
    type Callback = unsafe extern "C" fn() -> i64;
    type Invoke = unsafe extern "C" fn(Callback) -> i64;
    // SAFETY: invoke_then_add is the C fixture export with this signature and
    // invoke_symbol retains the loaded library through both calls.
    let invoke: Invoke = unsafe { std::mem::transmute(address) };

    let mut machine = Machine::new().expect("machine");
    let image = fixture.image();
    let faulting_address = machine
        .procedure_address(
            &bodies.execution_inputs(&image),
            &faulting_key,
            "faulting_callback",
        )
        .expect("faulting callback entry");
    let healthy_address = machine
        .procedure_address(
            &bodies.execution_inputs(&image),
            &healthy_key,
            "healthy_callback",
        )
        .expect("healthy callback entry");
    // SAFETY: the faulting body has the C () -> i64 signature and its
    // callback registration remains live with the machine.
    let faulting_callback: Callback = unsafe { std::mem::transmute(faulting_address) };
    // SAFETY: the healthy body has the same C signature and is also retained.
    let healthy_callback: Callback = unsafe { std::mem::transmute(healthy_address) };

    let panic = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        machine.call_native_function::<i64>(
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
            &[],
            || {
                // SAFETY: invoke and the retained callback use the fixture's
                // matching C signatures.
                let returned_from_c = unsafe { invoke(faulting_callback) };
                assert_eq!(
                    returned_from_c, 54,
                    "the callback trap must answer C with zero and let C return"
                );
                std::panic::panic_any("original native-call panic");
            },
        )
    })) {
        Err(payload) => payload,
        Ok(_) => panic!("the Rust call closure's panic must be resumed"),
    };
    assert_eq!(
        panic.downcast_ref::<&'static str>(),
        Some(&"original native-call panic"),
        "the callback cleanup replaced the original panic payload"
    );
    let output = machine.execution_policy().take_callback_output();
    assert_eq!(output.len(), 1);
    assert_eq!(output[0].output.trace.last().unwrap().body(), &faulting_key);
    drop(output);

    let returned = machine
        .call_native_function(None, jai_engine::RuntimeCheckMode::NONFATAL, &[], || {
            // SAFETY: invoke and the retained callback use the fixture's
            // matching C signatures.
            unsafe { invoke(healthy_callback) }
        })
        .expect("healthy callback after native panic");
    assert!(returned.trap.is_none());
    assert_eq!(returned.value, 91);
    let outputs = returned.output;
    assert_eq!(
        outputs.len(),
        1,
        "consumed output was replayed by the next call"
    );
    assert_eq!(
        outputs[0].request,
        jai_comptime_protocol::HostEffectRequest::Output {
            bytes: b"fresh\n".to_vec(),
            error: false,
        }
    );
    assert_eq!(
        outputs[0]
            .trace
            .iter()
            .map(|frame| (frame.body().clone(), frame.site()))
            .collect::<Vec<_>>(),
        vec![(
            healthy_key,
            Some(super::exec::FaultSite::Terminator(jai_jir::BlockId(0))),
        )]
    );
    drop(invoke_symbol);
    libraries
        .unload(library)
        .expect("native callback calls are complete");
}

#[test]
fn callback_refuses_compiler_wait_and_returns_to_native_caller() {
    assert_callback_wait_refusal(false);
}

#[test]
fn foreign_callback_compiler_wait_refusal_names_the_operation_at_its_call_source() {
    assert_callback_wait_refusal(true);
}

fn assert_callback_wait_refusal(foreign_thread: bool) {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let mut c_signature = signature(Vec::new(), vec![s64]);
    c_signature.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
    c_signature.compile_time_only = true;
    let mut builder = FunctionBuilder::new(SignatureId(2), c_signature);
    builder.set_runtime(false);
    let entry = builder.create_block();
    let message_pointer = fixture.types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    builder
        .append_compile_time_value(
            entry,
            message_pointer,
            jai_jir::CompileTimeOp::CompilerWaitForMessage,
            Some(debug_test_position(jai_jir::SourceSpan {
                file: jai_base::FileId(0),
                range: jai_base::TextRange::new(2, 4),
            })),
        )
        .unwrap();
    let zero = builder
        .append_constant(entry, s64, fixture.integer(0), None)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![zero] }, None)
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(2), builder.finish().unwrap());
    let mut machine = Machine::new().unwrap();
    let image = fixture.image();
    let address = machine
        .procedure_address(
            &bodies.execution_inputs(&image),
            &key(2),
            "wait_for_message",
        )
        .unwrap();
    // SAFETY: the body is a contextless C () -> s64 callback.
    let callback: unsafe extern "C" fn() -> i64 = unsafe { std::mem::transmute(address) };
    let native_returned = std::cell::Cell::new(false);
    let outcome =
        machine.call_native_function(None, jai_engine::RuntimeCheckMode::NONFATAL, &[], || {
            let value = if foreign_thread {
                std::thread::spawn(move || {
                    // SAFETY: the callback trampoline has the declared C ABI
                    // and remains live until this thread has joined.
                    unsafe { callback() }
                })
                .join()
                .unwrap()
            } else {
                // SAFETY: the callback has the declared C ABI and remains live
                // throughout this active native invocation.
                unsafe { callback() }
            };
            assert_eq!(value, 0, "a refused callback answers C with zero");
            native_returned.set(true);
            83
        });
    assert!(
        native_returned.get(),
        "the callback fault unwound through its native caller"
    );
    let outcome = outcome.expect("native caller completes before reporting the refusal");
    assert_eq!(outcome.value, 83);
    if foreign_thread {
        assert!(outcome.trap.is_none());
        let mut failures = machine.execution_policy().take_callback_failures();
        assert_eq!(failures.len(), 1);
        let crate::CallbackCause::Fault(fault) = failures.pop_front().unwrap().cause else {
            panic!("a refused compiler message wait retains its fault");
        };
        assert!(
            fault
                .message
                .contains("Compiler message wait is unavailable from a foreign-thread callback"),
            "{fault:?}"
        );
        let source = fault.trace.last().unwrap().source_span().unwrap();
        assert_eq!(source.range, jai_base::TextRange::new(2, 4));
        return;
    }
    let fault = match outcome.trap {
        Some(super::callback::Trap::Fault(fault)) => fault,
        _ => panic!("a callback cannot suspend for a compiler message"),
    };
    assert!(
        fault
            .message
            .contains("waiting for a compiler message cannot be used inside a C callback"),
        "{}",
        fault.message
    );
    assert!(
        fault.message.contains("cannot stop until it returns to C"),
        "{}",
        fault.message
    );
}

fn run(fixture: &Fixture, bodies: &Bodies, entry: &ExecutableBodyKey) -> Result<i64, String> {
    run_with_overflow_check(
        fixture,
        bodies,
        entry,
        jai_engine::RuntimeCheckMode::NONFATAL,
    )
}

fn run_with_overflow_check(
    fixture: &Fixture,
    bodies: &Bodies,
    entry: &ExecutableBodyKey,
    overflow_check: jai_engine::RuntimeCheckMode,
) -> Result<i64, String> {
    let mut machine = Machine::new().expect("machine");
    let results = match machine.run(
        bodies.execution_inputs(&fixture.image()),
        entry,
        &[],
        None,
        overflow_check,
    ) {
        Ok(super::Outcome::Returned(results)) => results,
        Ok(super::Outcome::Suspended { dependency, .. }) => {
            return Err(format!("suspended on {dependency}"));
        },
        Ok(super::Outcome::Exited { code, .. }) => return Err(format!("exited with {code}")),
        Ok(super::Outcome::Effect { request, .. }) => {
            return Err(format!("asked the host for {request:?}"));
        },
        Ok(super::Outcome::BinderInput { .. }) => {
            return Err("unexpected qualified binder input".into());
        },
        Ok(super::Outcome::GlobalInput { wait, .. }) => {
            return Err(format!(
                "unexpected pending global input for {:?}",
                wait.key()
            ));
        },
        Err(fault) => return Err(fault.into_detail().message),
    };
    // Sign-extend the result from its own width.
    let bytes = results.bytes(0).unwrap();
    let fill = if bytes.last().is_some_and(|byte| byte & 0x80 != 0) {
        0xFF
    } else {
        0
    };
    let mut word = [fill; 8];
    word[..bytes.len().min(8)].copy_from_slice(&bytes[..bytes.len().min(8)]);
    Ok(i64::from_le_bytes(word))
}

#[test]
fn prepared_activation_retains_identity_without_retaining_local_services() {
    let fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), host_effect_body());
    let inputs = bodies.execution_inputs(&fixture.image());
    let owner = Rc::downgrade(&inputs);
    let mut machine = Machine::new().unwrap();
    let activation = machine
        .prepare_start(start_input(Rc::clone(&inputs), key(1)))
        .unwrap();
    let identity = activation.identity(&machine).unwrap();
    let mut other_bodies = Bodies::default();
    other_bodies.functions.insert(key(1), host_effect_body());
    let other_inputs = other_bodies.execution_inputs(&fixture.image());
    assert_eq!(
        activation.start_input(&machine, other_inputs).unwrap_err(),
        super::StartRefusal::WrongProgram
    );
    assert_eq!(
        activation
            .start_input(&machine, Rc::clone(&inputs))
            .unwrap()
            .entry,
        key(1)
    );
    assert!(
        activation.observe(&machine).unwrap().stop.is_none(),
        "the activation is still prepared"
    );
    let prepared_inputs = super::ExecutionInputKey::of(inputs.as_ref());
    let backing = std::sync::Arc::downgrade(&machine.memory.retained_domain());
    let world = std::sync::Arc::downgrade(&machine.world);
    drop(inputs);
    drop(machine);
    assert!(
        owner.upgrade().is_none(),
        "a prepared activation must not retain local compiler service implementations"
    );
    assert!(
        world.upgrade().is_some(),
        "the receipt retains its executable world"
    );
    assert!(
        backing.upgrade().is_some(),
        "the receipt retains canonical backing"
    );
    let prepared = activation.prepared();
    assert_eq!(prepared.activation, identity);
    assert_eq!(prepared.product.body(), &key(1));
    assert_eq!(prepared.entry, key(1));
    assert!(prepared.inputs == prepared_inputs);
    assert!(prepared.context.is_none());
    assert!(prepared.budget.is_none());
    assert_eq!(prepared.overflow, jai_engine::RuntimeCheckMode::NONFATAL);
}

#[test]
fn prepared_activation_after_creator_drop_refuses_start_and_retirement_at_its_source() {
    let fixture = Fixture::new();
    let source = jai_jir::SourceSpan {
        file: jai_base::FileId(9023),
        range: jai_base::TextRange::new(13, 29),
    };
    let mut body = host_effect_body();
    body.blocks[0].terminator_metadata_mut().source = Some(source);
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), body);
    let inputs = bodies.execution_inputs(&fixture.image());
    let input = start_input(inputs, key(1));
    let mut creator = Machine::new().unwrap();
    let activation = creator.prepare_start(input.clone()).unwrap();
    drop(creator);
    let mut other = Machine::new().unwrap();
    let refusal = other.start(&activation, input, &[]).unwrap_err();
    assert_eq!(*refusal.reason, super::StartRefusal::OwnerExpired {
        source: Some(source)
    });
    assert_eq!(refusal.input.entry, key(1));
    assert_eq!(
        other.retire(&activation),
        Err(super::RetirementRefusal::OwnerExpired {
            source: Some(source)
        })
    );
}

#[test]
fn prepared_activation_does_not_alias_another_local_owner_in_the_same_world() {
    let fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), host_effect_body());
    let inputs = bodies.execution_inputs(&fixture.image());
    let input = start_input(inputs, key(1));
    let mut creator = Machine::new().unwrap();
    let activation = creator.prepare_start(input.clone()).unwrap();
    let world = Arc::clone(&creator.world);
    let mut other = Machine::from_world(
        Arc::clone(&world),
        Rc::new(super::local::Execution::new(world.memory.clone())),
        Arc::clone(&creator.execution_policy),
        creator.creator_services.as_ref().map(Rc::clone),
        None,
    );
    let other_activation = other.prepare_start(input.clone()).unwrap();
    assert_eq!(
        *other
            .start(&activation, input.clone(), &[])
            .unwrap_err()
            .reason,
        super::StartRefusal::WrongWorld
    );
    assert_eq!(
        other.retire(&activation),
        Err(super::RetirementRefusal::WrongMachine)
    );
    assert!(other_activation.observe(&other).unwrap().stop.is_none());
    drop(other_activation);
    drop(other);
    assert!(matches!(
        creator.start(&activation, input, &[]).unwrap(),
        super::ActivationStop::HostEffect(_)
    ));
}

#[test]
fn activation_start_retains_arguments_without_loading_before_start() {
    let mut fixture = Fixture::new();
    let s32 = fixture.primitive(PrimitiveType::S32);
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(vec![s32], vec![s32]));
    let entry = builder.create_block();
    let argument = builder
        .add_block_parameter(entry, s32, jai_jir::ValueClass::Runtime)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![argument],
            },
            None,
        )
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let argument = super::ExecutionArgument::scalar(&41_i32.to_le_bytes()).unwrap();
    let mut machine = Machine::new().expect("machine");
    let function_count = machine.procedures().functions.len();
    let start_input = super::StartInput {
        inputs: Rc::clone(&inputs),
        entry: key(1),
        context: None,
        budget: None,
        overflow: jai_engine::RuntimeCheckMode::NONFATAL,
    };
    let activation = machine
        .prepare_start(start_input)
        .expect("prepare a resident activation");
    let start_witness = activation
        .start_input(&machine, Rc::clone(&inputs))
        .expect("the activation retains its Start identity");

    assert!(activation.observe(&machine).unwrap().stop.is_none());
    assert_eq!(machine.procedures().functions.len(), function_count);
    assert_eq!(machine.instructions(), 0);
    assert_eq!(
        argument.representation().initialized_bytes(0..4).unwrap(),
        &41_i32.to_le_bytes()
    );
    assert_eq!(
        machine
            .start(&activation, start_witness, std::slice::from_ref(&argument),)
            .unwrap(),
        super::ActivationStop::Returned
    );
    let raw = activation
        .observe(&machine)
        .unwrap()
        .returned
        .expect("Activation returns an immutable raw view");
    drop(activation);
    assert_eq!(raw.bytes(0).unwrap(), &41_i32.to_le_bytes());
    assert_eq!(
        argument.representation().initialized_bytes(0..4).unwrap(),
        &41_i32.to_le_bytes()
    );
}

#[test]
fn entry_initialization_fault_stays_on_the_activation() {
    let fixture = Fixture::new();
    let unknown_type = TypeId(u32::MAX);
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(vec![unknown_type], vec![]));
    let entry = builder.create_block();
    builder
        .add_block_parameter(entry, unknown_type, jai_jir::ValueClass::Runtime)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![] }, None)
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let argument = super::ExecutionArgument::scalar(&0_u64.to_le_bytes()).unwrap();
    let mut machine = Machine::new().expect("machine");
    let start_input = super::StartInput {
        inputs: Rc::clone(&inputs),
        entry: key(1),
        context: None,
        budget: None,
        overflow: jai_engine::RuntimeCheckMode::NONFATAL,
    };
    let activation = machine
        .prepare_start(start_input.clone())
        .expect("prepare activation before decoding the argument");
    assert_eq!(
        machine
            .start(&activation, start_input, std::slice::from_ref(&argument),)
            .unwrap(),
        super::ActivationStop::Failed
    );
    let fault = activation
        .observe(&machine)
        .unwrap()
        .fault
        .expect("the admitted fault remains owned");
    assert!(fault.message.contains("type"));
    let inner = machine.activation(&activation).unwrap();
    let run = inner.run.as_ref().expect("the failed Run remains resident");
    assert_eq!(run.core().arguments.len(), 1);
    assert_eq!(
        run.core().arguments[0]
            .representation()
            .initialized_bytes(0..8)
            .unwrap(),
        &0_u64.to_le_bytes()
    );
    assert_eq!(run.stop(), &super::exec::RunStop::Failed(fault));
}

#[test]
fn activation_fault_observation_projects_retained_source_frames_once() {
    let fixture = Fixture::new();
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), Vec::new()));
    let entry = builder.create_block();
    builder
        .set_terminator(
            entry,
            Terminator::Trap {
                kind: jai_jir::CheckKind::Assert,
            },
            Some(debug_test_position(jai_jir::SourceSpan {
                file: jai_base::FileId(0),
                range: jai_base::TextRange::new(2, 4),
            })),
        )
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().expect("machine");
    let input = start_input(Rc::clone(&inputs), key(1));
    let activation = machine
        .prepare_start(input.clone())
        .expect("prepared Activation");
    assert_eq!(
        machine.start(&activation, input, &[]).unwrap(),
        super::ActivationStop::Failed
    );

    let projected = activation
        .observe(&machine)
        .unwrap()
        .fault
        .expect("fault observation projects its source frames");
    assert_eq!(projected.trace.len(), 1);
    assert_eq!(
        projected.trace[0].site(),
        Some(super::FaultSite::Terminator(entry))
    );
    assert_eq!(
        projected.trace[0].source_span(),
        Some(jai_jir::SourceSpan {
            file: jai_base::FileId(0),
            range: jai_base::TextRange::new(2, 4),
        })
    );
    assert_eq!(
        projected.trace[0]
            .diagnostic_source()
            .expect("fault frame keeps its immutable diagnostic source")
            .anchor(),
        jai_base::SourceAnchor {
            file: jai_base::FileId(0),
            span: jai_base::TextRange::new(2, 4),
        }
    );
    assert_eq!(
        activation
            .observe(&machine)
            .unwrap()
            .fault
            .expect("repeated observation")
            .trace
            .len(),
        1,
        "repeated fault observation must not duplicate the activation trace"
    );
}

#[test]
fn fault_trace_crosses_threads_without_retaining_coordinator_inputs() {
    let fixture = Fixture::new();
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), Vec::new()));
    let entry = builder.create_block();
    builder
        .set_terminator(
            entry,
            Terminator::Trap {
                kind: jai_jir::CheckKind::Assert,
            },
            Some(debug_test_position(jai_jir::SourceSpan {
                file: jai_base::FileId(0),
                range: jai_base::TextRange::new(2, 4),
            })),
        )
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let local_owner = Rc::downgrade(&inputs);
    let mut machine = Machine::new().expect("machine");
    let input = start_input(Rc::clone(&inputs), key(1));
    let activation = machine.prepare_start(input.clone()).unwrap();
    assert_eq!(
        machine.start(&activation, input, &[]).unwrap(),
        super::ActivationStop::Failed
    );
    let fault = activation.observe(&machine).unwrap().fault.unwrap();
    drop(activation);
    drop(machine);
    drop(inputs);
    assert!(
        local_owner.upgrade().is_none(),
        "diagnostic ancestry must not retain coordinator services"
    );
    let expected_body = key(1);
    std::thread::spawn(move || {
        assert_eq!(fault.trace.len(), 1);
        let site = &fault.trace[0];
        assert_eq!(site.body(), &expected_body);
        assert_eq!(site.site(), Some(super::FaultSite::Terminator(entry)));
        assert!(matches!(
            site.function().unwrap().blocks[entry.0 as usize].terminator,
            Some(Terminator::Trap {
                kind: jai_jir::CheckKind::Assert
            })
        ));
    })
    .join()
    .expect("retained executable ancestry is usable on another thread");
}

#[test]
fn start_refusals_preserve_prepared_activation_and_allow_retry() {
    let mut fixture = Fixture::new();
    let s32 = fixture.primitive(PrimitiveType::S32);
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(vec![s32], vec![s32]));
    let entry = builder.create_block();
    let argument = builder
        .add_block_parameter(entry, s32, jai_jir::ValueClass::Runtime)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![argument],
            },
            None,
        )
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().expect("machine");
    let start = start_input(Rc::clone(&inputs), key(1));
    let activation = machine
        .prepare_start(start.clone())
        .expect("prepared activation");
    let argument = super::ExecutionArgument::scalar(&19_i32.to_le_bytes()).unwrap();

    let active_state = machine.take_activation(&activation).unwrap();
    let refused = machine
        .start(&activation, start.clone(), &[])
        .expect_err("an executing Activation is busy");
    assert_eq!(*refused.reason, super::StartRefusal::Busy);
    machine.restore_activation(&activation, active_state);

    let active_state = machine.take_activation(&activation).unwrap();
    let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        machine.with_activation_state(&activation, active_state, |_, _| {
            panic!("activation admission unwinds before execution");
        });
    }));
    assert!(unwound.is_err(), "the original panic must propagate");
    activation
        .check_start(&machine)
        .expect("unwind restores the prepared resident state for retry");

    let refused = machine
        .start(&activation, *refused.input, &[])
        .expect_err("the entry requires one argument");
    assert_eq!(*refused.reason, super::StartRefusal::WrongArgumentCount {
        expected: 1,
        actual: 0,
    });
    assert!(activation.observe(&machine).unwrap().stop.is_none());
    {
        let inner = machine.activation(&activation).unwrap();
        let run = inner.run.as_ref().expect("prepared Run remains resident");
        assert_eq!(run.stop(), &super::exec::RunStop::Prepared);
        assert_eq!(run.argument_count(), 0);
    }

    let other_machine = Machine::new().expect("other machine");
    let foreign = super::ExecutionArgument::encoded(
        jai_memory::Representation::initialized(&19_i32.to_le_bytes()).unwrap(),
        &other_machine,
    );
    let refused = machine
        .start(&activation, *refused.input, std::slice::from_ref(&foreign))
        .expect_err("the argument belongs to another execution world");
    assert_eq!(*refused.reason, super::StartRefusal::WrongWorld);
    assert!(activation.observe(&machine).unwrap().stop.is_none());
    assert_eq!(
        argument.representation().initialized_bytes(0..4).unwrap(),
        &19_i32.to_le_bytes()
    );

    assert_eq!(
        machine
            .start(&activation, *refused.input, std::slice::from_ref(&argument))
            .unwrap(),
        super::ActivationStop::Returned
    );
    let raw = activation
        .observe(&machine)
        .unwrap()
        .returned
        .expect("returned group is retained");
    assert_eq!(raw.len(), 1);
    assert!(raw.projection(1).is_err());
    assert_eq!(raw.bytes(0).unwrap(), &19_i32.to_le_bytes());
    let refused = machine
        .start(&activation, start, std::slice::from_ref(&argument))
        .expect_err("Start cannot be repeated");
    assert_eq!(*refused.reason, super::StartRefusal::AlreadyStarted);
    assert_eq!(raw.bytes(0).unwrap(), &19_i32.to_le_bytes());
    assert_eq!(raw.len(), 1);
}

#[test]
fn start_rejects_wrong_machine_and_program_before_mutation() {
    let mut fixture = Fixture::new();
    let s32 = fixture.primitive(PrimitiveType::S32);
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(vec![s32], vec![]));
    let entry = builder.create_block();
    builder
        .add_block_parameter(entry, s32, jai_jir::ValueClass::Runtime)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![] }, None)
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut activation_machine = Machine::new().expect("activation machine");
    let start = start_input(Rc::clone(&inputs), key(1));
    let activation = activation_machine
        .prepare_start(start.clone())
        .expect("prepared activation");
    let argument = super::ExecutionArgument::scalar(&0_i32.to_le_bytes()).unwrap();

    let mut wrong_machine = Machine::new().expect("wrong machine");
    let refused = wrong_machine
        .start(&activation, start.clone(), std::slice::from_ref(&argument))
        .expect_err("another Machine cannot start this Activation");
    assert_eq!(*refused.reason, super::StartRefusal::WrongWorld);
    assert!(
        activation
            .observe(&activation_machine)
            .unwrap()
            .stop
            .is_none()
    );

    let other_inputs = bodies.execution_inputs(&fixture.image());
    let refused = activation_machine
        .start(
            &activation,
            start_input(other_inputs, key(1)),
            std::slice::from_ref(&argument),
        )
        .expect_err("a replacement captured program is rejected");
    assert_eq!(*refused.reason, super::StartRefusal::WrongProgram);
    assert!(
        activation
            .observe(&activation_machine)
            .unwrap()
            .stop
            .is_none()
    );

    assert_eq!(
        activation_machine
            .start(&activation, start, std::slice::from_ref(&argument))
            .unwrap(),
        super::ActivationStop::Returned
    );
}

#[test]
fn prepare_start_preserves_stack_fault_input_and_machine_for_retry() {
    let fixture = Fixture::new();
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), Vec::new()));
    let entry = builder.create_block();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![] }, None)
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let source_owner = Rc::downgrade(&inputs);
    let input = start_input(Rc::clone(&inputs), key(1));
    let mut small_machine =
        Machine::with_arena(Arena::reserve(32 << 20).expect("small test arena"))
            .expect("machine without room for a stack");
    let functions_before = small_machine.procedures().functions.len();
    let failed = small_machine
        .prepare_start(input)
        .expect_err("taking a new stack exceeds the small arena");
    let super::StartPreparationFailure::Fault { input, fault } = failed else {
        panic!("stack exhaustion is a Fault, not a Start refusal");
    };
    assert!(fault.message.contains("memory") || fault.message.contains("allocation"));
    assert!(Rc::ptr_eq(&input.inputs, &inputs));
    assert_eq!(small_machine.instructions(), 0);
    assert_eq!(small_machine.procedures().functions.len(), functions_before);

    let mut machine = Machine::new().expect("retry machine");
    let activation = machine
        .prepare_start(*input)
        .expect("the original input remains retryable");
    assert!(activation.observe(&machine).unwrap().stop.is_none());
    drop(inputs);
    drop(activation);
    drop(machine);
    assert!(
        source_owner.upgrade().is_none(),
        "failed preparation must not retain the coordinator provider"
    );
}

#[test]
fn unpublished_reply_allocations_are_freed_on_encoding_failure() {
    let mut machine = Machine::new().expect("machine");
    let attempted = std::cell::Cell::new(None);
    let fault = machine
        .with_reply_allocations(|machine| -> Result<(), super::Fault> {
            let allocation = machine.allocate_reply_storage(32, 16)?;
            attempted.set(Some(allocation.address()));
            Err(super::Fault::new("reply encoding failed"))
        })
        .expect_err("the prepared reply fails");
    assert_eq!(fault.message, "reply encoding failed");
    let address = attempted.get().expect("allocation was recorded");
    assert_eq!(machine.memory.allocation_extent(address), None);

    let allocation = machine
        .with_reply_allocations(|machine| machine.allocate_reply_storage(32, 16))
        .expect("successful reply allocation commits");
    assert_eq!(
        machine.memory.allocation_extent(allocation.address()),
        Some(32)
    );
}

#[test]
fn reply_cleanup_failure_during_unwind_retains_the_original_panic_and_fault() {
    let mut machine = Machine::new().expect("machine");
    let policy = Arc::clone(machine.execution_policy());
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        machine.with_reply_allocations::<()>(|machine| {
            let allocation = machine.allocate_reply_storage(32, 16)?;
            machine.memory.free(allocation.address())?;
            panic!("original reply panic");
        })
    }))
    .expect_err("the original panic must propagate");
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"original reply panic"));
    let failures = policy.take_cleanup_failures();
    assert_eq!(failures.len(), 1);
    assert!(failures[0].message.contains("not a live heap allocation"));
    assert!(policy.take_cleanup_failures().is_empty());
}

#[test]
fn prepare_start_validates_context_presence_and_world() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let mut context_signature = signature(Vec::new(), Vec::new());
    context_signature.context_type = Some(s64);
    let mut builder = FunctionBuilder::new(SignatureId(1), context_signature);
    let entry = builder.create_block();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![] }, None)
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().expect("machine");

    let missing = start_input(Rc::clone(&inputs), key(1));
    let refused = machine
        .prepare_start(missing.clone())
        .expect_err("a contextful entry requires a Context");
    assert!(matches!(
        refused,
        super::StartPreparationFailure::Refused(refused)
            if *refused.reason == super::StartRefusal::InvalidContext
    ));

    let mut valid = missing;
    valid.context = Some(
        machine
            .memory
            .allocate(8, 8)
            .expect("local Context allocation")
            .retain(&machine),
    );
    let activation = machine
        .prepare_start(valid.clone())
        .expect("a local Context is admitted");
    let mut other_machine = Machine::new().expect("other machine");
    let foreign_context = other_machine
        .memory
        .allocate(8, 8)
        .expect("foreign Context allocation")
        .retain(&other_machine);
    let mut foreign = valid.clone();
    foreign.context = Some(foreign_context);
    let refused = machine
        .start(&activation, foreign, &[])
        .expect_err("a replacement Context from another world is rejected");
    assert_eq!(*refused.reason, super::StartRefusal::InvalidContext);
    assert!(activation.observe(&machine).unwrap().stop.is_none());
    assert_eq!(
        machine
            .start(&activation, valid.clone(), &[])
            .expect("rightful Context retry"),
        super::ActivationStop::Returned
    );

    let refused = other_machine
        .prepare_start(valid)
        .expect_err("a Context cannot be prepared on another Machine");
    assert!(matches!(
        refused,
        super::StartPreparationFailure::Refused(refused)
            if *refused.reason == super::StartRefusal::WrongWorld
    ));
}

#[test]
fn activation_reports_dependency_and_host_wait_descriptors() {
    let fixture = Fixture::new();
    let mut dependency_builder =
        FunctionBuilder::new(SignatureId(2), signature(Vec::new(), Vec::new()));
    dependency_builder.set_runtime(false);
    let dependency_entry = dependency_builder.create_block();
    let dependency_resume = dependency_builder.create_block();
    dependency_builder
        .set_terminator(
            dependency_entry,
            Terminator::Suspend {
                dependency: "provider".to_owned(),
                resume: dependency_resume,
                resume_arguments: Vec::new(),
            },
            None,
        )
        .unwrap();
    dependency_builder
        .set_terminator(
            dependency_resume,
            Terminator::Return { values: Vec::new() },
            None,
        )
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), host_effect_body());
    bodies
        .functions
        .insert(key(2), dependency_builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().expect("machine");

    let dependency_start = start_input(Rc::clone(&inputs), key(2));
    let dependency = machine
        .prepare_start(dependency_start.clone())
        .expect("dependency activation");
    assert_eq!(
        machine.start(&dependency, dependency_start, &[]).unwrap(),
        super::ActivationStop::Dependency(super::DependencyWaitDescriptor {
            name: "provider".to_owned(),
        })
    );
    assert_eq!(
        machine
            .advance(&dependency, super::ResumeRequest {
                expected_program: None,
                input: super::ResumeInput::Dependency,
            },)
            .unwrap(),
        super::ActivationStop::Returned
    );
    assert_eq!(
        machine.retire(&dependency),
        Err(super::RetirementRefusal::Terminal)
    );
    assert_eq!(
        dependency.observe(&machine).unwrap().stop,
        Some(super::ActivationStop::Returned)
    );

    let effect_start = start_input(inputs, key(1));
    let effect = machine
        .prepare_start(effect_start.clone())
        .expect("effect activation");
    let super::ActivationStop::HostEffect(wait) =
        machine.start(&effect, effect_start, &[]).unwrap()
    else {
        panic!("the request waits on the host");
    };
    assert_eq!(
        wait.request,
        jai_comptime_protocol::HostEffectRequest::Output {
            bytes: b"borrowed effect".to_vec(),
            error: false,
        }
    );
    let inner = machine.activation(&effect).unwrap();
    let run = inner
        .run
        .as_ref()
        .expect("effect activation retains its Run");
    assert!(
        wait.reply_slot.same_slot(
            &run.host_reply_slot()
                .expect("host wait owns its reply cell"),
        )
    );
    drop(inner);
    let payload = jai_comptime_protocol::HostEffectResult::Output { bytes_written: 17 };
    *wait.reply_slot.try_write().unwrap() = Some(jai_comptime_protocol::HostCompletion::Returned(
        Ok(payload.clone()),
    ));
    assert_eq!(
        machine
            .advance(&effect, super::ResumeRequest {
                expected_program: None,
                input: super::ResumeInput::ApplyCapturedReply,
            },)
            .unwrap(),
        super::ActivationStop::Returned
    );
    assert!(matches!(
        wait.reply_slot.try_read().unwrap().as_ref(),
        Some(jai_comptime_protocol::HostCompletion::Returned(Ok(result)))
            if result == &payload
    ));
}

#[test]
fn retirement_refuses_a_busy_activation_and_retires_a_waiting_one() {
    let fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), host_effect_body());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().expect("machine");
    let input = start_input(Rc::clone(&inputs), key(1));
    let activation = machine
        .prepare_start(input.clone())
        .expect("prepared Activation");
    let super::ActivationStop::HostEffect(wait) = machine
        .start(&activation, input.clone(), &[])
        .expect("host wait")
    else {
        panic!("the entry must wait for its host effect");
    };
    let active_state = machine.take_activation(&activation).unwrap();
    assert_eq!(
        machine.retire(&activation),
        Err(super::RetirementRefusal::Busy)
    );
    machine.restore_activation(&activation, active_state);
    assert!(matches!(
        activation.observe(&machine).unwrap().stop,
        Some(super::ActivationStop::HostEffect(current))
            if current == wait
    ));

    machine
        .retire(&activation)
        .expect("waiting Activation retires");
    assert_eq!(
        activation.observe(&machine).unwrap().stop,
        Some(super::ActivationStop::Retired)
    );
    assert_eq!(
        machine.retire(&activation),
        Err(super::RetirementRefusal::AlreadyRetired)
    );
    let refused = machine
        .start(&activation, input, &[])
        .expect_err("retired Activation cannot be restarted");
    assert_eq!(*refused.reason, super::StartRefusal::Retired);
}

#[test]
fn compiler_message_wait_without_begin_cursor_refuses_at_its_source() {
    let program = Bodies::default();
    let activation = super::ActivationIdentity::fresh();
    let span = jai_jir::SourceSpan {
        file: jai_base::FileId(775),
        range: jai_base::TextRange::new(12, 34),
    };
    let mut operation = 0;
    let mut applied = None;
    let fault = super::workspace::serve_workspace_operation(
        &program,
        activation,
        &mut operation,
        &mut applied,
        None,
        Some(span),
        None,
        super::WorkspaceOperation::WaitForMessage,
        None,
    )
    .expect_err("a message wait needs a begin-intercept reply cursor");
    assert_eq!(fault.source_span, Some(span));
    assert!(
        applied.is_none(),
        "refusal precedes Compiler service admission"
    );
}

#[test]
fn invalid_entry_arguments_do_not_reset_active_registers_or_load_the_entry() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let value = fixture.integer(7);
    let mut first = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![s64]));
    let first_entry = first.create_block();
    let result = first
        .append_constant(first_entry, s64, value, None)
        .unwrap();
    first
        .set_terminator(
            first_entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let mut second = FunctionBuilder::new(SignatureId(2), signature(Vec::new(), vec![]));
    let second_entry = second.create_block();
    second
        .set_terminator(second_entry, Terminator::Return { values: vec![] }, None)
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), first.finish().unwrap());
    bodies.functions.insert(key(2), second.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().expect("machine");
    drop(
        machine
            .run(
                Rc::clone(&inputs),
                &key(1),
                &[],
                None,
                jai_engine::RuntimeCheckMode::NONFATAL,
            )
            .expect("run the valid entry"),
    );
    let instructions = machine.instructions();
    let functions = machine.procedures().functions.len();
    assert!(instructions > 0);

    let Err(fault) = machine.run(
        inputs,
        &key(2),
        &[super::ExecutionArgument::scalar(&0_u64.to_le_bytes()).unwrap()],
        None,
        jai_engine::RuntimeCheckMode::NONFATAL,
    ) else {
        panic!("the wrong entry argument count is rejected");
    };
    assert!(fault.message.contains("takes 0 argument(s)"));
    assert_eq!(machine.instructions(), instructions);
    assert_eq!(machine.procedures().functions.len(), functions);
}

#[test]
fn foreign_entry_argument_and_context_are_rejected_before_register_reset() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let value = fixture.integer(7);
    let mut source = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![s64]));
    let source_entry = source.create_block();
    let result = source
        .append_constant(source_entry, s64, value, None)
        .unwrap();
    source
        .set_terminator(
            source_entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();

    let mut argument_entry = FunctionBuilder::new(SignatureId(3), signature(vec![s64], vec![]));
    let argument_block = argument_entry.create_block();
    argument_entry
        .add_block_parameter(argument_block, s64, jai_jir::ValueClass::Runtime)
        .unwrap();
    argument_entry
        .set_terminator(argument_block, Terminator::Return { values: vec![] }, None)
        .unwrap();

    let mut context_signature = signature(Vec::new(), vec![]);
    context_signature.context_type = Some(s64);
    let mut context_entry = FunctionBuilder::new(SignatureId(4), context_signature);
    let context_block = context_entry.create_block();
    context_entry
        .set_terminator(context_block, Terminator::Return { values: vec![] }, None)
        .unwrap();

    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), source.finish().unwrap());
    bodies
        .functions
        .insert(key(3), argument_entry.finish().unwrap());
    bodies
        .functions
        .insert(key(4), context_entry.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().expect("machine");
    drop(
        machine
            .run(
                Rc::clone(&inputs),
                &key(1),
                &[],
                None,
                jai_engine::RuntimeCheckMode::NONFATAL,
            )
            .expect("run a valid entry"),
    );
    let instructions = machine.instructions();
    let functions = machine.procedures().functions.len();

    let mut other_machine = Machine::new().expect("other machine");
    let super::Outcome::Returned(returned) = other_machine
        .run(
            Rc::clone(&inputs),
            &key(1),
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .expect("produce an argument from another machine")
    else {
        panic!("the source entry returns");
    };
    let foreign_argument = super::ExecutionArgument::returned(
        super::MachineValue::new(std::sync::Arc::new(returned), 0).unwrap(),
    );
    let Err(argument_fault) = machine.run(
        Rc::clone(&inputs),
        &key(3),
        &[foreign_argument],
        None,
        jai_engine::RuntimeCheckMode::NONFATAL,
    ) else {
        panic!("an argument from another machine is rejected");
    };
    assert!(argument_fault.message.contains("another execution world"));

    let context = other_machine
        .memory
        .allocate(8, 8)
        .expect("foreign Context")
        .retain(&other_machine);
    let Err(context_fault) = machine.run_with_context(
        inputs,
        &key(4),
        &context,
        &[],
        None,
        jai_engine::RuntimeCheckMode::NONFATAL,
    ) else {
        panic!("a Context from another machine is rejected");
    };
    assert!(context_fault.message.contains("another execution world"));
    assert_eq!(machine.instructions(), instructions);
    assert_eq!(machine.procedures().functions.len(), functions);
}

/// `a op b` for two constants of `ty`.
fn binary(
    fixture: &mut Fixture,
    ty: TypeId,
    a: i64,
    b: i64,
    op: BinaryOp,
    overflow: OverflowMode,
) -> Result<i64, String> {
    binary_with_overflow_check(
        fixture,
        ty,
        a,
        b,
        op,
        overflow,
        jai_engine::RuntimeCheckMode::NONFATAL,
    )
}

fn binary_with_overflow_check(
    fixture: &mut Fixture,
    ty: TypeId,
    a: i64,
    b: i64,
    op: BinaryOp,
    overflow: OverflowMode,
    overflow_check: jai_engine::RuntimeCheckMode,
) -> Result<i64, String> {
    let (a, b) = (fixture.integer(a), fixture.integer(b));
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![ty]));
    let entry = builder.create_block();
    let a = builder.append_constant(entry, ty, a, None).unwrap();
    let b = builder.append_constant(entry, ty, b, None).unwrap();
    let result = builder
        .append_binary(entry, ty, a, b, op, overflow, None)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    run_with_overflow_check(fixture, &bodies, &key(1), overflow_check)
}

#[test]
fn checked_arithmetic_modes_report_wrap_or_fault_and_wrapping_ops_stay_unchecked() {
    let mut fixture = Fixture::new();
    let s8 = fixture.primitive(PrimitiveType::S8);
    assert_eq!(
        binary(
            &mut fixture,
            s8,
            100,
            100,
            BinaryOp::Add,
            OverflowMode::Checked
        ),
        Ok(-56)
    );
    assert_eq!(
        binary(
            &mut fixture,
            s8,
            -128,
            -1,
            BinaryOp::Div,
            OverflowMode::Checked
        ),
        Ok(-128)
    );
    let fault = binary_with_overflow_check(
        &mut fixture,
        s8,
        100,
        100,
        BinaryOp::Add,
        OverflowMode::Checked,
        jai_engine::RuntimeCheckMode::FATAL,
    )
    .unwrap_err();
    assert!(fault.contains("100 + 100 does not fit in `s8`"), "{fault}");
    let fault = binary_with_overflow_check(
        &mut fixture,
        s8,
        -128,
        -1,
        BinaryOp::Div,
        OverflowMode::Checked,
        jai_engine::RuntimeCheckMode::FATAL,
    )
    .unwrap_err();
    assert!(fault.contains("-128 / -1 does not fit in `s8`"), "{fault}");
    assert_eq!(
        binary_with_overflow_check(
            &mut fixture,
            s8,
            100,
            100,
            BinaryOp::Add,
            OverflowMode::Checked,
            jai_engine::RuntimeCheckMode::OFF,
        ),
        Ok(-56)
    );
    assert_eq!(
        binary_with_overflow_check(
            &mut fixture,
            s8,
            -128,
            -1,
            BinaryOp::Div,
            OverflowMode::Checked,
            jai_engine::RuntimeCheckMode::OFF,
        ),
        Ok(-128)
    );
    assert_eq!(
        binary_with_overflow_check(
            &mut fixture,
            s8,
            100,
            100,
            BinaryOp::Add,
            OverflowMode::Wrapping,
            jai_engine::RuntimeCheckMode::FATAL,
        ),
        Ok(-56)
    );
    let fault = binary(&mut fixture, s8, 1, 0, BinaryOp::Div, OverflowMode::Checked).unwrap_err();
    assert!(fault.contains("division by zero"), "{fault}");
}

#[test]
fn a_loop_carries_its_counter_through_block_arguments() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let bool_type = fixture.primitive(PrimitiveType::Bool);
    let (zero, one, ten) = (fixture.integer(0), fixture.integer(1), fixture.integer(10));
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![s64]));
    let entry = builder.create_block();
    let head = builder.create_block();
    let done = builder.create_block();
    let zero = builder.append_constant(entry, s64, zero, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Branch {
                target: head,
                arguments: vec![zero, zero],
            },
            None,
        )
        .unwrap();
    let index = builder
        .add_block_parameter(head, s64, jai_jir::ValueClass::Runtime)
        .unwrap();
    let sum = builder
        .add_block_parameter(head, s64, jai_jir::ValueClass::Runtime)
        .unwrap();
    let one = builder.append_constant(head, s64, one, None).unwrap();
    let ten = builder.append_constant(head, s64, ten, None).unwrap();
    let next = builder
        .append_binary(
            head,
            s64,
            index,
            one,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    let total = builder
        .append_binary(
            head,
            s64,
            sum,
            next,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    let more = builder
        .append_compare(head, bool_type, next, ten, CompareOp::Less, None)
        .unwrap();
    builder
        .set_terminator(
            head,
            Terminator::ConditionalBranch {
                condition: more,
                then_target: head,
                then_arguments: vec![next, total],
                else_target: done,
                else_arguments: vec![total],
            },
            None,
        )
        .unwrap();
    let result = builder
        .add_block_parameter(done, s64, jai_jir::ValueClass::Runtime)
        .unwrap();
    builder
        .set_terminator(
            done,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    assert_eq!(run(&fixture, &bodies, &key(1)), Ok(55));
}

#[test]
fn an_int_written_to_memory_reads_back_as_its_bytes() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let u8_type = fixture.primitive(PrimitiveType::U8);
    let pointer_s64 = fixture.types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let pointer_u8 = fixture.types.intern(Type::Pointer {
        pointee: u8_type,
        typed: true,
    });
    let (value, one) = (fixture.integer(0x0102), fixture.integer(1));
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![u8_type]));
    let entry = builder.create_block();
    let slot = builder.add_stack_place(s64, 8);
    builder.append_alloc_stack(entry, slot, None).unwrap();
    let value = builder.append_constant(entry, s64, value, None).unwrap();
    builder.append_store(entry, slot, value, None).unwrap();
    let address = builder
        .append_address_of(entry, pointer_s64, slot, None)
        .unwrap();
    let bytes = builder
        .append_cast(entry, pointer_u8, address, CastKind::Pointer, None)
        .unwrap();
    let one = builder.append_constant(entry, s64, one, None).unwrap();
    let second = builder
        .append_pointer_offset(entry, pointer_u8, bytes, one, false, None)
        .unwrap();
    let target = builder
        .append_project_dereference(entry, second, u8_type, 1, None)
        .unwrap();
    let byte = builder.append_load(entry, target, None).unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![byte] }, None)
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    assert_eq!(
        run(&fixture, &bodies, &key(1)).map(|word| word & 0xFF),
        Ok(1)
    );
}

#[test]
fn a_direct_call_passes_arguments_and_returns_its_result() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let (six, seven) = (fixture.integer(6), fixture.integer(7));
    let multiply_signature = signature(vec![s64, s64], vec![s64]);
    let mut callee = FunctionBuilder::new(SignatureId(2), multiply_signature.clone());
    let entry = callee.create_block();
    let a = callee
        .add_block_parameter(entry, s64, jai_jir::ValueClass::Runtime)
        .unwrap();
    let b = callee
        .add_block_parameter(entry, s64, jai_jir::ValueClass::Runtime)
        .unwrap();
    let product = callee
        .append_binary(entry, s64, a, b, BinaryOp::Mul, OverflowMode::Checked, None)
        .unwrap();
    callee
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![product],
            },
            None,
        )
        .unwrap();
    let mut caller = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![s64]));
    caller.register_signature(SignatureId(2), multiply_signature);
    let entry = caller.create_block();
    let six = caller.append_constant(entry, s64, six, None).unwrap();
    let seven = caller.append_constant(entry, s64, seven, None).unwrap();
    let call = caller
        .append_call(
            entry,
            Callee::Direct {
                symbol: "multiply".into(),
                signature: SignatureId(2),
            },
            vec![six, seven],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    let result = call.first().copied().expect("call result");
    caller
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let caller = caller.finish().unwrap();
    let site = caller
        .instructions
        .iter()
        .find(|instruction| matches!(instruction.kind, jai_jir::InstructionKind::Call { .. }))
        .expect("call")
        .id;
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), caller);
    bodies.functions.insert(key(2), callee.finish().unwrap());
    bodies
        .calls
        .insert((key(1), site), DirectCallTarget::Body(key(2)));
    assert_eq!(run(&fixture, &bodies, &key(1)), Ok(42));

    let inputs = bodies.execution_inputs(&fixture.image());
    let owner = Rc::downgrade(&inputs);
    let mut machine = Machine::new().unwrap();
    let mut prepared = super::exec::prepare_empty(
        &mut machine,
        Rc::clone(&inputs),
        key(1),
        jai_engine::RuntimeCheckMode::NONFATAL,
    )
    .unwrap();
    machine
        .creator_services()
        .unwrap()
        .executables
        .borrow_mut()
        .clear();
    drop(inputs);
    assert!(
        owner.upgrade().is_none(),
        "initial decoding must not require a live coordinator for scalar calls"
    );
    let entry = machine
        .function_id_for_product(prepared.inputs(), &key(1))
        .unwrap();
    super::exec::initialize_entry(&mut machine, &mut prepared, entry, None).unwrap();
    let super::exec::Outcome::Returned(returned) =
        super::exec::resume(&mut machine, prepared, None).unwrap()
    else {
        panic!("both previously undecoded bodies return without local services");
    };
    assert_eq!(returned.bytes(0).unwrap(), &42_i64.to_le_bytes());
}

#[test]
fn the_default_allocator_keeps_signed_nonpositive_and_oom_semantics_distinct() {
    use jai_runtime_abi::allocator_mode;

    let mut machine = machine_with_heap_bytes(256);

    assert_eq!(
        call_default_allocator(&mut machine, allocator_mode::ALLOCATE, 0, 0, 0).unwrap(),
        0,
        "ALLOCATE of zero bytes"
    );
    assert_eq!(
        call_default_allocator(&mut machine, allocator_mode::ALLOCATE, -1, 0, 0).unwrap(),
        0,
        "ALLOCATE of a negative size"
    );
    assert_eq!(
        call_default_allocator(&mut machine, allocator_mode::ALLOCATE, i64::MIN, 0, 0).unwrap(),
        0,
        "ALLOCATE of the minimum signed size"
    );

    let block = call_default_allocator(&mut machine, allocator_mode::ALLOCATE, 16, 0, 0).unwrap();
    assert_ne!(block, 0);
    let pattern = [0x8D; 16];
    machine.memory.write(block, &pattern).unwrap();
    assert_eq!(
        call_default_allocator(&mut machine, allocator_mode::RESIZE, 512, 16, block).unwrap(),
        0,
        "positive resize exhaustion returns null"
    );
    assert_eq!(
        call_default_allocator(&mut machine, allocator_mode::ALLOCATE, 512, 0, 0).unwrap(),
        0,
        "positive allocation exhaustion returns null"
    );
    assert!(
        machine.memory.owns(block),
        "failed positive resize leaves the old allocation live"
    );
    assert_eq!(
        machine.memory.bytes(block, 16).unwrap(),
        pattern,
        "failed positive resize preserves the old bytes"
    );
    assert_eq!(
        call_default_allocator(&mut machine, allocator_mode::IS_THIS_YOURS, 0, 0, block).unwrap(),
        block,
        "the old block remains allocator-owned"
    );
    let invalid = call_default_allocator(&mut machine, allocator_mode::RESIZE, 16, 0, block + 1)
        .expect_err("an interior pointer is not heap exhaustion");
    assert!(invalid.message.contains("not a live heap allocation"));

    assert_eq!(
        call_default_allocator(&mut machine, allocator_mode::RESIZE, -1, 16, block).unwrap(),
        0,
        "negative RESIZE releases the old block"
    );
    assert!(!machine.memory.owns(block));
    assert!(
        call_default_allocator(&mut machine, allocator_mode::FREE, 0, 0, block).is_err(),
        "negative RESIZE releases exactly once"
    );

    let null_resize = call_default_allocator(&mut machine, allocator_mode::RESIZE, 16, -1, 0)
        .expect("positive RESIZE with null old memory allocates");
    assert_ne!(null_resize, 0);
    assert_eq!(
        call_default_allocator(&mut machine, allocator_mode::RESIZE, 0, 16, null_resize).unwrap(),
        0,
        "zero-size RESIZE frees and returns null"
    );
    assert!(!machine.memory.owns(null_resize));
    assert!(
        call_default_allocator(&mut machine, allocator_mode::FREE, 16, -1, null_resize).is_err(),
        "a second release remains a fault"
    );

    let minimum_resize =
        call_default_allocator(&mut machine, allocator_mode::ALLOCATE, 16, 0, 0).unwrap();
    assert_ne!(minimum_resize, 0);
    assert_eq!(
        call_default_allocator(
            &mut machine,
            allocator_mode::RESIZE,
            i64::MIN,
            16,
            minimum_resize
        )
        .unwrap(),
        0,
        "minimum signed RESIZE releases the old block"
    );
    assert!(!machine.memory.owns(minimum_resize));
}

#[test]
fn default_allocator_free_retires_an_exposed_allocation_without_waiting() {
    use jai_runtime_abi::allocator_mode;

    let mut machine = Machine::new().expect("machine");
    let allocation = machine.memory.allocate(8, 8).unwrap();
    let native_uses = match machine
        .memory
        .prepare_native_visibility(vec![allocation.reference.clone()])
        .unwrap()
    {
        super::memory::NativeVisibilityPreparation::Ready(uses) => uses,
        _ => panic!("ordinary allocation has no unresolved binder input"),
    };
    let arguments = [allocator_mode::FREE as u64, 0, 8, allocation.address(), 0]
        .map(|word| jai_memory::Representation::initialized(&word.to_le_bytes()).unwrap());
    let bodies = Bodies::default();
    let activation = super::ActivationIdentity::fresh();
    let mut operation = 1;
    let mut applied = None;
    let results = super::exec::call_host(
        &mut machine,
        &bodies,
        super::Host::DefaultAllocator,
        activation,
        &mut operation,
        &mut applied,
        &arguments,
    )
    .unwrap();
    let result = results.first().expect("allocator result");
    assert_eq!(
        u64::from_le_bytes(result.initialized_bytes(0..8).unwrap().try_into().unwrap()),
        0
    );
    assert!(!machine.memory.owns(allocation.address()));
    assert!(
        allocation
            .reference
            .read_value(machine.memory.domain(), 1)
            .is_err()
    );
    drop(native_uses);
}

#[test]
fn default_allocator_caps_writes_a_vm_owned_string_descriptor() {
    use jai_runtime_abi::allocator_mode;

    let mut machine = machine_with_heap_bytes(4096);
    let descriptor = machine
        .memory
        .allocate(16, 8)
        .expect("descriptor")
        .address();

    let caps =
        call_default_allocator(&mut machine, allocator_mode::CAPS, 0, 0, descriptor).expect("CAPS");
    assert_eq!(caps, jai_runtime_abi::DEFAULT_ALLOCATOR_CAPS);

    let result = machine.memory.bytes(descriptor, 16).unwrap();
    let count = u64::from_le_bytes(result[..8].try_into().unwrap());
    let data = u64::from_le_bytes(result[8..].try_into().unwrap());
    assert_eq!(count, jai_runtime_abi::DEFAULT_ALLOCATOR_NAME.len() as u64);
    let mut expected_name = jai_runtime_abi::DEFAULT_ALLOCATOR_NAME.as_bytes().to_vec();
    expected_name.push(0);
    assert_eq!(
        machine.memory.bytes(data, count + 1).unwrap(),
        expected_name
    );
}

#[test]
fn default_allocator_caps_writes_both_fields_to_an_external_descriptor() {
    use jai_runtime_abi::allocator_mode;

    let mut machine = machine_with_heap_bytes(4096);
    machine.memory.mark_foreign();
    let mut descriptor = [0_u64; 2];
    let address = descriptor.as_mut_ptr() as usize as u64;

    let caps =
        call_default_allocator(&mut machine, allocator_mode::CAPS, 0, 0, address).expect("CAPS");

    assert_eq!(caps, jai_runtime_abi::DEFAULT_ALLOCATOR_CAPS);
    assert_eq!(
        descriptor[0],
        jai_runtime_abi::DEFAULT_ALLOCATOR_NAME.len() as u64
    );
    let mut expected_name = jai_runtime_abi::DEFAULT_ALLOCATOR_NAME.as_bytes().to_vec();
    expected_name.push(0);
    assert_eq!(
        machine
            .memory
            .bytes(descriptor[1], descriptor[0] + 1)
            .unwrap(),
        expected_name
    );
}

#[test]
fn mandatory_context_allocation_reports_heap_exhaustion_as_a_fault() {
    let mut fixture = Fixture::new();
    let s128 = fixture.primitive(PrimitiveType::S128);
    let mut machine = machine_with_heap_bytes(8);

    let fault = machine
        .new_context(&fixture.image(), s128)
        .expect_err("mandatory Context allocation must not turn OOM into null");
    assert!(fault.message.contains("compile-time memory exhausted"));
}

#[test]
fn a_128_bit_integer_loads_back_from_memory() {
    let mut fixture = Fixture::new();
    let s128 = fixture.primitive(PrimitiveType::S128);
    let value = fixture.integer(-5);
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![s128]));
    let entry = builder.create_block();
    let slot = builder.add_stack_place(s128, 16);
    builder.append_alloc_stack(entry, slot, None).unwrap();
    let value = builder.append_constant(entry, s128, value, None).unwrap();
    builder.append_store(entry, slot, value, None).unwrap();
    let loaded = builder.append_load(entry, slot, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![loaded],
            },
            None,
        )
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let mut machine = Machine::new().expect("machine");
    let Ok(super::Outcome::Returned(results)) = machine.run(
        bodies.execution_inputs(&fixture.image()),
        &key(1),
        &[],
        None,
        jai_engine::RuntimeCheckMode::NONFATAL,
    ) else {
        panic!("the load did not return");
    };
    // All sixteen bytes: the upper half is where a short write would show.
    assert_eq!(results.bytes(0).unwrap(), (-5i128).to_le_bytes());
}

#[test]
fn a_negative_untyped_constant_casts_to_its_signed_value() {
    let mut fixture = Fixture::new();
    let untyped = fixture.types.intern(Type::UntypedInteger);
    let s64 = fixture.primitive(PrimitiveType::S64);
    let value = fixture.integer(-11);
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![s64]));
    let entry = builder.create_block();
    let value = builder
        .append_constant(entry, untyped, value, None)
        .unwrap();
    let cast = builder
        .append_cast(entry, s64, value, CastKind::LiteralFit, None)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![cast] }, None)
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    assert_eq!(run(&fixture, &bodies, &key(1)), Ok(-11));
}

#[test]
fn encoded_arguments_keep_the_exact_world_until_the_last_clone_drops() {
    let mut fixture = Fixture::new();
    let string = fixture.primitive(PrimitiveType::String);
    let inputs = Bodies::default().execution_inputs(&fixture.image());
    let source_owner = Rc::downgrade(&inputs);
    let mut machine = Machine::new().unwrap();
    let world = std::sync::Arc::downgrade(&machine.world);
    let domain = std::sync::Arc::downgrade(&machine.memory.retained_domain());
    let argument = machine
        .argument(
            &fixture.image(),
            &inputs,
            string,
            &ConstantValue::String(b"kept".to_vec()),
        )
        .unwrap();
    let (data_offset, _) = machine.descriptor_fields(&fixture.image(), string).unwrap();
    let Some(super::ReferenceInterpretation::Storage(storage)) = machine
        .reference_at(argument.representation(), data_offset)
        .unwrap()
    else {
        panic!("the encoded string carries its storage provenance");
    };
    let cloned = argument.clone();
    drop(inputs);
    assert!(source_owner.upgrade().is_none());
    drop(machine);
    let retained_world = world.upgrade().expect("the argument retains its world");
    let bytes = storage.read_value(retained_world.memory.domain(), 4);
    drop(retained_world);
    assert_eq!(bytes.unwrap().initialized_bytes(0..4).unwrap(), b"kept");
    drop(argument);
    assert!(
        world.upgrade().is_some(),
        "the last clone retains the world"
    );
    drop(cloned);
    assert!(world.upgrade().is_none());
    assert!(domain.upgrade().is_none());
}

#[test]
fn scalar_arguments_do_not_retain_coordinator_services() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(vec![s64], vec![s64]));
    let entry = builder.create_block();
    let value = builder
        .add_block_parameter(entry, s64, jai_jir::ValueClass::Runtime)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let source_owner = Rc::downgrade(&inputs);
    let mut machine = Machine::new().unwrap();
    let argument = machine
        .argument(
            &fixture.image(),
            &inputs,
            s64,
            &ConstantValue::Integer(17.into()),
        )
        .unwrap();
    drop(inputs);
    assert!(source_owner.upgrade().is_none());
    let super::Outcome::Returned(returned) = machine
        .run(
            bodies.execution_inputs(&fixture.image()),
            &key(1),
            &[argument],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap()
    else {
        panic!("the encoded scalar remains executable after its provider is released");
    };
    assert_eq!(returned.bytes(0).unwrap(), &17i64.to_le_bytes());
}

#[test]
fn execution_without_creator_services_refuses_at_the_operation_and_keeps_vm_work_usable() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let string = fixture.primitive(PrimitiveType::String);
    let name = fixture
        .constants
        .intern(ConstantValue::String(b"refused".to_vec()));
    let site = jai_jir::SourceSpan {
        file: jai_base::FileId(0),
        range: jai_base::TextRange::new(2, 4),
    };
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![s64]));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let name = builder.append_constant(entry, string, name, None).unwrap();
    let workspace = builder
        .append_compile_time_value(
            entry,
            s64,
            jai_jir::CompileTimeOp::CompilerCreateWorkspace { name },
            Some(debug_test_position(site)),
        )
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![workspace],
            },
            None,
        )
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let answer = fixture.integer(83);
    let text = fixture
        .constants
        .intern(ConstantValue::String(b"image-only".to_vec()));
    let mut pure = FunctionBuilder::new(SignatureId(2), signature(Vec::new(), vec![s64, string]));
    let entry = pure.create_block();
    let answer = pure.append_constant(entry, s64, answer, None).unwrap();
    let text = pure.append_constant(entry, string, text, None).unwrap();
    pure.set_terminator(
        entry,
        Terminator::Return {
            values: vec![answer, text],
        },
        None,
    )
    .unwrap();
    bodies.functions.insert(key(2), pure.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let refused = inputs.executable_product(&key(1));
    let pure = inputs.executable_product(&key(2));
    drop(inputs);
    let mut machine = Machine::new().unwrap();
    drop(machine.creator_services.take());
    let fault = {
        let _coordinator_store = bodies.workspaces.borrow_mut();
        let activation = machine
            .prepare_callback_activation(
                refused,
                None,
                jai_engine::RuntimeCheckMode::NONFATAL,
                jai_ffi::NativeEnvironment::ordinary().snapshot(),
            )
            .unwrap();
        assert!(matches!(
            machine
                .start(&activation, activation.prepared_input(&machine), &[])
                .unwrap(),
            super::ActivationStop::Failed
        ));
        activation.observe(&machine).unwrap().fault.unwrap()
    };
    assert!(
        fault
            .message
            .contains("requires coordinator-local compiler services"),
        "{fault:?}"
    );
    let [frame] = fault.trace.as_slice() else {
        panic!("the refused operation must retain its source frame: {fault:?}");
    };
    assert_eq!(frame.body(), &key(1));
    let Some(super::FaultSite::Instruction(instruction)) = frame.site() else {
        panic!("the refusal must name its Compiler instruction: {frame:?}");
    };
    let source = frame
        .function()
        .unwrap()
        .instruction_metadata(instruction)
        .runtime_source
        .as_ref()
        .expect("the diagnostic renderer receives the instruction's source")
        .span();
    assert_eq!(source.anchor().file, site.file);
    assert_eq!(source.anchor().span, site.range);
    assert!(bodies.workspaces.borrow().live_workspaces().is_empty());
    assert!(machine.local.parked_runs.borrow().is_empty());
    let activation = machine
        .prepare_callback_activation(
            pure,
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
            jai_ffi::NativeEnvironment::ordinary().snapshot(),
        )
        .unwrap();
    assert!(matches!(
        machine
            .start(&activation, activation.prepared_input(&machine), &[])
            .unwrap(),
        super::ActivationStop::Returned
    ));
    let returned = activation.observe(&machine).unwrap().returned.unwrap();
    assert_eq!(returned.bytes(0).unwrap(), &83i64.to_le_bytes());
    let text = returned.bytes(1).unwrap();
    assert_eq!(&text[..8], &10u64.to_le_bytes());
    let address = u64::from_le_bytes(text[8..16].try_into().unwrap());
    assert_eq!(machine.memory.bytes(address, 10).unwrap(), b"image-only");
}

#[test]
fn a_workspace_created_at_compile_time_receives_its_build_string() {
    check_workspace_service_world(false);
}

#[test]
fn workspace_service_unwind_restores_ownership_without_reissuing_requests() {
    check_workspace_service_world(true);
}

fn check_workspace_service_world(interrupt: bool) {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let string = fixture.primitive(PrimitiveType::String);
    let name = fixture
        .constants
        .intern(ConstantValue::String(b"generated".to_vec()));
    let text = fixture
        .constants
        .intern(ConstantValue::String(b"x :: 1;".to_vec()));
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![s64]));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let name = builder.append_constant(entry, string, name, None).unwrap();
    let workspace = builder
        .append_compile_time_value(
            entry,
            s64,
            jai_jir::CompileTimeOp::CompilerCreateWorkspace { name },
            None,
        )
        .unwrap();
    let text = builder.append_constant(entry, string, text, None).unwrap();
    let null_type = fixture.types.intern(Type::Null);
    let null = fixture.constants.intern(ConstantValue::Null);
    let target = builder
        .append_constant(entry, null_type, null, None)
        .unwrap();
    builder
        .append_compile_time(
            entry,
            jai_jir::CompileTimeOp::CompilerAddBuildString {
                target,
                source: text,
                workspace,
                origin: Some(Box::new(jai_base::SourceOrigin {
                    parent: jai_base::SourceOriginParent::Local(jai_base::FileId(1)),
                    call_site: jai_base::TextRange::new(0, 0),
                    definition_site: None,
                    label: "add_build_string".into(),
                })),
            },
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![workspace],
            },
            None,
        )
        .unwrap();
    let mut machine = Machine::new().unwrap();
    let requests = Rc::new(RefCell::new(Vec::new()));
    let mut bodies = Bodies {
        workspace_probe: Some(WorkspaceWorldProbe {
            execution: Rc::downgrade(&machine.local),
            requests: Rc::clone(&requests),
            drafts: Rc::default(),
            failure_at: None,
            panic_at: interrupt.then_some(1),
        }),
        ..Bodies::default()
    };
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let answer = fixture.integer(73);
    let mut independent = FunctionBuilder::new(SignatureId(2), signature(Vec::new(), vec![s64]));
    let entry = independent.create_block();
    let answer = independent
        .append_constant(entry, s64, answer, None)
        .unwrap();
    independent
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![answer],
            },
            None,
        )
        .unwrap();
    bodies
        .functions
        .insert(key(2), independent.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let input = start_input(Rc::clone(&inputs), key(1));
    let activation = machine.prepare_start(input.clone()).unwrap();
    let workspace_count = bodies.workspaces.borrow().live_workspaces().len();
    let started = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        machine.start(&activation, input.clone(), &[])
    }));
    assert!(
        machine.local.parked_runs.borrow().is_empty(),
        "the parked core returns to its owner"
    );
    if interrupt {
        let panic = started.expect_err("the service panic propagates after ownership restoration");
        assert_eq!(
            panic.downcast_ref::<&str>(),
            Some(&"workspace service interrupted")
        );
        {
            let inner = machine.activation(&activation).unwrap();
            let core = inner.run.as_ref().unwrap().core();
            assert!(core.stack.is_some());
            assert_eq!(core.workspace_operation, 2);
            assert!(matches!(
                core.applied.as_ref().unwrap().try_read().unwrap().as_ref(),
                Some(jai_comptime_protocol::HostCompletion::Unwound)
            ));
        }
        assert!(machine.start(&activation, input, &[]).is_err());
        assert_eq!(
            *requests.borrow(),
            [1],
            "the interrupted request is never replayed"
        );
        assert_eq!(
            bodies.workspaces.borrow().live_workspaces().len(),
            workspace_count + 1,
            "the performed creation survives interruption"
        );
        let super::Outcome::Returned(returned) = machine
            .run(
                inputs,
                &key(2),
                &[],
                None,
                jai_engine::RuntimeCheckMode::NONFATAL,
            )
            .unwrap()
        else {
            panic!("an independent run remains executable after service interruption");
        };
        assert_eq!(returned.bytes(0).unwrap(), 73i64.to_le_bytes());
        return;
    }
    assert_eq!(started.unwrap().unwrap(), super::ActivationStop::Returned);
    assert_eq!(*requests.borrow(), [1, 2]);
    let returned = activation.observe(&machine).unwrap().returned.unwrap();
    let public = i64::from_le_bytes(returned.bytes(0).unwrap().try_into().unwrap());
    let store = bodies.workspaces.borrow();
    let handle = store
        .resolve_public_handle(public)
        .expect("a live workspace");
    let sources = store.sources(handle).unwrap();
    assert_eq!(sources.len(), 1);
    assert_eq!(sources[0].kind, jai_engine::WorkspaceSourceKind::String);
    assert_eq!(sources[0].bytes, b"x :: 1;");
}

#[test]
fn indirect_add_build_string_requires_and_retains_call_origin_across_resume() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let string = fixture.primitive(PrimitiveType::String);
    let procedure = fixture.types.intern(Type::Procedure {
        parameters: vec![
            jai_semantic_model::ProcedureParameter {
                name: Some("source".into()),
                ty: string,
                default_source: None,
                using: false,
                policy: jai_semantic_model::ProcedureParameterPolicy::Runtime,
            },
            jai_semantic_model::ProcedureParameter {
                name: Some("workspace".into()),
                ty: s64,
                default_source: None,
                using: false,
                policy: jai_semantic_model::ProcedureParameterPolicy::Runtime,
            },
        ],
        returns: Vec::new(),
        return_names: Vec::new(),
        directives: Default::default(),
        must_returns: Vec::new(),
        generic_parameters: Vec::new(),
        calling_convention: jai_semantic_model::CallingConvention::Jai,
        context: false,
        variadic_parameter: None,
        specialization_key: Vec::new(),
    });
    let caller_key = key(1);
    let stub_key = key(2);
    let stub_signature = signature(vec![string, s64], Vec::new());

    let name = fixture
        .constants
        .intern(ConstantValue::String(b"resumed".to_vec()));
    let source = fixture
        .constants
        .intern(ConstantValue::String(b"child :: 1;".to_vec()));
    let mut caller_builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![s64]));
    caller_builder.set_runtime(false);
    caller_builder.register_signature(SignatureId(2), stub_signature.clone());
    let caller_entry = caller_builder.create_block();
    let name = caller_builder
        .append_constant(caller_entry, string, name, None)
        .unwrap();
    let workspace = caller_builder
        .append_compile_time_value(
            caller_entry,
            s64,
            jai_jir::CompileTimeOp::CompilerCreateWorkspace { name },
            None,
        )
        .unwrap();
    let source = caller_builder
        .append_constant(caller_entry, string, source, None)
        .unwrap();
    let function_ref_instruction = InstId(caller_builder.instruction_count() as u32);
    let function = caller_builder
        .append_function_ref(
            caller_entry,
            procedure,
            "add_build_string",
            SignatureId(2),
            None,
            None,
        )
        .unwrap();
    let call_instruction = InstId(caller_builder.instruction_count() as u32);
    caller_builder
        .append_call(
            caller_entry,
            Callee::Indirect {
                value: function,
                signature: SignatureId(2),
            },
            vec![source, workspace],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();

    let call_site_bytes: std::sync::Arc<[u8]> =
        std::sync::Arc::from(&b"writer(\"child :: 1;\", target);"[..]);
    let call_site = jai_base::TextRange::new(0, call_site_bytes.len());
    let parent = jai_base::SourceFile {
        id: jai_base::FileId(717),
        path: "meta.jai".into(),
        kind: jai_base::SourceKind::Physical,
        revision: jai_base::SourceRevision(4),
        lines: jai_base::LineIndex::new(&call_site_bytes),
        source: call_site_bytes,
        origin: None,
    };
    let owner = jai_base::UnitInstanceFingerprint([0x71; 32]);
    let snapshot = std::sync::Arc::new(jai_base::SourceOriginSnapshot::new(owner, parent, &[]));
    caller_builder.set_call_origin(
        call_instruction,
        std::sync::Arc::new(jai_base::SourceOrigin {
            parent: jai_base::SourceOriginParent::External(snapshot),
            call_site,
            definition_site: None,
            label: "procedure call".into(),
        }),
    );
    caller_builder
        .set_terminator(
            caller_entry,
            Terminator::Return {
                values: vec![workspace],
            },
            None,
        )
        .unwrap();

    let mut stub_builder = FunctionBuilder::new(SignatureId(2), stub_signature);
    stub_builder.set_runtime(false);
    let stub_entry = stub_builder.create_block();
    let resume = stub_builder.create_block();
    let source = stub_builder
        .add_block_parameter(stub_entry, string, jai_jir::ValueClass::Runtime)
        .unwrap();
    let workspace = stub_builder
        .add_block_parameter(stub_entry, s64, jai_jir::ValueClass::Runtime)
        .unwrap();
    stub_builder
        .set_terminator(
            stub_entry,
            Terminator::Suspend {
                dependency: "call-origin-resume".into(),
                resume,
                resume_arguments: Vec::new(),
            },
            None,
        )
        .unwrap();
    let null_type = fixture.types.intern(Type::Null);
    let null = fixture.constants.intern(ConstantValue::Null);
    let target = stub_builder
        .append_constant(resume, null_type, null, None)
        .unwrap();
    stub_builder
        .append_compile_time(
            resume,
            jai_jir::CompileTimeOp::CompilerAddBuildString {
                target,
                source,
                workspace,
                origin: None,
            },
            None,
        )
        .unwrap();
    stub_builder
        .set_terminator(resume, Terminator::Return { values: Vec::new() }, None)
        .unwrap();

    let mut caller_function = caller_builder.finish().unwrap();
    caller_function
        .instruction_metadata_mut(call_instruction)
        .source = Some(jai_jir::SourceSpan {
        file: jai_base::FileId(717),
        range: call_site,
    });
    let stub_function = stub_builder.finish().unwrap();
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(caller_key.clone(), caller_function.clone());
    bodies
        .functions
        .insert(stub_key.clone(), stub_function.clone());
    bodies.calls.insert(
        (caller_key.clone(), function_ref_instruction),
        DirectCallTarget::Body(stub_key.clone()),
    );

    let mut machine = Machine::new().expect("machine");
    let run = match machine
        .run(
            bodies.execution_inputs(&fixture.image()),
            &caller_key,
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .expect("caller runs until the stub suspends")
    {
        super::Outcome::Suspended { dependency, run } => {
            assert_eq!(dependency, "call-origin-resume");
            run
        },
        super::Outcome::Returned(_) => panic!("indirect stub returned before suspending"),
        super::Outcome::Exited { code, .. } => {
            panic!("indirect stub exited with {code} before suspending")
        },
        super::Outcome::Effect { request, .. } => {
            panic!("indirect stub requested a host effect: {request:?}")
        },
        super::Outcome::BinderInput { .. } => {
            panic!("indirect stub requested an unexpected binder input")
        },
        super::Outcome::GlobalInput { wait, .. } => {
            panic!("indirect stub requested pending global {:?}", wait.key())
        },
    };
    let inputs = std::sync::Arc::clone(run.inputs());
    let result = machine
        .resume(&*inputs, run, None)
        .expect("resume preserves the source owner");
    let returned = match result {
        super::Outcome::Returned(values) => values,
        super::Outcome::Exited { code, .. } => {
            panic!("indirect stub exited with {code} after resuming")
        },
        super::Outcome::Suspended { dependency, .. } => {
            panic!("indirect stub suspended again on {dependency}")
        },
        super::Outcome::Effect { request, .. } => {
            panic!("indirect stub requested a host effect after resuming: {request:?}")
        },
        super::Outcome::BinderInput { .. } => {
            panic!("indirect stub requested an unexpected binder input after resuming")
        },
        super::Outcome::GlobalInput { wait, .. } => {
            panic!(
                "indirect stub requested pending global {:?} after resuming",
                wait.key()
            )
        },
    };
    let public = i64::from_le_bytes(returned.bytes(0).unwrap()[..8].try_into().unwrap());
    let store = bodies.workspaces.borrow();
    let handle = store
        .resolve_public_handle(public)
        .expect("the generated-source workspace");
    let sources = store.sources(handle).expect("workspace sources");
    assert_eq!(sources.len(), 1);
    let origin = sources[0].origin.as_ref().expect("generated call origin");
    assert_eq!(origin.call_site, call_site);
    assert_eq!(origin.label, "add_build_string");
    let jai_base::SourceOriginParent::External(source) = &origin.parent else {
        panic!("VM lost the external source image");
    };
    assert_eq!(source.owner, jai_base::SourceOwnerIdentity::Instance(owner));
    assert_eq!(source.source.path, "meta.jai");
    assert_eq!(
        &source.source.source[origin.call_site.start as usize..origin.call_site.end as usize],
        b"writer(\"child :: 1;\", target);"
    );

    let mut originless_caller = caller_function;
    originless_caller
        .call_origins
        .remove(&call_instruction)
        .expect("the caller has a call-origin sidecar");
    let mut originless_bodies = Bodies::default();
    originless_bodies
        .functions
        .insert(caller_key.clone(), originless_caller);
    originless_bodies
        .functions
        .insert(stub_key.clone(), stub_function);
    originless_bodies.calls.insert(
        (caller_key.clone(), function_ref_instruction),
        DirectCallTarget::Body(stub_key),
    );
    let mut originless_machine = Machine::new().expect("originless machine");
    let run = match originless_machine
        .run(
            originless_bodies.execution_inputs(&fixture.image()),
            &caller_key,
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .expect("originless call suspends before consuming the missing origin")
    {
        super::Outcome::Suspended { run, .. } => run,
        _ => panic!("originless call did not reach the stub suspension"),
    };
    let inputs = std::sync::Arc::clone(run.inputs());
    let fault = match originless_machine.resume(&*inputs, run, None) {
        Err(super::ResumeFailure::Fault(fault)) => fault,
        Err(other) => panic!("unexpected refusal: {other:?}"),
        Ok(super::Outcome::Returned(_)) => {
            panic!("AddBuildString accepted a call without source origin")
        },
        Ok(super::Outcome::Exited { code, .. }) => {
            panic!("originless AddBuildString exited with {code}")
        },
        Ok(super::Outcome::Suspended { dependency, .. }) => {
            panic!("originless AddBuildString suspended again on {dependency}")
        },
        Ok(super::Outcome::Effect { request, .. }) => {
            panic!("originless AddBuildString requested a host effect: {request:?}")
        },
        Ok(super::Outcome::BinderInput { .. }) => {
            panic!("originless AddBuildString requested a binder input")
        },
        Ok(super::Outcome::GlobalInput { wait, .. }) => {
            panic!(
                "originless AddBuildString requested pending global {:?}",
                wait.key()
            )
        },
    };
    assert_eq!(
        fault.message,
        "add_build_string procedure value has no source-owned call origin"
    );
    assert!(fault.trace.iter().any(|site| {
        site.source_span()
            == Some(jai_jir::SourceSpan {
                file: jai_base::FileId(717),
                range: call_site,
            })
    }));
}

#[test]
fn unsupported_external_call_renders_one_sentence() {
    let fixture = Fixture::new();
    let external_signature = SignatureId(2);
    let mut caller = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), Vec::new()));
    caller.register_signature(external_signature, signature(Vec::new(), Vec::new()));
    let entry = caller.create_block();
    caller
        .append_call(
            entry,
            Callee::Direct {
                symbol: "unavailable_external_operation".into(),
                signature: external_signature,
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    caller
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let caller = caller.finish().unwrap();
    let call = caller
        .instructions
        .iter()
        .find(|instruction| matches!(instruction.kind, jai_jir::InstructionKind::Call { .. }))
        .expect("external call")
        .id;
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), caller);
    bodies
        .calls
        .insert((key(1), call), DirectCallTarget::External);

    assert_eq!(
        run(&fixture, &bodies, &key(1)),
        Err(
            "compile-time execution does not support calling the external procedure `unavailable_external_operation`"
                .into()
        )
    );
}

/// A body that keeps `value` in a stack place across a suspension on
/// `dependency` and returns it after resuming.
fn suspending_body(fixture: &mut Fixture, value: i64, dependency: &str) -> Function {
    let s64 = fixture.primitive(PrimitiveType::S64);
    let value = fixture.integer(value);
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![s64]));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let after = builder.create_block();
    let kept = builder.add_stack_place(s64, 8);
    builder.append_alloc_stack(entry, kept, None).unwrap();
    let value = builder.append_constant(entry, s64, value, None).unwrap();
    builder.append_store(entry, kept, value, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Suspend {
                dependency: dependency.into(),
                resume: after,
                resume_arguments: Vec::new(),
            },
            None,
        )
        .unwrap();
    let loaded = builder.append_load(after, kept, None).unwrap();
    builder
        .set_terminator(
            after,
            Terminator::Return {
                values: vec![loaded],
            },
            None,
        )
        .unwrap();
    builder.finish().unwrap()
}

fn context_suspending_body(
    fixture: &mut Fixture,
    signature_id: u32,
    first_wait: &str,
    restored_wait: &str,
) -> Function {
    let s64 = fixture.primitive(PrimitiveType::S64);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let mut builder =
        FunctionBuilder::new(SignatureId(signature_id), signature(Vec::new(), Vec::new()));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let restored = builder.create_block();
    let finish = builder.create_block();
    let local = builder.add_stack_place(s64, 8);
    builder.append_alloc_stack(entry, local, None).unwrap();
    let address = builder
        .append_address_of(entry, pointer, local, None)
        .unwrap();
    let initial = builder.append_context_push(entry, address, None).unwrap();
    let saved = builder.append_context_push(entry, initial, None).unwrap();
    builder.append_context_restore(entry, saved, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Suspend {
                dependency: first_wait.into(),
                resume: restored,
                resume_arguments: Vec::new(),
            },
            None,
        )
        .unwrap();
    // Skip an activation: a stack pop would re-publish the local pointer.
    builder
        .append_context_push(restored, address, None)
        .unwrap();
    builder
        .append_context_restore(restored, initial, None)
        .unwrap();
    builder
        .set_terminator(
            restored,
            Terminator::Suspend {
                dependency: restored_wait.into(),
                resume: finish,
                resume_arguments: Vec::new(),
            },
            None,
        )
        .unwrap();
    builder
        .set_terminator(finish, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    builder.finish().unwrap()
}

#[test]
fn interleaved_suspended_runs_keep_context_publication_local() {
    let mut fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies.functions.insert(
        key(1),
        context_suspending_body(&mut fixture, 1, "first", "first-restored"),
    );
    bodies.functions.insert(
        key(2),
        context_suspending_body(&mut fixture, 2, "second", "second-restored"),
    );
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().expect("machine");
    let suspend = |machine: &mut Machine, entry, expected: &str| match machine.run(
        Rc::clone(&inputs),
        &key(entry),
        &[],
        None,
        jai_engine::RuntimeCheckMode::NONFATAL,
    ) {
        Ok(super::Outcome::Suspended { dependency, run }) => {
            assert_eq!(dependency, expected);
            run
        },
        Ok(super::Outcome::Returned(_)) => panic!("entry returned before suspending"),
        Ok(super::Outcome::Exited { code, .. }) => {
            panic!("entry exited with {code} before suspending")
        },
        Ok(super::Outcome::Effect { request, .. }) => {
            panic!("entry requested a host effect: {request:?}")
        },
        Ok(super::Outcome::BinderInput { .. }) => {
            panic!("entry requested an unexpected binder input")
        },
        Ok(super::Outcome::GlobalInput { wait, .. }) => {
            panic!("entry requested unexpected pending global {:?}", wait.key())
        },
        Err(fault) => panic!("entry faulted before suspending: {fault:?}"),
    };
    let resume_to_wait =
        |machine: &mut Machine, run, expected: &str| match machine.resume(&*inputs, run, None) {
            Ok(super::Outcome::Suspended { dependency, run }) => {
                assert_eq!(dependency, expected);
                run
            },
            Ok(super::Outcome::Returned(_)) => panic!("entry returned before its second wait"),
            Ok(super::Outcome::Exited { code, .. }) => {
                panic!("entry exited with {code} before its second wait")
            },
            Ok(super::Outcome::Effect { request, .. }) => {
                panic!("entry requested a host effect: {request:?}")
            },
            Ok(super::Outcome::BinderInput { .. }) => {
                panic!("entry requested an unexpected binder input")
            },
            Ok(super::Outcome::GlobalInput { wait, .. }) => {
                panic!("entry requested unexpected pending global {:?}", wait.key())
            },
            Err(super::ResumeFailure::Fault(fault)) => {
                panic!("entry faulted before its second wait: {fault:?}")
            },
            Err(super::ResumeFailure::Refused(refused)) => {
                panic!("entry resume was refused: {:?}", refused.reason)
            },
        };

    let first = suspend(&mut machine, 1, "first");
    let second = suspend(&mut machine, 2, "second");
    let a = first.published_context(&machine);
    let b = second.published_context(&machine);
    assert_ne!(a, 0);
    assert_ne!(b, 0);
    assert_ne!(a, b);

    let first = resume_to_wait(&mut machine, first, "first-restored");
    assert_eq!(first.published_context(&machine), 0);
    assert_eq!(second.published_context(&machine), b);

    let second = resume_to_wait(&mut machine, second, "second-restored");
    assert_eq!(first.published_context(&machine), 0);
    assert_eq!(second.published_context(&machine), 0);

    for run in [first, second] {
        match machine.resume(&*inputs, run, None) {
            Ok(super::Outcome::Returned(values)) => assert!(values.is_empty()),
            Ok(super::Outcome::Exited { code, .. }) => panic!("entry exited with {code}"),
            Ok(super::Outcome::Suspended { dependency, .. }) => {
                panic!("entry suspended again on {dependency}")
            },
            Ok(super::Outcome::Effect { request, .. }) => {
                panic!("entry requested a host effect: {request:?}")
            },
            Ok(super::Outcome::BinderInput { .. }) => {
                panic!("entry requested an unexpected binder input")
            },
            Ok(super::Outcome::GlobalInput { wait, .. }) => {
                panic!("entry requested unexpected pending global {:?}", wait.key())
            },
            Err(super::ResumeFailure::Fault(fault)) => panic!("entry faulted: {fault:?}"),
            Err(super::ResumeFailure::Refused(refused)) => {
                panic!("entry resume was refused: {:?}", refused.reason)
            },
        }
    }
}

fn host_effect_body() -> Function {
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), Vec::new()));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let resume = builder.create_block();
    builder
        .set_terminator(
            entry,
            Terminator::HostEffect(Box::new(jai_jir::HostEffect {
                request: jai_comptime_protocol::HostEffectRequest::Output {
                    bytes: b"borrowed effect".to_vec(),
                    error: false,
                },
                arguments: Vec::new(),
                result: None,
                additional_results: Vec::new(),
                resume,
                resume_arguments: Vec::new(),
            })),
            None,
        )
        .unwrap();
    builder
        .set_terminator(resume, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    builder.finish().unwrap()
}

fn output_reply_then_trap_body(bytes_written_type: TypeId) -> Function {
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), Vec::new()));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let resume = builder.create_block();
    let bytes_written = builder
        .add_block_parameter(resume, bytes_written_type, jai_jir::ValueClass::Runtime)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::HostEffect(Box::new(jai_jir::HostEffect {
                request: jai_comptime_protocol::HostEffectRequest::Output {
                    bytes: b"reply then fault".to_vec(),
                    error: false,
                },
                arguments: Vec::new(),
                result: Some(bytes_written),
                additional_results: Vec::new(),
                resume,
                resume_arguments: Vec::new(),
            })),
            Some(debug_test_position(jai_jir::SourceSpan {
                file: jai_base::FileId(0),
                range: jai_base::TextRange::new(0, 1),
            })),
        )
        .unwrap();
    builder
        .set_terminator(
            resume,
            Terminator::Trap {
                kind: jai_jir::CheckKind::Assert,
            },
            Some(debug_test_position(jai_jir::SourceSpan {
                file: jai_base::FileId(0),
                range: jai_base::TextRange::new(0, 1),
            })),
        )
        .unwrap();
    builder.finish().unwrap()
}

#[test]
fn borrowed_effect_fault_retains_source_frames_and_refuses_reentry() {
    let fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), host_effect_body());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().expect("machine");
    let mut run = super::exec::prepare_empty(
        &mut machine,
        Rc::clone(&inputs),
        key(1),
        jai_engine::RuntimeCheckMode::NONFATAL,
    )
    .expect("prepare the entry");
    let entry_id = machine.function_id(&inputs, &key(1)).unwrap();
    super::exec::initialize_entry(&mut machine, &mut run, entry_id, None)
        .expect("initialize the entry");

    let super::exec::SegmentStop::Effect(request) =
        super::exec::resume_borrowed(&mut machine, &mut run, None)
    else {
        panic!("the first segment waits for its host effect");
    };
    assert!(matches!(
        &*request,
        jai_comptime_protocol::HostEffectRequest::Output { bytes, error: false }
            if bytes == b"borrowed effect"
    ));
    assert!(matches!(run.stop(), super::exec::RunStop::Waiting));
    let pending = run.pending_site().expect("pending host effect site");
    let slot = run.host_reply_slot().expect("Pending owns its reply cell");
    let frames = run.frame_count();
    let pc = run.current_frame_pc();
    let instructions = machine.instructions();

    let error = jai_comptime_protocol::EffectError::Denied {
        operation: std::borrow::Cow::Borrowed("output"),
    };
    let primary = super::Fault::host_effect(&request, &error);
    *slot.try_write().unwrap() = Some(jai_comptime_protocol::HostCompletion::Returned(Err(error)));
    let super::exec::SegmentStop::Fault(projected) =
        super::exec::resume_captured_reply_borrowed(&mut machine, &mut run, &slot, None)
    else {
        panic!("the captured host failure becomes the run's terminal fault");
    };
    assert_eq!(projected.message, primary.message);
    assert_eq!(projected.trace.len(), frames);
    assert!(
        run.core()
            .applied
            .as_ref()
            .expect("Applied is retained on failure")
            .same_slot(&slot)
    );
    assert!(matches!(
        slot.try_read().unwrap().as_ref(),
        Some(jai_comptime_protocol::HostCompletion::Returned(Err(_)))
    ));
    assert!(matches!(
        run.stop(),
        super::exec::RunStop::Failed(fault) if fault.message == primary.message
    ));
    assert_eq!(run.pending_site(), Some(pending));
    assert_eq!(run.frame_count(), frames);
    assert_eq!(run.current_frame_pc(), pc);
    assert_eq!(machine.instructions(), instructions);

    assert!(matches!(
        super::exec::resume_borrowed(&mut machine, &mut run, None),
        super::exec::SegmentStop::Refused(super::ResumeRefusal::Terminal)
    ));
    assert!(matches!(
        super::exec::resume_captured_reply_borrowed(&mut machine, &mut run, &slot, None),
        super::exec::SegmentStop::Refused(super::ResumeRefusal::Terminal)
    ));
    assert!(matches!(
        run.stop(),
        super::exec::RunStop::Failed(fault) if fault.message == primary.message
    ));
    assert_eq!(run.pending_site(), Some(pending));
    assert_eq!(run.frame_count(), frames);
    assert_eq!(run.current_frame_pc(), pc);
    assert_eq!(machine.instructions(), instructions);
    super::exec::abandon(&mut machine, *run);
}

#[test]
fn captured_reply_survives_encoding_and_a_later_segment_fault() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(key(1), output_reply_then_trap_body(s64));
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().expect("machine");
    let mut run = super::exec::prepare_empty(
        &mut machine,
        Rc::clone(&inputs),
        key(1),
        jai_engine::RuntimeCheckMode::NONFATAL,
    )
    .expect("prepare entry");
    let entry_id = machine.function_id(&inputs, &key(1)).unwrap();
    super::exec::initialize_entry(&mut machine, &mut run, entry_id, None)
        .expect("initialize entry");
    assert!(matches!(
        super::exec::resume_borrowed(&mut machine, &mut run, None),
        super::exec::SegmentStop::Effect(_)
    ));
    let slot = run.host_reply_slot().expect("Pending owns the cell");
    let payload = jai_comptime_protocol::HostEffectResult::Output { bytes_written: 29 };
    *slot.try_write().unwrap() = Some(jai_comptime_protocol::HostCompletion::Returned(Ok(
        payload.clone()
    )));

    let super::exec::SegmentStop::Fault(fault) =
        super::exec::resume_captured_reply_borrowed(&mut machine, &mut run, &slot, None)
    else {
        panic!("the resumed trap is terminal");
    };
    assert!(fault.message.contains("assert"));
    assert!(matches!(
        run.stop(),
        super::exec::RunStop::Failed(stored) if stored.message == fault.message
    ));
    assert_eq!(
        run.root_effect_result_bytes(0, 0, 8).unwrap(),
        &29_i64.to_le_bytes()
    );
    assert!(
        run.core()
            .applied
            .as_ref()
            .expect("Applied survives the fault")
            .same_slot(&slot)
    );
    assert!(matches!(
        slot.try_read().unwrap().as_ref(),
        Some(jai_comptime_protocol::HostCompletion::Returned(Ok(result)))
            if result == &payload
    ));
    super::exec::abandon(&mut machine, *run);
}

#[test]
fn failed_compiler_message_encoding_keeps_issued_request_and_releases_unpublished_storage() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let mut bodies = Bodies::default();
    bodies
        .record_types
        .insert("Message_Debug_Dump".to_owned(), s64);
    let mut store = jai_engine::WorkspaceStore::new();
    let workspace = store.create("message-layout-refusal").unwrap();
    let (_, cursor) = store.begin_intercept_with_cursor(workspace, 0).unwrap();
    store
        .report_debug_dump(workspace, "test", "invalid record layout")
        .unwrap();
    let observation = store.resolve_compiler_message_cursor(&cursor).unwrap();
    let jai_engine::CompilerMessageObservation::Selected { message, .. } = &observation else {
        panic!("the issued cursor selects the invalid-layout message");
    };
    let selected_sequence = message.sequence;
    bodies.workspace = Some(workspace);
    bodies.workspaces = Rc::new(RefCell::new(store));
    let store_id = bodies.workspaces.borrow().identity();
    let source_span = jai_jir::SourceSpan {
        file: jai_base::FileId(9450),
        range: jai_base::TextRange::new(21, 31),
    };
    let mut request = super::WorkspaceRequest::new(
        super::WorkspaceRequestIdentity {
            workspace_store: Some(store_id),
            workspace: Some(super::WorkspaceIdentity {
                store: store_id,
                handle: workspace,
            }),
            executable: None,
            source_owner: Some(jai_base::SourceOwnerIdentity::Instance(jai_base::UnitId(
                9450,
            ))),
            activation: super::ActivationIdentity::fresh(),
            operation: 1,
            source_span: Some(source_span),
            source_origin: None,
            report_source: None,
        },
        super::WorkspaceOperation::WaitForMessage,
    );
    request.compiler_message_cursor = Some(cursor.clone());
    request
        .retain_compiler_message(Some(message.clone()))
        .unwrap();
    let reply_slot = request.reply_slot.clone();
    let mut pointer_reply_prepared = false;
    let mut machine =
        Machine::with_arena(Arena::reserve((80 << 20) + 16).expect("small reply arena"))
            .expect("machine with one reply allocation available");
    let image = fixture.image();
    let fault = machine
        .publish_compiler_message(
            &image,
            &bodies,
            &cursor,
            &observation,
            |address, next_cursor| {
                let retained =
                    request.prepare_finish(Ok(super::WorkspaceReply::CompilerMessagePointer {
                        address,
                        cursor: next_cursor,
                    }))?;
                pointer_reply_prepared = true;
                Ok(move || retained.publish())
            },
        )
        .expect_err("invalid Message_Debug_Dump layout refuses before pointer reply");
    assert!(
        fault
            .message
            .contains("the Compiler module declares no Message"),
        "{fault:?}"
    );
    assert!(
        !pointer_reply_prepared,
        "the pointer reply was not prepared"
    );
    let retained = request.retained_reply().unwrap().unwrap().unwrap();
    assert!(matches!(
        retained,
        super::RetainedWorkspaceReply::CompilerMessageRaw {
            message: Some(retained)
        } if retained.sequence == selected_sequence
    ));
    assert!(
        reply_slot.same_slot(&request.reply_slot),
        "the original workspace request retains its reply cell"
    );
    let retry_sequence = match bodies
        .workspaces
        .borrow()
        .resolve_compiler_message_cursor(&cursor)
        .unwrap()
    {
        jai_engine::CompilerMessageObservation::Selected { commit, .. } => commit.sequence(),
        _ => panic!("layout refusal leaves the selected cursor unconsumed"),
    };
    assert_eq!(retry_sequence, selected_sequence);

    let recovered = machine
        .memory
        .allocate(8, 16)
        .expect("failed encoding returned its unpublished allocation");
    machine.memory.free(recovered.address()).unwrap();
}

#[test]
fn borrowed_runtime_fault_retains_frames_and_refuses_reentry() {
    let mut fixture = Fixture::new();
    let s8 = fixture.primitive(PrimitiveType::S8);
    let (left, right) = (fixture.integer(100), fixture.integer(100));
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![s8]));
    let entry = builder.create_block();
    let left = builder.append_constant(entry, s8, left, None).unwrap();
    let right = builder.append_constant(entry, s8, right, None).unwrap();
    let result = builder
        .append_binary(
            entry,
            s8,
            left,
            right,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().expect("machine");
    let mut run = super::exec::prepare_empty(
        &mut machine,
        Rc::clone(&inputs),
        key(1),
        jai_engine::RuntimeCheckMode::FATAL,
    )
    .expect("prepare the entry");
    let entry_id = machine.function_id(&inputs, &key(1)).unwrap();
    super::exec::initialize_entry(&mut machine, &mut run, entry_id, None)
        .expect("initialize the entry");

    let super::exec::SegmentStop::Fault(projected) =
        super::exec::resume_borrowed(&mut machine, &mut run, None)
    else {
        panic!("the checked addition faults");
    };
    assert!(projected.message.contains("does not fit in `s8`"));
    assert_eq!(projected.trace.len(), 1);
    let frames = run.frame_count();
    let pc = run.current_frame_pc();
    let instructions = machine.instructions();
    assert!(matches!(
        run.stop(),
        super::exec::RunStop::Failed(fault) if fault.message == projected.message
    ));

    assert!(matches!(
        super::exec::resume_borrowed(&mut machine, &mut run, None),
        super::exec::SegmentStop::Refused(super::ResumeRefusal::Terminal)
    ));
    assert!(matches!(
        super::exec::resume_captured_reply_borrowed(
            &mut machine,
            &mut run,
            &jai_comptime_protocol::HostReplySlot::new(),
            None,
        ),
        super::exec::SegmentStop::Refused(super::ResumeRefusal::Terminal)
    ));
    assert_eq!(run.frame_count(), frames);
    assert_eq!(run.current_frame_pc(), pc);
    assert_eq!(run.pending_site(), None);
    assert_eq!(machine.instructions(), instructions);
    super::exec::abandon(&mut machine, *run);
}

#[test]
fn borrowed_returned_run_refuses_resume_and_fault_without_mutation() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let value = fixture.integer(40);
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![s64]));
    let entry = builder.create_block();
    let value = builder.append_constant(entry, s64, value, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().expect("machine");
    let mut run = super::exec::prepare_empty(
        &mut machine,
        Rc::clone(&inputs),
        key(1),
        jai_engine::RuntimeCheckMode::NONFATAL,
    )
    .expect("prepare the entry");
    let entry_id = machine.function_id(&inputs, &key(1)).unwrap();
    super::exec::initialize_entry(&mut machine, &mut run, entry_id, None)
        .expect("initialize the entry");

    let super::exec::SegmentStop::Returned(values) =
        super::exec::resume_borrowed(&mut machine, &mut run, None)
    else {
        panic!("the run returns");
    };
    assert_eq!(values.len(), 1);
    assert!(matches!(run.stop(), super::exec::RunStop::Returned));
    let frames = run.frame_count();
    let pc = run.current_frame_pc();
    let instructions = machine.instructions();

    assert!(matches!(
        super::exec::resume_borrowed(&mut machine, &mut run, None),
        super::exec::SegmentStop::Refused(super::ResumeRefusal::Terminal)
    ));
    assert!(matches!(
        super::exec::resume_captured_reply_borrowed(
            &mut machine,
            &mut run,
            &jai_comptime_protocol::HostReplySlot::new(),
            None,
        ),
        super::exec::SegmentStop::Refused(super::ResumeRefusal::Terminal)
    ));
    assert!(matches!(run.stop(), super::exec::RunStop::Returned));
    assert_eq!(run.frame_count(), frames);
    assert_eq!(run.current_frame_pc(), pc);
    assert_eq!(run.pending_site(), None);
    assert_eq!(machine.instructions(), instructions);
    super::exec::abandon(&mut machine, *run);
}

#[test]
fn a_suspended_run_keeps_its_stack_while_another_run_uses_the_machine() {
    let mut fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(key(1), suspending_body(&mut fixture, 40, "first"));
    bodies
        .functions
        .insert(key(2), suspending_body(&mut fixture, 99, "second"));
    let mut machine = Machine::new().expect("machine");
    let image = fixture.image();
    let suspend = |machine: &mut Machine, entry| match machine.run(
        bodies.execution_inputs(&image),
        &key(entry),
        &[],
        None,
        jai_engine::RuntimeCheckMode::NONFATAL,
    ) {
        Ok(super::Outcome::Suspended { dependency, run }) => (dependency, run),
        _ => panic!("the run suspends"),
    };
    let returned = |outcome| match outcome {
        Ok(super::Outcome::Returned(values)) => i64::from_le_bytes(
            <[u8; 8]>::try_from(&values.bytes(0).unwrap()[..8]).expect("an s64 result"),
        ),
        _ => panic!("the run returns"),
    };
    let (_, alone) = suspend(&mut machine, 1);
    let before = machine.instructions();
    let alone = match machine.resume(&bodies, alone, None) {
        Err(super::ResumeFailure::Refused(refused)) => {
            assert_eq!(*refused.reason, super::ResumeRefusal::WrongProgram);
            assert_eq!(machine.instructions(), before);
            *refused.input
        },
        _ => panic!("an uncertified replacement capture was admitted"),
    };
    assert_eq!(
        returned({
            let inputs = std::sync::Arc::clone(alone.inputs());
            machine.resume(&*inputs, alone, None)
        }),
        40
    );
    let executed_alone = machine.instructions();
    let (first_waits_on, first) = suspend(&mut machine, 1);
    let (second_waits_on, second) = suspend(&mut machine, 2);
    assert_eq!(
        (first_waits_on.as_str(), second_waits_on.as_str()),
        ("first", "second")
    );
    // Each job keeps its own count across the other's run.
    assert_eq!(
        returned({
            let inputs = std::sync::Arc::clone(first.inputs());
            machine.resume(&*inputs, first, None)
        }),
        40
    );
    assert_eq!(machine.instructions(), executed_alone);
    assert_eq!(
        returned({
            let inputs = std::sync::Arc::clone(second.inputs());
            machine.resume(&*inputs, second, None)
        }),
        99
    );
    assert_eq!(machine.instructions(), executed_alone);
}

#[test]
fn decoded_call_targets_are_scoped_to_their_program_incarnation() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let caller_key = key(17);
    let first_callee_key = key(18);
    let second_callee_key = key(19);
    let callee_signature_id = SignatureId(2);
    let callee_signature = signature(Vec::new(), vec![s64]);
    let mut make_callee = |signature_id, value| {
        let constant = fixture.integer(value);
        let mut builder = FunctionBuilder::new(signature_id, callee_signature.clone());
        let block = builder.create_block();
        let value = builder.append_constant(block, s64, constant, None).unwrap();
        builder
            .set_terminator(
                block,
                Terminator::Return {
                    values: vec![value],
                },
                None,
            )
            .unwrap();
        builder.finish().unwrap()
    };
    let first_callee = make_callee(callee_signature_id, 11);
    let second_callee = make_callee(callee_signature_id, 22);
    let mut caller_builder =
        FunctionBuilder::new(SignatureId(17), signature(Vec::new(), vec![s64]));
    caller_builder.register_signature(callee_signature_id, callee_signature);
    let block = caller_builder.create_block();
    let call = caller_builder
        .append_call(
            block,
            Callee::Direct {
                symbol: "selected".into(),
                signature: callee_signature_id,
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    let call_site = InstId(caller_builder.instruction_count() as u32 - 1);
    let result = call.first().copied().expect("callee result");
    caller_builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let caller = caller_builder.finish().unwrap();
    let mut first = Bodies {
        incarnation: Some(jai_jir::JirProgramIncarnation::fresh()),
        ..Bodies::default()
    };
    first.functions.insert(caller_key.clone(), caller.clone());
    first
        .functions
        .insert(first_callee_key.clone(), first_callee);
    first.calls.insert(
        (caller_key.clone(), call_site),
        DirectCallTarget::Body(first_callee_key),
    );
    let mut second = Bodies {
        incarnation: Some(jai_jir::JirProgramIncarnation::fresh()),
        ..Bodies::default()
    };
    second.functions.insert(caller_key.clone(), caller);
    second
        .functions
        .insert(second_callee_key.clone(), second_callee);
    second.calls.insert(
        (caller_key.clone(), call_site),
        DirectCallTarget::Body(second_callee_key),
    );

    let image = fixture.image();
    let mut machine = Machine::new().expect("machine");
    for (program, expected) in [(&first, 11), (&second, 22)] {
        let outcome = machine
            .run(
                program.execution_inputs(&image),
                &caller_key,
                &[],
                None,
                jai_engine::RuntimeCheckMode::NONFATAL,
            )
            .expect("program returns");
        let super::Outcome::Returned(values) = outcome else {
            panic!("program returned its constant")
        };
        assert_eq!(
            i64::from_le_bytes(
                values.bytes(0).unwrap()[..8]
                    .try_into()
                    .expect("s64 result")
            ),
            expected
        );
    }
}

#[test]
fn a_suspended_run_rejects_a_different_program_incarnation() {
    let mut fixture = Fixture::new();
    let key = key(18);
    let mut first = Bodies {
        incarnation: Some(jai_jir::JirProgramIncarnation::fresh()),
        ..Bodies::default()
    };
    first
        .functions
        .insert(key.clone(), suspending_body(&mut fixture, 40, "first"));
    let mut second = Bodies {
        incarnation: Some(jai_jir::JirProgramIncarnation::fresh()),
        ..Bodies::default()
    };
    second
        .functions
        .insert(key.clone(), suspending_body(&mut fixture, 99, "second"));
    let image = fixture.image();
    let mut machine = Machine::new().expect("machine");
    let run = match machine
        .run(
            first.execution_inputs(&image),
            &key,
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .expect("first program suspends")
    {
        super::Outcome::Suspended { run, .. } => run,
        _ => panic!("first program did not suspend"),
    };
    let instructions = machine.instructions();
    let original = std::sync::Arc::clone(run.inputs());
    let address = &*run as *const super::Run;
    let refused = match machine.resume(&second, run, None) {
        Err(super::ResumeFailure::Refused(refused)) => refused,
        Err(other) => panic!("admission became a fault: {other:?}"),
        Ok(_) => panic!("a continuation cannot adopt another program"),
    };
    assert_eq!(*refused.reason, super::ResumeRefusal::WrongProgram);
    assert_eq!(machine.instructions(), instructions);
    assert!(std::sync::Arc::ptr_eq(refused.input.inputs(), &original));
    assert_eq!(&**refused.input as *const super::Run, address);
    let mut other_machine = Machine::new().unwrap();
    let refused = match other_machine.resume(&first, *refused.input, None) {
        Err(super::ResumeFailure::Refused(refused)) => refused,
        _ => panic!("another machine admitted the original run"),
    };
    assert_eq!(*refused.reason, super::ResumeRefusal::WrongMachine);
    assert_eq!(&**refused.input as *const super::Run, address);
    assert!(std::sync::Arc::ptr_eq(refused.input.inputs(), &original));
    assert_eq!(machine.instructions(), instructions);
    let super::Outcome::Returned(result) = machine.resume(&first, *refused.input, None).unwrap()
    else {
        panic!("rightful retry did not return")
    };
    assert_eq!(
        i64::from_le_bytes(result.bytes(0).unwrap().try_into().unwrap()),
        40
    );
}

#[test]
fn distinct_uncertified_input_captures_do_not_share_body_cache_entries() {
    let body_key = key(44);
    let inputs = |answer| {
        let mut fixture = Fixture::new();
        let s64 = fixture.primitive(PrimitiveType::S64);
        let constant = fixture.integer(answer);
        let mut builder = FunctionBuilder::new(SignatureId(44), signature(Vec::new(), vec![s64]));
        let entry = builder.create_block();
        let value = builder.append_constant(entry, s64, constant, None).unwrap();
        builder
            .set_terminator(
                entry,
                Terminator::Return {
                    values: vec![value],
                },
                None,
            )
            .unwrap();
        let mut bodies = Bodies::default();
        bodies
            .functions
            .insert(body_key.clone(), builder.finish().unwrap());
        bodies.execution_inputs(&fixture.image())
    };
    let first = inputs(121);
    let second = inputs(343);
    assert!(first.incarnation().is_none());
    assert!(second.incarnation().is_none());
    assert!(!Rc::ptr_eq(&first, &second));
    let mut machine = Machine::new().unwrap();
    for (input, expected) in [(first, 121_i64), (second, 343_i64)] {
        let super::Outcome::Returned(returned) = machine
            .run(
                input,
                &body_key,
                &[],
                None,
                jai_engine::RuntimeCheckMode::NONFATAL,
            )
            .unwrap()
        else {
            panic!("the exact captured body must return");
        };
        assert_eq!(returned.bytes(0).unwrap(), expected.to_le_bytes());
    }
}

#[test]
fn a_returned_fixed_array_reads_back_as_the_constant_it_was() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let triple = fixture.types.intern(Type::FixedArray {
        element: s64,
        length: 3,
    });
    let fields = [1, -2, 3]
        .map(|value| (None, fixture.integer(value)))
        .to_vec();
    let constant = fixture
        .constants
        .intern(ConstantValue::Aggregate { ty: triple, fields });
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![triple]));
    let entry = builder.create_block();
    let value = builder
        .append_constant(entry, triple, constant, None)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let mut machine = Machine::new().expect("machine");
    let image = fixture.image();
    let Ok(super::Outcome::Returned(values)) = machine.run(
        bodies.execution_inputs(&image),
        &key(1),
        &[],
        None,
        jai_engine::RuntimeCheckMode::NONFATAL,
    ) else {
        panic!("the run returns");
    };
    let mut out = ConstantInterner::default();
    let Some(ConstantValue::Aggregate { ty, fields }) = machine
        .constant(&image, triple, values.bytes(0).unwrap(), &mut out)
        .expect("decodes")
    else {
        panic!("a fixed array reads back as an aggregate");
    };
    assert_eq!(ty, triple);
    let items = fields
        .iter()
        .map(|(name, id)| (name.clone(), out.get(*id).cloned()))
        .collect::<Vec<_>>();
    assert_eq!(
        items,
        [1, -2, 3]
            .map(|value| (None, Some(ConstantValue::Integer(value.into()))))
            .to_vec()
    );
}

#[test]
fn suspended_run_retains_executable_identity_without_retaining_local_services() {
    let fixture = Fixture::new();
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), Vec::new()));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let resume = builder.create_block();
    builder
        .set_terminator(
            entry,
            Terminator::Suspend {
                dependency: "ready".into(),
                resume,
                resume_arguments: Vec::new(),
            },
            None,
        )
        .unwrap();
    builder
        .set_terminator(resume, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let body = key(1);
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(body.clone(), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let owner = Rc::downgrade(&inputs);
    let mut machine = Machine::new().unwrap();
    let super::Outcome::Suspended { dependency, run } = machine
        .run(
            Rc::clone(&inputs),
            &body,
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap()
    else {
        panic!("the entry suspends");
    };
    assert_eq!(dependency, "ready");
    let memory = machine.memory.retained_domain();
    drop(inputs);
    drop(machine);
    assert!(
        owner.upgrade().is_none(),
        "a suspended continuation must not retain local compiler service implementations"
    );
    assert_eq!(run.inputs().body(), &body);
    assert!(matches!(
        run.inputs().function().unwrap().blocks[entry.0 as usize].terminator,
        Some(Terminator::Suspend { .. })
    ));
    drop(run);
    drop(memory);
}

#[test]
fn decoded_vm_only_run_resumes_after_local_services_are_released() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(vec![s64], vec![s64]));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let resume = builder.create_block();
    let argument = builder
        .add_block_parameter(entry, s64, jai_jir::ValueClass::Runtime)
        .unwrap();
    let result = builder
        .add_block_parameter(resume, s64, jai_jir::ValueClass::Runtime)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Suspend {
                dependency: "ready".into(),
                resume,
                resume_arguments: vec![argument],
            },
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            resume,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let body = key(1);
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(body.clone(), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let owner = Rc::downgrade(&inputs);
    let mut machine = Machine::new().unwrap();
    let argument = super::ExecutionArgument::scalar(&73_i64.to_le_bytes()).unwrap();
    let super::Outcome::Suspended { dependency, run } = machine
        .run(
            Rc::clone(&inputs),
            &body,
            &[argument],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap()
    else {
        panic!("the entry suspends before returning its argument");
    };
    assert_eq!(dependency, "ready");
    machine
        .creator_services()
        .unwrap()
        .executables
        .borrow_mut()
        .clear();
    drop(inputs);
    assert!(owner.upgrade().is_none());
    let product = std::sync::Arc::clone(run.inputs());
    let super::Outcome::Returned(returned) = machine.resume(product.as_ref(), run, None).unwrap()
    else {
        panic!("decoded VM-only work needs no local service implementation");
    };
    assert_eq!(returned.bytes(0).unwrap(), &73_i64.to_le_bytes());
}

#[test]
fn decoded_body_cache_does_not_retain_coordinator_inputs() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let answer = fixture.integer(73);
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![s64]));
    let entry = builder.create_block();
    let answer = builder.append_constant(entry, s64, answer, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![answer],
            },
            None,
        )
        .unwrap();
    let body = key(1);
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(body.clone(), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let coordinator = Rc::downgrade(&inputs);
    let mut machine = Machine::new().unwrap();
    let super::Outcome::Returned(returned) = machine
        .run(
            Rc::clone(&inputs),
            &body,
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap()
    else {
        panic!("the cached body returns");
    };
    assert_eq!(returned.bytes(0).unwrap(), &73_i64.to_le_bytes());
    let function = machine.function_id(&inputs, &body).unwrap();
    let code = machine
        .load(&mut super::Registers::default(), function)
        .unwrap();
    drop(returned);
    drop(inputs);
    let world = std::sync::Arc::clone(&machine.world);
    drop(machine);
    assert!(
        coordinator.upgrade().is_none(),
        "the retained world and cached code keep executable facts, not live compiler services"
    );
    assert_eq!(code.product.body(), &body);
    let function = code.product.function().unwrap();
    assert_eq!(function.signatures[&function.signature].returns, [s64]);
    drop(world);
}

#[test]
fn captured_cache_identity_does_not_retain_coordinator_inputs() {
    let fixture = Fixture::new();
    let bodies = Bodies::default();
    let inputs = bodies.execution_inputs(&fixture.image());
    let other = bodies.execution_inputs(&fixture.image());
    let local_owner = Rc::downgrade(&inputs);
    let first = super::ExecutionInputKey::of(inputs.as_ref());
    let same = super::ExecutionInputKey::of(inputs.as_ref());
    let distinct = super::ExecutionInputKey::of(other.as_ref());
    drop(inputs);
    drop(other);
    assert!(
        local_owner.upgrade().is_none(),
        "cache identity retains only the immutable executable capture"
    );
    std::thread::spawn(move || {
        assert!(first == same);
        assert!(first != distinct);
        let mut cache = jai_base::HashMap::default();
        cache.insert(first, 73);
        cache.insert(distinct, 19);
        assert_eq!(cache.get(&same), Some(&73));
    })
    .join()
    .expect("capture identity has no coordinator-local custody");
}

#[test]
fn returned_stack_outlives_run_without_retaining_coordinator_inputs() {
    check_returned_stack_custody(false);
}

#[test]
fn returned_stack_outlives_activation_without_retaining_coordinator_inputs() {
    check_returned_stack_custody(true);
}

fn check_returned_stack_custody(use_activation: bool) {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let contents = fixture.integer(73);
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![pointer]));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let local = builder.add_stack_place(s64, 8);
    builder.append_alloc_stack(entry, local, None).unwrap();
    let contents = builder.append_constant(entry, s64, contents, None).unwrap();
    builder.append_store(entry, local, contents, None).unwrap();
    let address = builder
        .append_address_of(entry, pointer, local, None)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![address],
            },
            None,
        )
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let coordinator = Rc::downgrade(&inputs);
    let mut machine = Machine::new().unwrap();
    let returned = if use_activation {
        let activation_count = machine.local.activations.borrow().entries.len();
        let input = start_input(Rc::clone(&inputs), key(1));
        let activation = machine.prepare_start(input.clone()).unwrap();
        assert_eq!(
            machine.start(&activation, input, &[]).unwrap(),
            super::ActivationStop::Returned
        );
        let returned = activation.observe(&machine).unwrap().returned.unwrap();
        assert!(std::sync::Arc::ptr_eq(
            &returned,
            &activation.observe(&machine).unwrap().returned.unwrap()
        ));
        let public_handle = std::sync::Arc::downgrade(&returned);
        drop(returned);
        assert!(
            public_handle.upgrade().is_none(),
            "resident return data must not retain its public lifetime handle"
        );
        let returned =
            activation.observe(&machine).unwrap().returned.expect(
                "the resident result can be exported again after its public handle expires",
            );
        drop(activation);
        machine.reconcile_roots();
        assert_eq!(
            machine.local.activations.borrow().entries.len(),
            activation_count,
            "the result must retain stack custody without retaining its activation"
        );
        returned
    } else {
        let super::Outcome::Returned(returned) = machine
            .run(
                Rc::clone(&inputs),
                &key(1),
                &[],
                None,
                jai_engine::RuntimeCheckMode::NONFATAL,
            )
            .unwrap()
        else {
            panic!("the pointer-producing run returns");
        };
        std::sync::Arc::new(returned)
    };
    let value = super::MachineValue::new(std::sync::Arc::clone(&returned), 0).unwrap();
    let access = value.projection().memory().clone();
    let owner = std::sync::Arc::downgrade(&machine.memory.retained_domain());
    let probe = machine.memory.allocate(1, 1).unwrap().retain(&machine);
    let jai_memory::ReferenceObservation::Complete(super::ReferenceInterpretation::Storage(
        reference,
    )) = value.representation().reference(0..8).unwrap()
    else {
        panic!("the returned pointer retains its stack incarnation");
    };
    let reference = reference.clone();
    let detached = std::sync::Arc::clone(&returned.image.values);
    drop(returned);
    drop(machine);
    drop(inputs);
    assert!(
        coordinator.upgrade().is_none(),
        "the completed run no longer retains local services"
    );
    let pointee = access
        .with_owner(|domain| domain.read_reference(&reference, 8))
        .unwrap();
    assert_eq!(
        pointee.initialized_bytes(0..8).unwrap(),
        &73_i64.to_le_bytes()
    );
    drop(value);
    assert!(
        access
            .with_owner(|domain| domain.read_reference(&reference, 8))
            .is_err(),
        "the final returned-value owner retires the retained stack"
    );
    drop(probe);
    assert!(
        owner.upgrade().is_none(),
        "detached return values do not retain physical memory or stack custody"
    );
    std::thread::spawn(move || {
        assert_eq!(
            detached[0].initialized_bytes(0..8).unwrap(),
            &reference.address().to_le_bytes()
        );
        let jai_memory::ReferenceObservation::Complete(super::ReferenceInterpretation::Storage(
            copied,
        )) = detached[0].reference(0..8).unwrap()
        else {
            panic!("detached return facts preserve their original pointer interpretation");
        };
        assert!(copied.same_allocation(&reference));
    })
    .join()
    .expect("immutable return facts cross threads after their stack and world retire");
}

fn returned_pointer_fixture(contents: i64) -> (Fixture, Bodies, TypeId) {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let contents = fixture.integer(contents);
    let mut producer = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![pointer]));
    producer.set_runtime(false);
    let entry = producer.create_block();
    let local = producer.add_stack_place(s64, 8);
    producer.append_alloc_stack(entry, local, None).unwrap();
    let contents = producer
        .append_constant(entry, s64, contents, None)
        .unwrap();
    producer.append_store(entry, local, contents, None).unwrap();
    let address = producer
        .append_address_of(entry, pointer, local, None)
        .unwrap();
    producer
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![address],
            },
            None,
        )
        .unwrap();

    let mut identity = FunctionBuilder::new(
        SignatureId(2),
        signature(vec![pointer, pointer], vec![pointer]),
    );
    identity.set_runtime(false);
    let entry = identity.create_block();
    let _left = identity
        .add_block_parameter(entry, pointer, jai_jir::ValueClass::Runtime)
        .unwrap();
    let right = identity
        .add_block_parameter(entry, pointer, jai_jir::ValueClass::Runtime)
        .unwrap();
    identity
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![right],
            },
            None,
        )
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), producer.finish().unwrap());
    bodies.functions.insert(key(2), identity.finish().unwrap());
    (fixture, bodies, pointer)
}

#[test]
fn retained_capture_reads_independent_worlds_without_moving_their_owners() {
    let (left_fixture, left_bodies, pointer) = returned_pointer_fixture(37);
    let (right_fixture, right_bodies, _) = returned_pointer_fixture(83);
    let left_inputs = left_bodies.execution_inputs(&left_fixture.image());
    let right_inputs = right_bodies.execution_inputs(&right_fixture.image());
    let mut left = Machine::new().unwrap();
    let mut right = Machine::new().unwrap();
    let left_world = Arc::downgrade(&left.world);
    let right_world = Arc::downgrade(&right.world);
    let left_owner = std::sync::Arc::downgrade(&left.memory.retained_domain());
    let right_owner = std::sync::Arc::downgrade(&right.memory.retained_domain());
    let super::Outcome::Returned(left_value) = left
        .run(
            left_inputs,
            &key(1),
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap()
    else {
        panic!("the left producer returns");
    };
    let super::Outcome::Returned(right_value) = right
        .run(
            right_inputs,
            &key(1),
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap()
    else {
        panic!("the right producer returns");
    };
    let left_value = super::MachineValue::new(std::sync::Arc::new(left_value), 0).unwrap();
    let right_value = super::MachineValue::new(std::sync::Arc::new(right_value), 0).unwrap();
    drop(right.enter_world());
    let mut builder = crate::DataImageBuilder::new(
        &left_fixture.types,
        &left_fixture.aggregates,
        left_fixture.target,
    );
    builder
        .add_root("left", pointer, crate::Value::Machine {
            ty: pointer,
            value: left_value,
        })
        .unwrap();
    builder
        .add_root("right", pointer, crate::Value::Machine {
            ty: pointer,
            value: right_value,
        })
        .unwrap();
    let image = builder.build().unwrap();
    assert!(
        left_world.ptr_eq(&Arc::downgrade(&left.world)),
        "capture preserves the first shared owner"
    );
    assert!(
        right_world.ptr_eq(&Arc::downgrade(&right.world)),
        "capture preserves the independent shared owner"
    );
    assert_eq!(image.roots.len(), 2);
    let mut targets = Vec::new();
    for (name, expected) in [("left", 37i64), ("right", 83i64)] {
        let root = image.roots.iter().find(|root| root.symbol == name).unwrap();
        let relocation = image
            .relocations
            .iter()
            .find(|relocation| relocation.offset == root.offset)
            .unwrap();
        let jai_semantic_model::DataImageRelocationTarget::Allocation(symbol) = &relocation.target
        else {
            panic!("a retained root relocates to its own pointee allocation");
        };
        let allocation = image
            .allocations
            .iter()
            .find(|allocation| &allocation.symbol == symbol)
            .unwrap();
        let start = allocation.offset as usize;
        assert_eq!(&image.bytes[start..start + 8], &expected.to_le_bytes());
        targets.push(symbol);
    }
    assert_ne!(targets[0], targets[1]);
    drop(left);
    drop(right);
    assert!(left_owner.upgrade().is_none());
    assert!(right_owner.upgrade().is_none());
}

#[test]
fn returned_pointer_argument_chains_keep_storage_without_retaining_prior_results() {
    let (fixture, bodies, _) = returned_pointer_fixture(73);
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let super::Outcome::Returned(returned) = machine
        .run(
            Rc::clone(&inputs),
            &key(1),
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap()
    else {
        panic!("the producer returns a stack pointer");
    };
    let domain = machine.memory.retained_domain();
    let jai_memory::ReferenceObservation::Complete(super::ReferenceInterpretation::Storage(
        storage,
    )) = returned.image.values[0].reference(0..8).unwrap()
    else {
        panic!("the producer retains its pointer interpretation");
    };
    let storage = storage.clone();
    let mut returned = std::sync::Arc::new(returned);
    for _ in 0..2 {
        let prior = std::sync::Arc::downgrade(&returned);
        let argument =
            super::ExecutionArgument::returned(super::MachineValue::new(returned, 0).unwrap());
        let super::Outcome::Returned(next) = machine
            .run(
                Rc::clone(&inputs),
                &key(2),
                &[argument.clone(), argument],
                None,
                jai_engine::RuntimeCheckMode::NONFATAL,
            )
            .unwrap()
        else {
            panic!("the callee returns its second pointer argument");
        };
        assert!(
            prior.upgrade().is_none(),
            "argument custody retains storage receipts, not earlier result objects"
        );
        returned = std::sync::Arc::new(next);
    }
    assert_eq!(
        domain
            .read_reference(&storage, 8)
            .unwrap()
            .initialized_bytes(0..8)
            .unwrap(),
        &73_i64.to_le_bytes()
    );
    drop(returned);
    machine.reconcile_roots();
    assert!(
        domain.read_reference(&storage, 8).is_err(),
        "final result release retires the complete chain of argument roots"
    );
    let owner = std::sync::Arc::downgrade(&domain);
    drop(machine);
    drop(domain);
    assert!(owner.upgrade().is_none());
}

#[test]
fn faulted_pointer_arguments_release_their_retained_stack_roots() {
    let (fixture, mut bodies, pointer) = returned_pointer_fixture(73);
    let mut failing = FunctionBuilder::new(
        SignatureId(3),
        signature(vec![pointer, pointer], Vec::new()),
    );
    failing.set_runtime(false);
    let entry = failing.create_block();
    for _ in 0..2 {
        failing
            .add_block_parameter(entry, pointer, jai_jir::ValueClass::Runtime)
            .unwrap();
    }
    failing
        .set_terminator(
            entry,
            Terminator::Trap {
                kind: jai_jir::CheckKind::Assert,
            },
            Some(debug_test_position(jai_jir::SourceSpan {
                file: jai_base::FileId(0),
                range: jai_base::TextRange::new(0, 1),
            })),
        )
        .unwrap();
    bodies.functions.insert(key(3), failing.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let super::Outcome::Returned(returned) = machine
        .run(
            Rc::clone(&inputs),
            &key(1),
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap()
    else {
        panic!("the producer returns a stack pointer");
    };
    let domain = machine.memory.retained_domain();
    let jai_memory::ReferenceObservation::Complete(super::ReferenceInterpretation::Storage(
        storage,
    )) = returned.image.values[0].reference(0..8).unwrap()
    else {
        panic!("the producer retains its pointer interpretation");
    };
    let storage = storage.clone();
    let returned = std::sync::Arc::new(returned);
    let owner = std::sync::Arc::downgrade(&returned);
    let argument =
        super::ExecutionArgument::returned(super::MachineValue::new(returned, 0).unwrap());
    let fault = match machine.run(
        inputs,
        &key(3),
        &[argument.clone(), argument],
        None,
        jai_engine::RuntimeCheckMode::NONFATAL,
    ) {
        Err(fault) => fault,
        Ok(_) => panic!("the callee reaches its assertion trap"),
    };
    assert_eq!(fault.message, "assertion failed");
    assert!(owner.upgrade().is_none());
    machine.reconcile_roots();
    assert!(
        domain.read_reference(&storage, 8).is_err(),
        "fault cleanup releases every admitted alias of the returned stack"
    );
}

#[test]
fn inline_assembly_runs_on_the_processor_at_compile_time() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let (left, right) = (fixture.integer(29), fixture.integer(13));
    let binding = |name: &str, source: Option<jai_jir::ValueId>| jai_jir::InlineAsmBinding {
        name: name.into(),
        class: jai_asm_x64::InlineAsmRegisterClass::Gpr,
        fixed_register: None,
        value_extent: None,
        storage_extent: None,
        source_value: source,
        destination: match source {
            Some(_) => jai_jir::InlineAsmBindingDestination::None,
            None => jai_jir::InlineAsmBindingDestination::Result,
        },
        range: jai_base::TextRange { start: 0, end: 0 },
    };
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![s64]));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let left = builder.append_constant(entry, s64, left, None).unwrap();
    let right = builder.append_constant(entry, s64, right, None).unwrap();
    let plan_bindings = [
        jai_asm_x64::InlineAsmPlanBinding {
            slot: 0,
            name: "a".into(),
            class: jai_asm_x64::InlineAsmRegisterClass::Gpr,
            fixed_register: None,
            value_extent: None,
        },
        jai_asm_x64::InlineAsmPlanBinding {
            slot: 1,
            name: "b".into(),
            class: jai_asm_x64::InlineAsmRegisterClass::Gpr,
            fixed_register: None,
            value_extent: None,
        },
        jai_asm_x64::InlineAsmPlanBinding {
            slot: 2,
            name: "sum".into(),
            class: jai_asm_x64::InlineAsmRegisterClass::Gpr,
            fixed_register: None,
            value_extent: None,
        },
    ];
    let region = jai_jir::InlineAsmRegion {
        body_range: jai_base::TextRange { start: 0, end: 37 },
        feature_range: None,
        body: "sum: gpr; mov.q sum, a; add.q sum, b;".into(),
        bindings: vec![
            binding("a", Some(left)),
            binding("b", Some(right)),
            binding("sum", None),
        ],
        pins: Vec::new(),
        declared_features: Vec::new(),
        statements: vec![
            jai_jir::InlineAsmStatement {
                kind: jai_jir::InlineAsmStatementKind::Binding,
                range: jai_base::TextRange { start: 0, end: 9 },
                mnemonic: None,
                width: None,
                operands: Vec::new(),
                plan: None,
            },
            jai_jir::InlineAsmStatement {
                kind: jai_jir::InlineAsmStatementKind::Instruction,
                range: jai_base::TextRange { start: 10, end: 23 },
                mnemonic: Some(jai_base::TextRange { start: 10, end: 15 }),
                width: Some(jai_base::TextRange { start: 14, end: 15 }),
                operands: vec![
                    jai_jir::InlineAsmOperand {
                        kind: jai_jir::InlineAsmOperandKind::Name,
                        range: jai_base::TextRange { start: 16, end: 19 },
                        pin: None,
                    },
                    jai_jir::InlineAsmOperand {
                        kind: jai_jir::InlineAsmOperandKind::Name,
                        range: jai_base::TextRange { start: 21, end: 22 },
                        pin: None,
                    },
                ],
                plan: Some(
                    jai_asm_x64::select_inline_asm_plan("mov.q", &["sum", "a"], &plan_bindings)
                        .unwrap(),
                ),
            },
            jai_jir::InlineAsmStatement {
                kind: jai_jir::InlineAsmStatementKind::Instruction,
                range: jai_base::TextRange { start: 24, end: 37 },
                mnemonic: Some(jai_base::TextRange { start: 24, end: 29 }),
                width: Some(jai_base::TextRange { start: 28, end: 29 }),
                operands: vec![
                    jai_jir::InlineAsmOperand {
                        kind: jai_jir::InlineAsmOperandKind::Name,
                        range: jai_base::TextRange { start: 30, end: 33 },
                        pin: None,
                    },
                    jai_jir::InlineAsmOperand {
                        kind: jai_jir::InlineAsmOperandKind::Name,
                        range: jai_base::TextRange { start: 35, end: 36 },
                        pin: None,
                    },
                ],
                plan: Some(
                    jai_asm_x64::select_inline_asm_plan("add.q", &["sum", "b"], &plan_bindings)
                        .unwrap(),
                ),
            },
        ],
    };
    let results = builder
        .append_inline_asm(
            entry,
            region,
            vec![left, right],
            vec![s64],
            Vec::new(),
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: results }, None)
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let result = run(&fixture, &bodies, &key(1));
    if cfg!(target_arch = "x86_64") {
        assert_eq!(result, Ok(42));
    } else {
        assert!(result.unwrap_err().contains("x86-64 compiler host"));
    }
}

#[cfg(target_arch = "x86_64")]
#[test]
fn discarded_partial_asm_write_updates_memory_and_preserves_its_input_under_run() {
    let mut fixture = Fixture::new();
    let u64_type = fixture.primitive(PrimitiveType::U64);
    let pointer_type = fixture.types.intern(Type::Pointer {
        pointee: u64_type,
        typed: true,
    });
    let initial = 0x1122_3344_5566_7788u64;
    let mut builder = FunctionBuilder::new(
        SignatureId(5),
        signature(vec![u64_type], vec![u64_type, u64_type]),
    );
    builder.set_runtime(false);
    let entry = builder.create_block();
    let source = builder
        .add_block_parameter(entry, u64_type, jai_jir::ValueClass::Runtime)
        .unwrap();
    let output_place = builder.add_stack_place(u64_type, 8);
    builder
        .append_alloc_stack(entry, output_place, None)
        .unwrap();
    let zero = fixture.integer(0);
    let zero = builder
        .append_constant(entry, u64_type, zero, None)
        .unwrap();
    builder
        .append_store(entry, output_place, zero, None)
        .unwrap();
    let pointer = builder
        .append_address_of(entry, pointer_type, output_place, None)
        .unwrap();

    let plan_bindings = [
        jai_asm_x64::InlineAsmPlanBinding {
            slot: 0,
            name: "value".into(),
            class: jai_asm_x64::InlineAsmRegisterClass::Gpr,
            fixed_register: None,
            value_extent: Some(8),
        },
        jai_asm_x64::InlineAsmPlanBinding {
            slot: 1,
            name: "pointer".into(),
            class: jai_asm_x64::InlineAsmRegisterClass::Gpr,
            fixed_register: None,
            value_extent: Some(8),
        },
    ];
    let body = "mov.b value, 0xAA; mov.q [pointer], value;";
    let partial_start = body.find("mov.b").unwrap();
    let partial_end = body[partial_start..].find(';').unwrap() + partial_start + 1;
    let store_start = body[partial_end..].find("mov.q").unwrap() + partial_end;
    let partial =
        jai_asm_x64::select_inline_asm_plan("mov.b", &["value", "0xAA"], &plan_bindings).unwrap();
    let store =
        jai_asm_x64::select_inline_asm_plan("mov.q", &["[pointer]", "value"], &plan_bindings)
            .unwrap();
    let range = |start, end| jai_base::TextRange::new(start, end);
    let region = jai_jir::InlineAsmRegion {
        body_range: range(0, body.len()),
        feature_range: None,
        body: body.into(),
        bindings: vec![
            jai_jir::InlineAsmBinding {
                name: "value".into(),
                class: jai_asm_x64::InlineAsmRegisterClass::Gpr,
                fixed_register: None,
                value_extent: Some(8),
                storage_extent: None,
                source_value: Some(source),
                destination: jai_jir::InlineAsmBindingDestination::None,
                range: range(0, partial_start),
            },
            jai_jir::InlineAsmBinding {
                name: "pointer".into(),
                class: jai_asm_x64::InlineAsmRegisterClass::Gpr,
                fixed_register: None,
                value_extent: Some(8),
                storage_extent: None,
                source_value: Some(pointer),
                destination: jai_jir::InlineAsmBindingDestination::None,
                range: range(0, partial_start),
            },
        ],
        pins: Vec::new(),
        declared_features: Vec::new(),
        statements: vec![
            jai_jir::InlineAsmStatement {
                kind: jai_jir::InlineAsmStatementKind::Instruction,
                range: range(partial_start, partial_end),
                mnemonic: None,
                width: None,
                operands: Vec::new(),
                plan: Some(partial),
            },
            jai_jir::InlineAsmStatement {
                kind: jai_jir::InlineAsmStatementKind::Instruction,
                range: range(store_start, body.len()),
                mnemonic: None,
                width: None,
                operands: Vec::new(),
                plan: Some(store),
            },
        ],
    };
    builder
        .append_inline_asm(
            entry,
            region,
            vec![source, pointer],
            Vec::new(),
            Vec::new(),
            None,
        )
        .unwrap();
    let stored = builder.append_load(entry, output_place, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![source, stored],
            },
            None,
        )
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(5), builder.finish().unwrap());

    let mut machine = Machine::new().expect("machine");
    let arguments = [super::ExecutionArgument::scalar(&initial.to_le_bytes()).unwrap()];
    let values = match machine
        .run(
            bodies.execution_inputs(&fixture.image()),
            &key(5),
            &arguments,
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .expect("selected assembly runs in the compile-time machine")
    {
        super::Outcome::Returned(values) => values,
        super::Outcome::Exited { code, .. } => panic!("expected return, exited with {code}"),
        super::Outcome::Suspended { dependency, .. } => {
            panic!("expected return, suspended on {dependency}")
        },
        super::Outcome::Effect { request, .. } => {
            panic!("expected return, requested host effect {request:?}")
        },
        super::Outcome::BinderInput { .. } => {
            panic!("expected return, requested a binder input")
        },
        super::Outcome::GlobalInput { wait, .. } => {
            panic!("expected return, requested pending global {:?}", wait.key())
        },
    };
    assert_eq!(
        u64::from_le_bytes(values.bytes(0).unwrap().try_into().unwrap()),
        initial
    );
    assert_eq!(
        u64::from_le_bytes(values.bytes(1).unwrap().try_into().unwrap()),
        0x1122_3344_5566_77AA
    );
}

#[cfg(target_arch = "x86_64")]
#[test]
fn inline_assembly_applies_a_selected_cl_count_constraint() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let value_constant = fixture.integer(1);
    let count_constant = fixture.integer(5);
    let mut builder = FunctionBuilder::new(SignatureId(4), signature(Vec::new(), vec![s64]));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let value = builder
        .append_constant(entry, s64, value_constant, None)
        .unwrap();
    let count = builder
        .append_constant(entry, s64, count_constant, None)
        .unwrap();
    let plan_bindings = [
        jai_asm_x64::InlineAsmPlanBinding {
            slot: 0,
            name: "count".into(),
            class: jai_asm_x64::InlineAsmRegisterClass::Gpr,
            fixed_register: None,
            value_extent: None,
        },
        jai_asm_x64::InlineAsmPlanBinding {
            slot: 1,
            name: "value".into(),
            class: jai_asm_x64::InlineAsmRegisterClass::Gpr,
            fixed_register: None,
            value_extent: None,
        },
    ];
    let body = "shl.q value, count;";
    let plan =
        jai_asm_x64::select_inline_asm_plan("shl.q", &["value", "count"], &plan_bindings).unwrap();
    let result = builder
        .append_inline_asm(
            entry,
            jai_jir::InlineAsmRegion {
                body_range: jai_base::TextRange::new(0, body.len()),
                feature_range: None,
                body: body.into(),
                bindings: vec![
                    jai_jir::InlineAsmBinding {
                        name: "count".into(),
                        class: jai_asm_x64::InlineAsmRegisterClass::Gpr,
                        fixed_register: None,
                        value_extent: None,
                        storage_extent: None,
                        source_value: Some(count),
                        destination: jai_jir::InlineAsmBindingDestination::None,
                        range: jai_base::TextRange::new(13, 18),
                    },
                    jai_jir::InlineAsmBinding {
                        name: "value".into(),
                        class: jai_asm_x64::InlineAsmRegisterClass::Gpr,
                        fixed_register: None,
                        value_extent: None,
                        storage_extent: None,
                        source_value: Some(value),
                        destination: jai_jir::InlineAsmBindingDestination::Result,
                        range: jai_base::TextRange::new(6, 11),
                    },
                ],
                pins: Vec::new(),
                declared_features: Vec::new(),
                statements: vec![jai_jir::InlineAsmStatement {
                    kind: jai_jir::InlineAsmStatementKind::Instruction,
                    range: jai_base::TextRange::new(0, body.len()),
                    mnemonic: Some(jai_base::TextRange::new(0, 5)),
                    width: Some(jai_base::TextRange::new(4, 5)),
                    operands: vec![
                        jai_jir::InlineAsmOperand {
                            kind: jai_jir::InlineAsmOperandKind::Name,
                            range: jai_base::TextRange::new(6, 11),
                            pin: None,
                        },
                        jai_jir::InlineAsmOperand {
                            kind: jai_jir::InlineAsmOperandKind::Name,
                            range: jai_base::TextRange::new(13, 18),
                            pin: None,
                        },
                    ],
                    plan: Some(plan),
                }],
            },
            vec![count, value],
            vec![s64],
            Vec::new(),
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: result }, None)
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(4), builder.finish().unwrap());

    assert_eq!(run(&fixture, &bodies, &key(4)), Ok(32));
}

#[cfg(target_arch = "x86_64")]
fn run_inline_assembly_vector_source_copy(signature_id: u32, input: &[u32], expected: &[u32]) {
    assert_eq!(input.len(), expected.len());
    let extent = u8::try_from(std::mem::size_of_val(input)).unwrap();
    assert!(matches!(extent, 16 | 32));
    let mut fixture = Fixture::new();
    let u32_type = fixture.primitive(PrimitiveType::U32);
    let vector_type = fixture.types.intern(Type::FixedArray {
        element: u32_type,
        length: input.len() as u64,
    });
    let fields = input
        .iter()
        .map(|&value| (None, fixture.integer(i64::from(value))))
        .collect();
    let constant = fixture.constants.intern(ConstantValue::Aggregate {
        ty: vector_type,
        fields,
    });
    let mut builder = FunctionBuilder::new(
        SignatureId(signature_id),
        signature(Vec::new(), vec![vector_type, vector_type]),
    );
    builder.set_runtime(false);
    let entry = builder.create_block();
    let source = builder
        .append_constant(entry, vector_type, constant, None)
        .unwrap();
    let body = "value: vec; paddd.x value, value;";
    let plan = jai_asm_x64::select_inline_asm_plan("paddd.x", &["value", "value"], &[
        jai_asm_x64::InlineAsmPlanBinding {
            slot: 0,
            name: "value".into(),
            class: jai_asm_x64::InlineAsmRegisterClass::Vec,
            fixed_register: None,
            value_extent: Some(extent),
        },
    ])
    .unwrap();
    let outputs = builder
        .append_inline_asm(
            entry,
            jai_jir::InlineAsmRegion {
                body_range: jai_base::TextRange::new(0, body.len()),
                feature_range: None,
                body: body.into(),
                bindings: vec![jai_jir::InlineAsmBinding {
                    name: "value".into(),
                    class: jai_asm_x64::InlineAsmRegisterClass::Vec,
                    fixed_register: None,
                    value_extent: Some(extent),
                    storage_extent: None,
                    source_value: Some(source),
                    destination: jai_jir::InlineAsmBindingDestination::Result,
                    range: jai_base::TextRange::new(0, body.len()),
                }],
                pins: Vec::new(),
                declared_features: if extent == 32 {
                    vec![jai_asm_x64::InlineAsmFeature::Avx]
                } else {
                    Vec::new()
                },
                statements: vec![jai_jir::InlineAsmStatement {
                    kind: jai_jir::InlineAsmStatementKind::Instruction,
                    range: jai_base::TextRange::new(0, body.len()),
                    mnemonic: None,
                    width: None,
                    operands: Vec::new(),
                    plan: Some(plan),
                }],
            },
            vec![source],
            vec![vector_type],
            Vec::new(),
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![source, outputs[0]],
            },
            None,
        )
        .unwrap();
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(key(signature_id), builder.finish().unwrap());
    let mut machine = Machine::new().expect("machine");
    let execution = machine.run(
        bodies.execution_inputs(&fixture.image()),
        &key(signature_id),
        &[],
        None,
        jai_engine::RuntimeCheckMode::NONFATAL,
    );
    if extent == 32 && !super::asm::host_has_feature(jai_asm_x64::InlineAsmFeature::Avx) {
        let Err(fault) = execution else {
            panic!("expected AVX admission failure");
        };
        assert!(fault.message.contains("Avx"), "{}", fault.message);
        return;
    }
    let values = match execution.expect("selected vector plan executes in the compile-time machine")
    {
        super::Outcome::Returned(values) => values,
        super::Outcome::Exited { code, .. } => panic!("vector plan exited with {code}"),
        super::Outcome::Suspended { dependency, .. } => {
            panic!("vector plan suspended on {dependency}")
        },
        super::Outcome::Effect { request, .. } => {
            panic!("vector plan requested host effect {request:?}")
        },
        super::Outcome::BinderInput { .. } => {
            panic!("vector plan requested an unexpected binder input")
        },
        super::Outcome::GlobalInput { wait, .. } => {
            panic!("vector plan requested pending global {:?}", wait.key())
        },
    };
    let words = |values: &[u32]| {
        values
            .iter()
            .flat_map(|value| value.to_le_bytes())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        values.bytes(0).unwrap(),
        words(input),
        "CTFE changed the original source"
    );
    assert_eq!(
        values.bytes(1).unwrap(),
        words(expected),
        "CTFE lost a vector input lane"
    );
}

#[cfg(target_arch = "x86_64")]
#[test]
fn inline_assembly_ctfe_preserves_original_and_all_xmm_lanes() {
    run_inline_assembly_vector_source_copy(5601, &[1, 2, 3, 4], &[2, 4, 6, 8]);
}

#[cfg(target_arch = "x86_64")]
#[test]
fn inline_assembly_ctfe_preserves_original_and_ymm_upper_lanes() {
    run_inline_assembly_vector_source_copy(5602, &[1, 2, 3, 4, 101, 202, 303, 404], &[
        2, 4, 6, 8, 101, 202, 303, 404,
    ]);
}

#[cfg(target_arch = "x86_64")]
#[test]
fn inline_assembly_can_use_r15_without_corrupting_its_buffer() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let mut builder = FunctionBuilder::new(SignatureId(3), signature(Vec::new(), vec![s64]));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let body = "mov.q r15, 29; mov.q sum, r15;";
    let first_end = body.find(';').unwrap() + 1;
    let second_start = body.find("mov.q sum").unwrap();
    let first_register = body.find("r15").unwrap();
    let first_immediate = body.find("29").unwrap();
    let second_sum = second_start + body[second_start..].find("sum").unwrap();
    let second_register = body.rfind("r15").unwrap();
    let region = jai_jir::InlineAsmRegion {
        body_range: jai_base::TextRange::new(0, body.len()),
        feature_range: None,
        body: body.into(),
        bindings: vec![jai_jir::InlineAsmBinding {
            name: "sum".into(),
            class: jai_asm_x64::InlineAsmRegisterClass::Gpr,
            fixed_register: None,
            value_extent: None,
            storage_extent: None,
            source_value: None,
            destination: jai_jir::InlineAsmBindingDestination::Result,
            range: jai_base::TextRange::new(second_sum, second_sum + 3),
        }],
        pins: Vec::new(),
        declared_features: Vec::new(),
        statements: vec![
            jai_jir::InlineAsmStatement {
                kind: jai_jir::InlineAsmStatementKind::Instruction,
                range: jai_base::TextRange::new(0, first_end),
                mnemonic: Some(jai_base::TextRange::new(0, 5)),
                width: Some(jai_base::TextRange::new(4, 5)),
                operands: vec![
                    jai_jir::InlineAsmOperand {
                        kind: jai_jir::InlineAsmOperandKind::Register,
                        range: jai_base::TextRange::new(first_register, first_register + 3),
                        pin: None,
                    },
                    jai_jir::InlineAsmOperand {
                        kind: jai_jir::InlineAsmOperandKind::Immediate,
                        range: jai_base::TextRange::new(first_immediate, first_immediate + 2),
                        pin: None,
                    },
                ],
                plan: Some(
                    jai_asm_x64::select_inline_asm_plan("mov.q", &["r15", "29"], &[]).unwrap(),
                ),
            },
            jai_jir::InlineAsmStatement {
                kind: jai_jir::InlineAsmStatementKind::Instruction,
                range: jai_base::TextRange::new(second_start, body.len()),
                mnemonic: Some(jai_base::TextRange::new(second_start, second_start + 5)),
                width: Some(jai_base::TextRange::new(second_start + 4, second_start + 5)),
                operands: vec![
                    jai_jir::InlineAsmOperand {
                        kind: jai_jir::InlineAsmOperandKind::Name,
                        range: jai_base::TextRange::new(second_sum, second_sum + 3),
                        pin: None,
                    },
                    jai_jir::InlineAsmOperand {
                        kind: jai_jir::InlineAsmOperandKind::Register,
                        range: jai_base::TextRange::new(second_register, second_register + 3),
                        pin: None,
                    },
                ],
                plan: Some(
                    jai_asm_x64::select_inline_asm_plan("mov.q", &["sum", "r15"], &[
                        jai_asm_x64::InlineAsmPlanBinding {
                            slot: 0,
                            name: "sum".into(),
                            class: jai_asm_x64::InlineAsmRegisterClass::Gpr,
                            fixed_register: None,
                            value_extent: None,
                        },
                    ])
                    .unwrap(),
                ),
            },
        ],
    };
    let results = builder
        .append_inline_asm(entry, region, Vec::new(), vec![s64], Vec::new(), None)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: results }, None)
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(3), builder.finish().unwrap());

    assert_eq!(run(&fixture, &bodies, &key(3)), Ok(29));
}

#[cfg(target_arch = "x86_64")]
#[test]
fn inline_assembly_executes_a_ymm_plan_and_returns_all_lanes() {
    let mut fixture = Fixture::new();
    let u32_type = fixture.primitive(PrimitiveType::U32);
    let wide = fixture.types.intern(Type::FixedArray {
        element: u32_type,
        length: 8,
    });
    let fields = [1, 2, 3, 4, 5, 6, 7, 8]
        .map(|value| (None, fixture.integer(value)))
        .to_vec();
    let constant = fixture
        .constants
        .intern(ConstantValue::Aggregate { ty: wide, fields });
    let mut builder = FunctionBuilder::new(SignatureId(2), signature(Vec::new(), vec![wide]));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let input = builder
        .append_constant(entry, wide, constant, None)
        .unwrap();
    let body = "xorps.y value, value;";
    let plan = jai_asm_x64::select_inline_asm_plan("xorps.y", &["value", "value"], &[
        jai_asm_x64::InlineAsmPlanBinding {
            slot: 0,
            name: "value".into(),
            class: jai_asm_x64::InlineAsmRegisterClass::Vec,
            fixed_register: None,
            value_extent: Some(32),
        },
    ])
    .unwrap();
    let region = jai_jir::InlineAsmRegion {
        body_range: jai_base::TextRange::new(0, body.len()),
        feature_range: None,
        body: body.into(),
        bindings: vec![jai_jir::InlineAsmBinding {
            name: "value".into(),
            class: jai_asm_x64::InlineAsmRegisterClass::Vec,
            fixed_register: None,
            value_extent: Some(32),
            storage_extent: None,
            source_value: Some(input),
            destination: jai_jir::InlineAsmBindingDestination::Result,
            range: jai_base::TextRange::new(0, body.len()),
        }],
        pins: Vec::new(),
        declared_features: Vec::new(),
        statements: vec![jai_jir::InlineAsmStatement {
            kind: jai_jir::InlineAsmStatementKind::Instruction,
            range: jai_base::TextRange::new(0, body.len()),
            mnemonic: Some(jai_base::TextRange::new(0, 7)),
            width: Some(jai_base::TextRange::new(6, 7)),
            operands: vec![
                jai_jir::InlineAsmOperand {
                    kind: jai_jir::InlineAsmOperandKind::Name,
                    range: jai_base::TextRange::new(8, 13),
                    pin: None,
                },
                jai_jir::InlineAsmOperand {
                    kind: jai_jir::InlineAsmOperandKind::Name,
                    range: jai_base::TextRange::new(15, 20),
                    pin: None,
                },
            ],
            plan: Some(plan),
        }],
    };
    let results = builder
        .append_inline_asm(entry, region, vec![input], vec![wide], Vec::new(), None)
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: results }, None)
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(2), builder.finish().unwrap());
    let mut machine = Machine::new().expect("machine");
    let image = fixture.image();
    let execution = machine.run(
        bodies.execution_inputs(&image),
        &key(2),
        &[],
        None,
        jai_engine::RuntimeCheckMode::NONFATAL,
    );
    if !super::asm::host_has_feature(jai_asm_x64::InlineAsmFeature::Avx) {
        let Err(fault) = execution else {
            panic!("CTFE must reject a host without AVX");
        };
        assert!(fault.message.contains("Avx"), "{}", fault.message);
        return;
    }
    let super::Outcome::Returned(values) = execution.expect("AVX host executes the selected plan")
    else {
        panic!("inline assembly run suspends");
    };
    let mut out = ConstantInterner::default();
    let Some(ConstantValue::Aggregate { fields, .. }) = machine
        .constant(&image, wide, values.bytes(0).unwrap(), &mut out)
        .expect("decodes")
    else {
        panic!("the fixed array reads back as an aggregate");
    };
    assert_eq!(
        fields
            .iter()
            .map(|(_, value)| out.get(*value).cloned())
            .collect::<Vec<_>>(),
        vec![Some(ConstantValue::Integer(0.into())); 8]
    );
}

/// A body that counts to `limit` and returns the count.
fn counting_loop(fixture: &mut Fixture, s64: TypeId, limit: i64) -> Function {
    let bool_type = fixture.primitive(PrimitiveType::Bool);
    let (zero, one, end) = (
        fixture.integer(0),
        fixture.integer(1),
        fixture.integer(limit),
    );
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![s64]));
    let entry = builder.create_block();
    let head = builder.create_block();
    let done = builder.create_block();
    let zero = builder.append_constant(entry, s64, zero, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Branch {
                target: head,
                arguments: vec![zero],
            },
            None,
        )
        .unwrap();
    let index = builder
        .add_block_parameter(head, s64, jai_jir::ValueClass::Runtime)
        .unwrap();
    let one = builder.append_constant(head, s64, one, None).unwrap();
    let end = builder.append_constant(head, s64, end, None).unwrap();
    let next = builder
        .append_binary(
            head,
            s64,
            index,
            one,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    let more = builder
        .append_compare(head, bool_type, next, end, CompareOp::Less, None)
        .unwrap();
    builder
        .set_terminator(
            head,
            Terminator::ConditionalBranch {
                condition: more,
                then_target: head,
                then_arguments: vec![next],
                else_target: done,
                else_arguments: vec![next],
            },
            None,
        )
        .unwrap();
    let result = builder
        .add_block_parameter(done, s64, jai_jir::ValueClass::Runtime)
        .unwrap();
    builder
        .set_terminator(
            done,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    builder.finish().unwrap()
}

#[test]
fn a_run_stops_where_its_instruction_budget_ends() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(key(1), counting_loop(&mut fixture, s64, 1_000_000));
    let mut machine = Machine::new().expect("machine");
    let budget = crate::VmExecutionBudget::with_instruction_limit(1000);
    let outcome = machine.run(
        bodies.execution_inputs(&fixture.image()),
        &key(1),
        &[],
        Some(&budget),
        jai_engine::RuntimeCheckMode::NONFATAL,
    );
    assert_eq!(
        outcome.err().map(|fault| fault.into_detail().message),
        Some("compile-time execution exceeded the configured instruction limit".to_owned())
    );
    assert!(machine.instructions() > 0);
}

/// Hands out record images in order, each numbering its records from zero
/// the way every run's lease does.
struct Records(std::cell::RefCell<Vec<super::TypeInfoImage>>);

impl Program for Records {
    fn selected_type_info_image(
        &self,
        handle: &crate::TypeInfoHandle,
    ) -> Result<super::TypeInfoImage, super::Fault> {
        let mut images = self.0.borrow_mut();
        let i = images
            .iter()
            .position(|image| image.described.iter().any(|(_, r)| r.handle == *handle))
            .ok_or_else(|| super::Fault::new("no selected record image left"))?;
        Ok(images.remove(i))
    }

    fn published_type_info_image(
        &self,
        id: jai_semantic_model::TypeInfoId,
    ) -> Result<crate::machine::TypeInfoImage, crate::machine::Fault> {
        Err(crate::machine::Fault::new(format!(
            "this program makes no published Type_Info image for {id}"
        )))
    }
    fn serve_workspace(
        &self,
        request: crate::machine::WorkspaceRequest,
    ) -> Result<crate::machine::WorkspaceReply, crate::machine::Fault> {
        let _ = request;
        Err(crate::machine::Fault::new(
            "this program has no Compiler workspace service",
        ))
    }

    fn function(&self, _key: &ExecutableBodyKey) -> Option<&Function> {
        None
    }
    fn call_target(&self, _caller: &ExecutableBodyKey, _: InstId) -> Option<&DirectCallTarget> {
        None
    }
    fn function_ref_target(
        &self,
        _caller: &ExecutableBodyKey,
        _: InstId,
    ) -> Option<&DirectCallTarget> {
        None
    }
    fn global(&self, _key: GlobalKey) -> Option<Global> {
        None
    }
    fn type_info(&self, ty: TypeId) -> Result<super::TypeInfoImage, super::Fault> {
        let mut images = self.0.borrow_mut();
        if images.is_empty() {
            return Err(super::Fault::new(format!(
                "no image left for type {}",
                ty.0
            )));
        }
        Ok(images.remove(0))
    }
}

struct ExtendedRecords {
    stores: RefCell<jai_semantic_model::SemanticStoresBuilder>,
    type_infos: RefCell<TypeInfoStore>,
    target: TargetSpec,
}

impl Program for ExtendedRecords {
    fn published_type_info_image(
        &self,
        id: jai_semantic_model::TypeInfoId,
    ) -> Result<crate::machine::TypeInfoImage, crate::machine::Fault> {
        Err(crate::machine::Fault::new(format!(
            "this program makes no published Type_Info image for {id}"
        )))
    }
    fn serve_workspace(
        &self,
        request: crate::machine::WorkspaceRequest,
    ) -> Result<crate::machine::WorkspaceReply, crate::machine::Fault> {
        let _ = request;
        Err(crate::machine::Fault::new(
            "this program has no Compiler workspace service",
        ))
    }

    fn function(&self, _key: &ExecutableBodyKey) -> Option<&Function> {
        None
    }
    fn call_target(&self, _caller: &ExecutableBodyKey, _: InstId) -> Option<&DirectCallTarget> {
        None
    }
    fn function_ref_target(
        &self,
        _caller: &ExecutableBodyKey,
        _: InstId,
    ) -> Option<&DirectCallTarget> {
        None
    }
    fn global(&self, _key: GlobalKey) -> Option<Global> {
        None
    }
    fn type_info(&self, ty: TypeId) -> Result<super::TypeInfoImage, super::Fault> {
        let mut stores = self.stores.borrow_mut();
        let mut construction = stores.construction();
        self.type_infos
            .borrow_mut()
            .type_info(&mut construction, ty, &self.target)
            .map_err(|error| super::Fault::new(format!("{error:?}")))?;
        Ok(record_image(&self.type_infos.borrow(), ty, 7, None))
    }
    fn type_info_issuance(
        &self,
        ty: TypeId,
        target: &TargetSpec,
    ) -> Option<(
        jai_semantic_model::TypeInfoStoreGuard<'_>,
        jai_semantic_model::TypeInfoId,
    )> {
        let store = self.type_infos.borrow();
        let id = store.record_of(ty, target)?;
        (store.semantic_receipt(id, target)?.root_type() == ty)
            .then_some((jai_semantic_model::TypeInfoStoreGuard::Cell(store), id))
    }
}

/// One 16-byte record `__jai_type_info_0` describing `ty` whose first word
/// is `tag`, and, when `pointee` is given, a second record
/// `__jai_type_info_1` whose second word points at the first.
fn record_image(
    infos: &TypeInfoStore,
    ty: TypeId,
    tag: u8,
    pointee: Option<TypeId>,
) -> super::TypeInfoImage {
    use jai_semantic_model::{
        DataImage, DataImageAllocation, DataImageRelocation, DataImageRelocationTarget,
        DataImageRoot,
    };
    let mut image = DataImage {
        bytes: vec![0; 16],
        roots: Vec::new(),
        allocations: Vec::new(),
        relocations: Vec::new(),
    };
    let mut described = Vec::new();
    let mut record = |image: &mut DataImage, symbol: &str, offset: u64, ty: TypeId, tag: u8| {
        image.bytes[offset as usize] = tag;
        image.roots.push(DataImageRoot {
            one_past: false,
            symbol: symbol.into(),
            ty,
            offset,
        });
        image.allocations.push(DataImageAllocation {
            carrier: None,
            symbol: symbol.into(),
            offset,
            size: 16,
            align: 8,
            origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
        });
        let id = infos.record_of(ty, &TargetSpec::linux_x86_64()).unwrap();
        described.push((symbol.to_owned(), super::ReflectionRecord {
            is_canonical: infos.get(id).unwrap().is_canonical,
            source: infos.get(id).unwrap().source,
            handle: crate::TypeInfoHandle::local(infos, id),
        }));
    };
    match pointee {
        None => record(&mut image, "__jai_type_info_0", 0, ty, tag),
        Some(pointee) => {
            image.bytes.resize(32, 0);
            record(&mut image, "__jai_type_info_0", 0, pointee, 0xEE);
            record(&mut image, "__jai_type_info_1", 16, ty, tag);
            image.relocations.push(DataImageRelocation {
                offset: 24,
                target: DataImageRelocationTarget::Allocation("__jai_type_info_0".into()),
                addend: 0,
                callable: None,
                callable_signature: None,
            });
        },
    }
    super::TypeInfoImage { image, described }
}

#[test]
fn owned_reflection_closure_reuses_a_root_published_by_another_graph() {
    let target = TargetSpec::linux_x86_64();
    let owner = jai_semantic_model::SemanticStoreOwner::new();
    let mut stores = owner.snapshot().builder();
    let scalar = stores.types.intern(Type::Primitive(PrimitiveType::S32));
    let pointer = stores.types.intern(Type::Pointer {
        pointee: scalar,
        typed: true,
    });
    let mut infos = TypeInfoStore::new();
    let pointer_info = infos
        .type_info(&mut stores.construction(), pointer, &target)
        .unwrap();
    let scalar_info = infos.record_of(scalar, &target).unwrap();
    let source = stores.finish();
    let mut machine = Machine::new().unwrap();
    let first = record_image(&infos, scalar, 0x41, None);
    let first_authorities = first
        .described
        .iter()
        .map(|(symbol, record)| {
            (symbol.clone(), super::memory::TypeValueAuthority::Static {
                record: record.handle.clone(),
                source: record.source,
                receipt: infos
                    .semantic_receipt(scalar_info, &target)
                    .unwrap()
                    .clone(),
            })
        })
        .collect();
    let placed = machine
        .load_bound_type_info_image(&first, &first_authorities, false, None)
        .unwrap();
    let original = placed["__jai_type_info_0"].address();

    let owned = crate::OwnedTypeValue::publish(source, &infos, pointer_info, &target).unwrap();
    let graph = owned.reflection_graph();
    let mut second = record_image(&infos, pointer, 0x73, Some(scalar));
    let scalar_published = graph.source_type_info_id(scalar).unwrap();
    let pointer_published = graph.source_type_info_id(pointer).unwrap();
    let remap = BTreeMap::from([
        (
            "__jai_type_info_0".to_owned(),
            scalar_published.image_symbol(),
        ),
        (
            "__jai_type_info_1".to_owned(),
            pointer_published.image_symbol(),
        ),
    ]);
    for root in &mut second.image.roots {
        root.symbol = remap[&root.symbol].clone();
    }
    for allocation in &mut second.image.allocations {
        allocation.symbol = remap[&allocation.symbol].clone();
    }
    for relocation in &mut second.image.relocations {
        let jai_semantic_model::DataImageRelocationTarget::Allocation(symbol) =
            &mut relocation.target
        else {
            unreachable!()
        };
        *symbol = remap[symbol].clone();
    }
    let mut authorities = super::HashMap::default();
    for (symbol, record) in &mut second.described {
        *symbol = remap[symbol].clone();
        let id = graph
            .source_type_info_id(record.source.ty.type_id())
            .unwrap();
        record.handle = crate::TypeInfoHandle::image(id);
        authorities.insert(
            symbol.clone(),
            super::memory::TypeValueAuthority::Owned(Box::new(owned.for_root(id).unwrap())),
        );
    }
    let placed = machine
        .load_bound_type_info_image(&second, &authorities, true, None)
        .unwrap();
    assert_eq!(placed[&scalar_published.image_symbol()].address(), original);
    let pointer = placed[&pointer_published.image_symbol()].address();
    assert_eq!(machine.memory.bytes(pointer, 1).unwrap(), [0x73]);
    let pointee = machine.memory.bytes(pointer + 8, 8).unwrap();
    assert_eq!(u64::from_le_bytes(pointee.try_into().unwrap()), original);
}

#[test]
fn loading_data_image_retains_extent_without_making_it_freeable() {
    let mut fixture = Fixture::new();
    let element = fixture.primitive(PrimitiveType::S64);
    let resizable = fixture.types.intern(Type::ResizableArray { element });
    let tail = vec![0xA5; 16];
    let mut builder =
        crate::DataImageBuilder::new(&fixture.types, &fixture.aggregates, fixture.target);
    builder
        .add_root("values", resizable, crate::Value::ArrayDescriptor {
            ty: resizable,
            data: Box::new(crate::Value::Aggregate(crate::AggregateValue {
                ty: element,
                fields: BTreeMap::from([
                    (
                        crate::AggregateKey::Index(0),
                        crate::Value::Integer(101.into()),
                    ),
                    (
                        crate::AggregateKey::Index(1),
                        crate::Value::Integer(203.into()),
                    ),
                ]),
            })),
            count: 2.into(),
            capacity: Some(4.into()),
            allocator: None,
            backing_tail: Some(tail.clone()),
        })
        .unwrap();
    builder
        .add_root("values_exact", resizable, crate::Value::ArrayDescriptor {
            ty: resizable,
            data: Box::new(crate::Value::Aggregate(crate::AggregateValue {
                ty: element,
                fields: BTreeMap::from([
                    (
                        crate::AggregateKey::Index(0),
                        crate::Value::Integer(101.into()),
                    ),
                    (
                        crate::AggregateKey::Index(1),
                        crate::Value::Integer(203.into()),
                    ),
                ]),
            })),
            count: 2.into(),
            capacity: Some(2.into()),
            allocator: None,
            backing_tail: Some(Vec::new()),
        })
        .unwrap();
    let data = builder.build().unwrap();
    let backing = data
        .allocations
        .iter()
        .find(|allocation| allocation.symbol == "values.__data")
        .expect("array backing allocation");
    assert_eq!(backing.size, 32);

    let mut machine = Machine::new().expect("machine");
    machine
        .load_data_image(&data, None)
        .expect("load data image");
    let address = machine.metadata().symbols["values.__data"].address();
    assert_eq!(machine.memory.allocation_extent(address), Some(32));
    assert!(!machine.memory.owns(address));
    assert!(
        machine.memory.free(address).is_err(),
        "persistent image backing must not be freed"
    );
    let image = fixture.image();
    let descriptor = machine.metadata().symbols["values"].address();
    let descriptor_size = machine.size_of(&image, resizable).unwrap();
    let bytes = machine
        .memory
        .bytes(descriptor, descriptor_size)
        .unwrap()
        .to_vec();
    let mut constants = ConstantInterner::default();
    let value = machine
        .constant(&image, resizable, &bytes, &mut constants)
        .unwrap()
        .expect("serialized allocation-backed array constant");
    let ConstantValue::ArrayDescriptor {
        data,
        count,
        capacity,
        ..
    } = value
    else {
        panic!("expected a resizable array descriptor");
    };
    assert_eq!(count, 2.into());
    assert_eq!(capacity, Some(4.into()));
    let Some(ConstantValue::ArrayStorage { trailing_bytes, .. }) = constants.get(data) else {
        panic!("expected allocation-backed array storage");
    };
    assert_eq!(trailing_bytes, &tail);

    let exact_descriptor = machine.metadata().symbols["values_exact"].address();
    let exact_bytes = machine
        .memory
        .bytes(exact_descriptor, descriptor_size)
        .unwrap()
        .to_vec();
    let exact = machine
        .constant(&image, resizable, &exact_bytes, &mut constants)
        .unwrap()
        .expect("serialized exact-capacity array constant");
    let ConstantValue::ArrayDescriptor {
        data,
        count,
        capacity,
        ..
    } = exact
    else {
        panic!("expected an exact-capacity resizable array descriptor");
    };
    assert_eq!(count, 2.into());
    assert_eq!(capacity, Some(2.into()));
    assert!(
        matches!(constants.get(data), Some(ConstantValue::ArrayStorage { trailing_bytes, .. }) if trailing_bytes.is_empty()),
        "an empty tail still identifies allocation-backed storage"
    );
}

#[test]
fn retained_image_recapture_preserves_displaced_and_aligned_bases() {
    let mut fixture = Fixture::new();
    let byte = fixture.primitive(PrimitiveType::U8);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    for (offset, align, modulus) in [(16, 16, 64), (1, 1, 64), (1, 1, 8)] {
        let mut machine = Machine::new().unwrap();
        let image = DataImage {
            bytes: vec![0x39; 128],
            allocations: vec![DataImageAllocation {
                symbol: "shared".into(),
                offset,
                size: 64,
                align,
                carrier: Some((modulus, offset)),
                origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
            }],
            roots: vec![DataImageRoot {
                symbol: "end".into(),
                ty: byte,
                offset: offset + 64,
                one_past: true,
            }],
            relocations: Vec::new(),
        };
        image.validate_structure(8).unwrap();
        machine.load_data_image(&image, None).unwrap();
        let base = machine.image_backing("shared").unwrap().storage;
        let end = machine.image_backing("end").unwrap().storage;
        assert_eq!(base.address() % modulus, offset);
        assert!(end.same_allocation(&base));
        assert_eq!(end.address(), base.address() + 64);
        let mut builder =
            crate::DataImageBuilder::new(&fixture.types, &fixture.aggregates, fixture.target);
        builder
            .add_argument_root(
                "ptr",
                pointer,
                super::ExecutionArgument::encoded(base.pointer_representation(), &machine),
            )
            .unwrap();
        let captured = builder.build().unwrap();
        captured.validate_structure(8).unwrap();
        let backing = captured.allocations.iter().find(|a| a.size == 64).unwrap();
        assert_eq!(backing.align, align);
        assert_eq!(backing.carrier, Some((modulus, offset)));
    }
}

#[test]
fn retained_image_reload_rejects_changing_the_owner_at_a_shared_boundary() {
    let allocation = |symbol: &str, offset| DataImageAllocation {
        symbol: symbol.into(),
        offset,
        size: 16,
        align: 16,
        carrier: None,
        origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
    };
    let mut image = DataImage {
        bytes: vec![0x39; 64],
        allocations: vec![allocation("a", 0), allocation("b", 16)],
        roots: vec![DataImageRoot {
            symbol: "x".into(),
            ty: TypeId(1),
            offset: 16,
            one_past: true,
        }],
        relocations: Vec::new(),
    };
    let mut machine = Machine::new().unwrap();
    machine.load_data_image(&image, None).unwrap();
    let original = machine.image_backing("x").unwrap().storage;
    assert!(original.same_allocation(&machine.image_backing("a").unwrap().storage));
    assert_eq!(
        original.address(),
        machine.image_backing("b").unwrap().storage.address()
    );

    let residue = machine.image_backing("a").unwrap().storage.address() % 32;
    image.allocations[0].offset += residue;
    image.allocations[1].offset += residue;
    image.roots[0].offset += residue;
    image.allocations[0].carrier = Some((32, residue));
    image.roots[0].one_past = false;
    image.validate_structure(8).unwrap();
    let cached = machine.load_data_image(&image, None);
    let after_cached = machine.image_backing("x").unwrap().storage;
    image.allocations.push(allocation("c", 48));
    image.validate_structure(8).unwrap();
    let partial = machine.load_data_image(&image, None);
    assert!(
        cached.is_err() && partial.is_err(),
        "cached: {cached:?}, partial: {partial:?}"
    );
    for alias in [after_cached, machine.image_backing("x").unwrap().storage] {
        assert_eq!(alias.value_key(), original.value_key());
        assert_eq!(alias.carrier_align(), original.carrier_align());
    }
    assert!(machine.image_backing("c").is_none());
    image.roots[0].one_past = true;
    image.allocations.pop();
    image.allocations[1].offset = 48;
    image.allocations.reverse();
    machine
        .load_data_image(&image, None)
        .expect("same owner and displacement after repacking");
    assert_eq!(
        machine.image_backing("x").unwrap().storage.carrier_align(),
        32
    );
    image.allocations.push(allocation("c", 32));
    machine.load_data_image(&image, None).unwrap();
    assert!(machine.image_backing("c").is_some());
    assert!(
        machine
            .image_backing("x")
            .unwrap()
            .storage
            .same_allocation(&original)
    );
}

#[test]
fn retained_image_nominal_alignment_strengthens_on_both_reload_paths() {
    let mut fixture = Fixture::new();
    let byte = fixture.primitive(PrimitiveType::U8);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    for partial in [false, true] {
        let mut machine = Machine::new().unwrap();
        let mut image = DataImage {
            bytes: vec![0x19; 32],
            allocations: vec![DataImageAllocation {
                symbol: "original".into(),
                offset: 0,
                size: 16,
                align: 1,
                carrier: None,
                origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
            }],
            roots: vec![DataImageRoot {
                symbol: "original".into(),
                ty: byte,
                offset: 0,
                one_past: false,
            }],
            relocations: Vec::new(),
        };
        machine.load_data_image(&image, None).unwrap();
        let original = machine.image_backing("original").unwrap().storage;
        image.allocations[0].align = 16;
        if partial {
            image.allocations.push(DataImageAllocation {
                symbol: "extra".into(),
                offset: 16,
                ..image.allocations[0].clone()
            });
        }
        machine.load_data_image(&image, None).unwrap();
        let mut builder =
            crate::DataImageBuilder::new(&fixture.types, &fixture.aggregates, fixture.target);
        builder
            .add_argument_root(
                "ptr",
                pointer,
                super::ExecutionArgument::encoded(original.pointer_representation(), &machine),
            )
            .unwrap();
        let captured = builder.build().unwrap();
        let backing = captured.allocations.iter().find(|a| a.size == 16).unwrap();
        assert_eq!(
            (backing.align, backing.carrier),
            (16, None),
            "partial={partial}"
        );
    }
}

#[test]
fn retained_image_new_relocations_use_the_current_alias_placement() {
    let mut machine = Machine::new().unwrap();
    let mut image = DataImage {
        bytes: vec![0; 64],
        allocations: vec![DataImageAllocation {
            symbol: "first".into(),
            offset: 0,
            size: 16,
            align: 16,
            carrier: None,
            origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
        }],
        roots: vec![DataImageRoot {
            symbol: "end".into(),
            ty: TypeId(1),
            offset: 16,
            one_past: true,
        }],
        relocations: Vec::new(),
    };
    machine.load_data_image(&image, None).unwrap();
    let first = machine.image_backing("first").unwrap().storage;
    let residue = first.address() % 32;
    image.allocations[0].offset = residue;
    image.allocations[0].carrier = Some((32, residue));
    image.roots[0].offset += residue;
    image.allocations.push(DataImageAllocation {
        symbol: "fresh".into(),
        offset: 32,
        size: 8,
        align: 8,
        carrier: None,
        origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
    });
    image
        .relocations
        .push(jai_semantic_model::DataImageRelocation {
            offset: 32,
            target: jai_semantic_model::DataImageRelocationTarget::Allocation("end".into()),
            addend: -1,
            callable: None,
            callable_signature: None,
        });
    machine.load_data_image(&image, None).unwrap();
    let fresh = machine.image_backing("fresh").unwrap().storage;
    let value = fresh.read_value(machine.memory.domain(), 8).unwrap();
    let jai_memory::ReferenceObservation::Complete(super::ReferenceInterpretation::Storage(last)) =
        value.reference(0..8).unwrap()
    else {
        panic!("expected a pointer to the last byte")
    };
    assert!(last.same_location(&first.offset_bytes(15).unwrap()));
    assert_eq!(
        machine
            .image_backing("end")
            .unwrap()
            .storage
            .carrier_align(),
        32
    );
    assert_eq!(last.carrier_align(), 32);
}

#[test]
fn retained_image_allocation_is_not_a_prefix_or_suffix() {
    let mut machine = Machine::new().unwrap();
    let mut image = DataImage {
        bytes: vec![0x39; 16],
        allocations: vec![DataImageAllocation {
            symbol: "whole".into(),
            offset: 0,
            size: 16,
            align: 1,
            carrier: None,
            origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
        }],
        roots: vec![DataImageRoot {
            symbol: "whole".into(),
            ty: TypeId(1),
            offset: 8,
            one_past: false,
        }],
        relocations: Vec::new(),
    };
    assert!(machine.load_data_image(&image, None).is_err());
    assert!(machine.image_backing("whole").is_none());
    image.roots[0].symbol = "middle".into();
    machine.load_data_image(&image, None).unwrap();
    let first = machine.image_backing("middle").unwrap().storage;
    image.allocations[0].size = 8;
    image.roots[0].one_past = true;
    image.validate_structure(8).unwrap();
    assert!(machine.load_data_image(&image, None).is_err());
    image.allocations[0].symbol = "middle".into();
    image.roots[0].one_past = false;
    image.roots[0].offset = 0;
    image.validate_structure(8).unwrap();
    assert!(machine.load_data_image(&image, None).is_err());
    assert_eq!(
        machine.image_backing("middle").unwrap().storage.value_key(),
        first.value_key()
    );
}

#[test]
fn retained_image_empty_aliases_need_an_unambiguous_owner() {
    let mut machine = Machine::new().unwrap();
    let empty = |name: &str| DataImageAllocation {
        symbol: name.into(),
        offset: 0,
        size: 0,
        align: 1,
        carrier: None,
        origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
    };
    let root = |name: &str| DataImageRoot {
        symbol: name.into(),
        offset: 0,
        one_past: false,
        ty: TypeId(1),
    };
    let mut image = DataImage {
        bytes: Vec::new(),
        allocations: vec![empty("first"), empty("second")],
        roots: vec![root("second"), root("first"), root("alias")],
        relocations: Vec::new(),
    };
    assert!(machine.load_data_image(&image, None).is_err());
    image.roots.pop();
    machine.load_data_image(&image, None).unwrap();
    let first = machine.image_backing("first").unwrap().storage;
    let second = machine.image_backing("second").unwrap().storage;
    assert_eq!(first.address(), second.address());
    assert!(!first.same_allocation(&second));
    image.allocations.pop();
    image.roots = vec![root("alias")];
    machine.load_data_image(&image, None).unwrap();
    assert!(
        machine
            .image_backing("alias")
            .unwrap()
            .storage
            .same_allocation(&first)
    );
    image.allocations[0].symbol = "second".into();
    assert!(machine.load_data_image(&image, None).is_err());
}

#[test]
fn cached_roots_check_stronger_carrier_requirements_without_replacing_storage() {
    let mut machine = Machine::new().unwrap();
    let mut image = DataImage {
        bytes: vec![0x39; 64],
        allocations: vec![DataImageAllocation {
            symbol: "shared".into(),
            offset: 16,
            size: 16,
            align: 16,
            carrier: Some((64, 16)),
            origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
        }],
        roots: vec![DataImageRoot {
            symbol: "end".into(),
            ty: TypeId(1),
            offset: 32,
            one_past: true,
        }],
        relocations: Vec::new(),
    };
    machine.load_data_image(&image, None).unwrap();
    let original = machine.metadata().symbols["shared"].storage.clone();
    assert_eq!(original.address() % 64, 16);
    assert_eq!(original.carrier_align(), 64);
    let residue = original.address() % 128;
    image.bytes.resize(128, 0);
    for (offset, compatible) in [(residue ^ 64, false), (residue, true)] {
        image.allocations[0].offset = offset;
        image.allocations[0].carrier = Some((128, offset));
        image.roots[0].offset = offset + 16;
        image.validate_structure(8).unwrap();
        assert_eq!(machine.load_data_image(&image, None).is_ok(), compatible);
        let metadata = machine.metadata();
        for symbol in ["shared", "end"] {
            let storage = &metadata.symbols[symbol].storage;
            assert!(storage.same_allocation(&original));
            assert_eq!(storage.carrier_align(), if compatible { 128 } else { 64 });
        }
    }
}

#[test]
fn reused_image_storage_does_not_create_a_shadow_allocation() {
    let allocation = |symbol: &str, offset| DataImageAllocation {
        carrier: None,
        symbol: symbol.into(),
        offset,
        size: 16,
        align: 16,
        origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
    };
    let first = DataImage {
        bytes: vec![0x39; 16],
        allocations: vec![allocation("shared", 0)],
        roots: Vec::new(),
        relocations: Vec::new(),
    };
    let mut machine = Machine::new().expect("machine");
    machine
        .load_data_image(&first, None)
        .expect("original image");
    let original = machine.metadata().symbols["shared"].storage.clone();
    let second = DataImage {
        bytes: vec![0x77; 32],
        allocations: vec![allocation("shared", 0), allocation("fresh", 16)],
        roots: Vec::new(),
        relocations: vec![jai_semantic_model::DataImageRelocation {
            offset: 16,
            target: jai_semantic_model::DataImageRelocationTarget::Allocation("shared".into()),
            addend: 3,
            callable: None,
            callable_signature: None,
        }],
    };
    machine
        .load_data_image(&second, None)
        .expect("partially shared image");
    assert!(
        machine.metadata().symbols["shared"]
            .storage
            .same_allocation(&original)
    );
    assert_eq!(
        machine.memory.bytes(original.address(), 16).unwrap(),
        &[0x39; 16]
    );
    let fresh = machine.metadata().symbols["fresh"].storage.clone();
    let value = fresh
        .read_value(machine.memory.domain(), 16)
        .expect("new allocation");
    let jai_memory::ReferenceObservation::Complete(super::ReferenceInterpretation::Storage(
        reference,
    )) = value.reference(0..8).unwrap()
    else {
        panic!("relocation retains original storage");
    };
    assert!(reference.same_allocation(&original));
    assert_eq!(reference.address(), original.address() + 3);
    assert_eq!(machine.memory.allocation_extent(fresh.address()), Some(16));
    assert!(
        machine
            .memory
            .storage_reference(fresh.address() - 16)
            .is_none()
    );
}

#[test]
fn rejected_data_image_registration_restores_cursor_for_retry() {
    let mut fixture = Fixture::new();
    let byte = fixture.primitive(PrimitiveType::U8);
    let mut machine = Machine::new().expect("machine");
    machine
        .memory
        .reserve(3, 1)
        .expect("leave alignment padding");

    machine
        .load_data_image(
            &DataImage {
                bytes: vec![0x21; 8],
                roots: vec![DataImageRoot {
                    one_past: false,
                    symbol: "existing".into(),
                    ty: byte,
                    offset: 0,
                }],
                allocations: vec![DataImageAllocation {
                    carrier: None,
                    origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
                    symbol: "existing".into(),
                    offset: 0,
                    size: 8,
                    align: 1,
                }],
                relocations: Vec::new(),
            },
            None,
        )
        .expect("load the canonical allocation");
    let existing = machine.metadata().symbols["existing"].address();
    let retry_address = (existing + 8 + 15) & !15;

    let rejected = DataImage {
        bytes: vec![0x43; 24],
        roots: vec![
            DataImageRoot {
                one_past: false,
                symbol: "new".into(),
                ty: byte,
                offset: 16,
            },
            DataImageRoot {
                one_past: false,
                symbol: "existing".into(),
                ty: byte,
                offset: 0,
            },
        ],
        allocations: vec![
            DataImageAllocation {
                carrier: None,
                origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
                symbol: "new".into(),
                offset: 16,
                size: 8,
                align: 1,
            },
            DataImageAllocation {
                carrier: None,
                origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
                symbol: "existing".into(),
                offset: 0,
                size: 16,
                align: 1,
            },
        ],
        relocations: Vec::new(),
    };
    assert!(
        machine.load_data_image(&rejected, None).is_err(),
        "an existing canonical allocation cannot be widened"
    );
    assert_eq!(machine.symbol_bytes("existing", 8).unwrap(), [0x21; 8]);
    assert!(
        !machine.metadata().symbols.contains_key("new"),
        "a rejected batch must not publish its earlier allocation"
    );

    machine
        .load_data_image(
            &DataImage {
                bytes: vec![0x5C; 8],
                roots: vec![DataImageRoot {
                    one_past: false,
                    symbol: "retry".into(),
                    ty: byte,
                    offset: 0,
                }],
                allocations: vec![DataImageAllocation {
                    carrier: None,
                    origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
                    symbol: "retry".into(),
                    offset: 0,
                    size: 8,
                    align: 1,
                }],
                relocations: Vec::new(),
            },
            None,
        )
        .expect("retry after the rejected image");
    assert_eq!(machine.metadata().symbols["retry"].address(), retry_address);
    assert_eq!(machine.symbol_bytes("retry", 8).unwrap(), [0x5C; 8]);
}

#[test]
fn published_type_info_image_retains_extent_without_becoming_freeable() {
    let mut fixture = Fixture::new();
    let described_type = fixture.primitive(PrimitiveType::U64);
    let id = TypeInfoId::PublishedImage(77);
    let symbol = id.image_symbol();
    let program = Bodies {
        published_type_info_images: BTreeMap::from([(id, super::TypeInfoImage {
            image: DataImage {
                bytes: vec![0x37; 16],
                roots: vec![DataImageRoot {
                    one_past: false,
                    symbol: symbol.clone(),
                    ty: described_type,
                    offset: 0,
                }],
                allocations: vec![DataImageAllocation {
                    carrier: None,
                    symbol: symbol.clone(),
                    offset: 0,
                    size: 16,
                    align: 8,
                    origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
                }],
                relocations: Vec::new(),
            },
            described: vec![(symbol, super::ReflectionRecord {
                is_canonical: true,
                source: jai_semantic_model::TypeInfoSource {
                    ty: fixture
                        .stores
                        .records()
                        .type_reference(described_type)
                        .unwrap(),
                    target: fixture.target,
                },
                handle: crate::TypeInfoHandle::image(id),
            })],
        })]),
        ..Bodies::default()
    };
    let mut machine = Machine::new().expect("machine");
    let address = machine
        .published_type_info_address(&program, id)
        .expect("place published Type_Info image");

    assert_eq!(machine.memory.allocation_extent(address), Some(16));
    assert!(
        !machine.memory.owns(address),
        "published reflection storage is not allocator-owned"
    );
    assert!(
        machine.memory.free(address).is_err(),
        "published reflection storage remains permanent"
    );
    assert_eq!(machine.memory.bytes(address, 1).unwrap(), [0x37]);
}

#[test]
fn published_nested_reflection_keeps_the_original_source_after_producer_retirement() {
    let mut fixture = Fixture::new();
    let element = fixture.primitive(PrimitiveType::U32);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: element,
        typed: true,
    });
    let mut infos = TypeInfoStore::new();
    let local = infos
        .type_info(
            &mut fixture.stores.construction(),
            pointer,
            &TargetSpec::linux_x86_64(),
        )
        .unwrap();
    let root = crate::publish_type_info_image(&infos, &fixture.constants, local).unwrap();
    let graph = crate::lookup_type_info_image_graph(root).unwrap();
    let root_info = graph.get(root).unwrap();
    let jai_semantic_model::TypeInfoData::Pointer { pointee, .. } = root_info.data else {
        panic!("the published pointer must retain its child record");
    };
    let child_info = graph.get(pointee).unwrap();
    let expected_source = child_info.source;
    let root_symbol = root.image_symbol();
    let child_symbol = pointee.image_symbol();
    let records = super::TypeInfoImage {
        image: DataImage {
            bytes: vec![0x43; 32],
            roots: vec![
                DataImageRoot {
                    one_past: false,
                    symbol: root_symbol.clone(),
                    ty: pointer,
                    offset: 0,
                },
                DataImageRoot {
                    one_past: false,
                    symbol: child_symbol.clone(),
                    ty: element,
                    offset: 16,
                },
            ],
            allocations: vec![
                DataImageAllocation {
                    carrier: None,
                    symbol: root_symbol,
                    offset: 0,
                    size: 16,
                    align: 8,
                    origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
                },
                DataImageAllocation {
                    carrier: None,
                    symbol: child_symbol.clone(),
                    offset: 16,
                    size: 16,
                    align: 8,
                    origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
                },
            ],
            relocations: vec![jai_semantic_model::DataImageRelocation {
                offset: 8,
                target: jai_semantic_model::DataImageRelocationTarget::Allocation(child_symbol),
                addend: 0,
                callable: None,
                callable_signature: None,
            }],
        },
        described: graph
            .infos()
            .iter()
            .map(|info| {
                (info.id.image_symbol(), super::ReflectionRecord {
                    is_canonical: info.is_canonical,
                    source: info.source,
                    handle: crate::lookup_type_info_handle(info.id).unwrap(),
                })
            })
            .collect(),
    };
    let program = Bodies {
        published_type_info_images: BTreeMap::from([(root, records)]),
        ..Bodies::default()
    };
    let mut machine = Machine::new().unwrap();
    let placement = machine
        .published_type_info_placement(&program, root)
        .unwrap();
    drop(program);
    drop(graph);
    drop(infos);
    drop(fixture);
    let observed = machine
        .memory
        .retained_domain()
        .read_reference(&placement.storage, 16)
        .unwrap();
    let snapshot = observed.snapshot().unwrap();
    let super::ReferenceInterpretation::Reflection(reference) =
        &snapshot.references()[0].interpretation
    else {
        panic!("published nested reflection must survive its original producer");
    };
    assert_eq!(reference.source(), expected_source);
    assert_eq!(
        reference.handle(),
        &crate::lookup_type_info_handle(pointee).unwrap()
    );
    assert_eq!(
        reference.value_key(),
        jai_semantic_model::ReferenceValueKey::TypeInfo(expected_source)
    );
    assert_eq!(
        machine
            .memory
            .retained_domain()
            .read_reference(&reference.storage, 1)
            .unwrap()
            .initialized_bytes(0..1)
            .unwrap(),
        &[0x43]
    );
}

#[test]
fn missing_reflection_roots_do_not_publish_storage_before_refusal() {
    let mut fixture = Fixture::new();
    let ty = fixture.primitive(PrimitiveType::U64);
    let id = TypeInfoId::PublishedImage(78);
    let mut foreign = Fixture::new();
    let foreign_ty = foreign.primitive(PrimitiveType::U64);
    assert_eq!(foreign_ty, ty);
    let mut infos = TypeInfoStore::new();
    infos
        .type_info(
            &mut foreign.stores.construction(),
            foreign_ty,
            &TargetSpec::linux_x86_64(),
        )
        .unwrap();
    let records = record_image(&infos, foreign_ty, 0x59, None);
    let published = Bodies {
        published_type_info_images: BTreeMap::from([(id, records.clone())]),
        ..Bodies::default()
    };
    let local = Records(std::cell::RefCell::new(vec![records]));
    let image = fixture.image();
    let mut machine = Machine::new().unwrap();
    let (expected_address, probe) = machine
        .memory
        .domain()
        .prepare_image_allocations(8, 16, &[])
        .unwrap();
    drop(probe);
    assert!(
        machine
            .published_type_info_placement(&published, id)
            .is_err()
    );
    assert!(machine.metadata().symbols.is_empty());
    assert!(machine.type_info_placement(&image, &local, ty).is_err());
    assert!(machine.metadata().type_infos.is_empty());
    let (address, retry) = machine
        .memory
        .domain()
        .prepare_image_allocations(8, 16, &[])
        .unwrap();
    assert_eq!(address, expected_address);
    drop(retry);
}

#[test]
fn materializes_absolute_pointer_constants_as_target_bits() {
    let mut fixture = Fixture::new();
    let void = fixture.primitive(PrimitiveType::Void);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: void,
        typed: true,
    });
    let absolute = fixture.constants.intern(ConstantValue::AbsolutePointer {
        ty: pointer,
        address: u64::MAX.into(),
    });
    let image = fixture.image();
    let program = Bodies::default();
    let mut machine = Machine::new().expect("machine");
    let address = machine
        .materialize(
            &mut super::Registers::default(),
            &image,
            super::constants::ConstantInputs::Local(&program.execution_inputs(&image)),
            absolute,
            pointer,
        )
        .unwrap();
    assert_eq!(
        machine.memory.bytes(address.address(), 8).unwrap(),
        u64::MAX.to_le_bytes()
    );
}

#[test]
fn materializes_array_descriptors_with_absolute_data_pointers() {
    let mut fixture = Fixture::new();
    let element = fixture.primitive(PrimitiveType::U8);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: element,
        typed: true,
    });
    let view = fixture.types.intern(Type::ArrayView { element });
    let data = fixture.constants.intern(ConstantValue::AbsolutePointer {
        ty: pointer,
        address: 4096u64.into(),
    });
    let descriptor = fixture.constants.intern(ConstantValue::ArrayDescriptor {
        ty: view,
        data,
        count: 1.into(),
        capacity: None,
    });
    let image = fixture.image();
    let program = Bodies::default();
    let mut machine = Machine::new().expect("machine");

    let address = machine
        .materialize(
            &mut super::Registers::default(),
            &image,
            super::constants::ConstantInputs::Local(&program.execution_inputs(&image)),
            descriptor,
            view,
        )
        .unwrap();
    let bytes = machine.memory.bytes(address.address(), 16).unwrap();
    assert_eq!(&bytes[..8], &1u64.to_le_bytes());
    assert_eq!(&bytes[8..], &4096u64.to_le_bytes());
}

#[test]
fn type_info_records_are_placed_by_the_type_they_describe_not_their_image_symbol() {
    let mut stores = jai_semantic_model::SemanticStoreOwner::new()
        .snapshot()
        .builder();
    let s64 = stores.types.intern(Type::Primitive(PrimitiveType::S64));
    let float64 = stores.types.intern(Type::Primitive(PrimitiveType::F64));
    let pointer = stores.types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let target = TargetSpec::linux_x86_64();
    let mut infos = TypeInfoStore::new();
    for ty in [s64, float64, pointer] {
        infos
            .type_info(&mut stores.construction(), ty, &target)
            .unwrap();
    }
    let semantic = jai_jir::FrozenSemanticImage::from_functions_with_roots(
        stores.finish(),
        target,
        jai_semantic_model::MetadataOwnerId(1),
        std::iter::empty(),
        std::iter::empty(),
        jai_jir::FrozenSemanticRoots::from_type_ids([s64, float64, pointer]),
        std::iter::empty::<&Function>(),
    )
    .expect("certified source types");
    let image = Image {
        owner: semantic.semantic_store_owner(),
        types: semantic.types(),
        aggregates: semantic.aggregates(),
        constants: semantic.constants(),
        target: semantic.target(),
        type_infos: None,
        semantic: Some(&semantic),
    };
    // Three images reuse the symbol `__jai_type_info_0` for different types,
    // as successive runs' leases do.
    let program = Records(std::cell::RefCell::new(vec![
        record_image(&infos, s64, 1, None),
        record_image(&infos, float64, 2, None),
        record_image(&infos, pointer, 3, Some(s64)),
    ]));
    let mut machine = Machine::new().expect("machine");
    let first = machine.type_info_address(&image, &program, s64).unwrap();
    let second = machine
        .type_info_address(&image, &program, float64)
        .unwrap();
    assert_ne!(
        first, second,
        "a later image's record 0 must not alias the first"
    );
    assert_eq!(machine.memory.bytes(first, 1).unwrap(), [1]);
    assert_eq!(machine.memory.bytes(second, 1).unwrap(), [2]);
    // A type the machine already holds is answered without asking again.
    assert_eq!(
        machine.type_info_address(&image, &program, s64).unwrap(),
        first
    );
    // A record pointing at a type already placed binds to that record, not
    // to the copy its own image carries.
    let third = machine
        .type_info_address(&image, &program, pointer)
        .unwrap();
    let pointee = u64::from_le_bytes(
        machine
            .memory
            .bytes(third + 8, 8)
            .unwrap()
            .try_into()
            .unwrap(),
    );
    assert_eq!(pointee, first);
    let placement = machine
        .type_info_placement(&image, &program, pointer)
        .unwrap();
    let nested = machine
        .memory
        .retained_domain()
        .read_reference(&placement.storage, 16)
        .unwrap();
    let Some(super::ReferenceInterpretation::Reflection(reference)) =
        machine.reference_at(&nested, 8).unwrap()
    else {
        panic!("the nested relocation must retain reflection provenance");
    };
    assert_eq!(
        reference.source(),
        infos
            .get(infos.record_of(s64, &target).unwrap())
            .unwrap()
            .source
    );
    assert_eq!(reference.kind(), super::ReflectionReferenceKind::TypeInfo);
    for ty in [s64, float64, pointer] {
        let value = machine
            .type_info_placement(&image, &program, ty)
            .unwrap()
            .representation(super::ReflectionReferenceKind::Type)
            .unwrap();
        assert_eq!(machine.described_type(&image, &value).unwrap(), Some(ty));
    }
}

#[test]
fn reflection_copies_retain_source_and_kind_without_recognizing_copied_record_addresses() {
    let mut original = Fixture::new();
    let mut foreign = Fixture::new();
    let ty = original.primitive(PrimitiveType::S64);
    let foreign_ty = foreign.primitive(PrimitiveType::S64);
    assert_eq!(ty, foreign_ty);
    let mut original_infos = TypeInfoStore::new();
    let original_id = original_infos
        .type_info(
            &mut original.stores.construction(),
            ty,
            &TargetSpec::linux_x86_64(),
        )
        .unwrap();
    let mut foreign_infos = TypeInfoStore::new();
    let foreign_id = foreign_infos
        .type_info(
            &mut foreign.stores.construction(),
            foreign_ty,
            &TargetSpec::linux_x86_64(),
        )
        .unwrap();
    let program = Records(std::cell::RefCell::new(vec![
        record_image(&original_infos, ty, 0x37, None),
        record_image(&foreign_infos, foreign_ty, 0x59, None),
    ]));
    let mut machine = Machine::new().unwrap();
    let original_image = original.image();
    let foreign_image = foreign.image();
    let first = machine
        .type_info_placement(&original_image, &program, ty)
        .unwrap();
    let second = machine
        .type_info_placement(&foreign_image, &program, foreign_ty)
        .unwrap();
    assert_ne!(first.address(), second.address());
    let source = original_infos.get(original_id).unwrap().source;
    assert_ne!(source, foreign_infos.get(foreign_id).unwrap().source);
    for kind in [
        super::ReflectionReferenceKind::Type,
        super::ReflectionReferenceKind::TypeInfo,
        super::ReflectionReferenceKind::AnyWitness,
    ] {
        let value = first.representation(kind).unwrap();
        let destination = machine.memory.allocate(8, 8).unwrap();
        machine
            .memory
            .retained_domain()
            .write_reference(&destination.reference, &value)
            .unwrap();
        let copied = machine
            .memory
            .retained_domain()
            .read_reference(&destination.reference, 8)
            .unwrap();
        let snapshot = copied.snapshot().unwrap();
        let super::ReferenceInterpretation::Reflection(reference) =
            &snapshot.references()[0].interpretation
        else {
            panic!("a copied reflection value must retain its source");
        };
        assert_eq!(reference.source(), source);
        assert_eq!(reference.kind(), kind);
        let expected_key = match kind {
            super::ReflectionReferenceKind::Type => {
                jai_semantic_model::ReferenceValueKey::Type(source)
            },
            super::ReflectionReferenceKind::TypeInfo => {
                jai_semantic_model::ReferenceValueKey::TypeInfo(source)
            },
            super::ReflectionReferenceKind::AnyWitness => {
                jai_semantic_model::ReferenceValueKey::AnyWitness(source)
            },
        };
        assert_eq!(
            snapshot.references()[0].interpretation.value_key(),
            Some(expected_key)
        );
        assert_eq!(
            machine.described_type(&original_image, &copied).unwrap(),
            Some(ty)
        );
        assert_eq!(
            machine.described_type(&foreign_image, &copied).unwrap(),
            None
        );
    }
    let record = machine
        .memory
        .retained_domain()
        .read_reference(&first.storage, 16)
        .unwrap();
    let copy = machine.memory.allocate(16, 8).unwrap();
    machine
        .memory
        .retained_domain()
        .write_reference(&copy.reference, &record)
        .unwrap();
    assert_eq!(machine.memory.bytes(copy.address(), 1).unwrap(), [0x37]);
    assert_eq!(
        machine
            .described_type(&original_image, &copy.into_representation())
            .unwrap(),
        None
    );
    let displaced = first.offset(1).unwrap();
    assert!(matches!(
        displaced.interpretation(super::ReflectionReferenceKind::TypeInfo),
        super::ReferenceInterpretation::Storage(_)
    ));
    assert_eq!(
        displaced
            .interpretation(super::ReflectionReferenceKind::TypeInfo)
            .value_key(),
        Some(jai_semantic_model::ReferenceValueKey::Storage(
            displaced.storage.value_key()
        ))
    );
}
#[test]
fn type_info_extension_preserves_its_source_semantic_universe() {
    let target = TargetSpec::linux_x86_64();
    let mut stores = jai_semantic_model::SemanticStoreOwner::new()
        .snapshot()
        .builder();
    let source_type = stores.types.intern(Type::Primitive(PrimitiveType::S64));
    let semantic = jai_jir::FrozenSemanticImage::from_functions_with_roots(
        stores.finish(),
        target,
        jai_semantic_model::MetadataOwnerId(29),
        std::iter::empty(),
        std::iter::empty(),
        jai_jir::FrozenSemanticRoots::from_type_ids([source_type]),
        std::iter::empty::<&Function>(),
    )
    .expect("certified source type");
    let runtime_stores = semantic.semantic_stores_builder();
    let runtime_universe = runtime_stores.universe_id();
    let runtime_owner = runtime_stores.owner_id();
    assert_eq!(semantic.universe_id(), runtime_universe);
    assert_ne!(semantic.semantic_store_owner(), runtime_owner);

    let image = Image {
        owner: semantic.semantic_store_owner(),
        types: semantic.types(),
        aggregates: semantic.aggregates(),
        constants: semantic.constants(),
        target: semantic.target(),
        type_infos: semantic.execution_type_infos(),
        semantic: Some(&semantic),
    };
    let program = ExtendedRecords {
        stores: RefCell::new(runtime_stores),
        type_infos: RefCell::new(TypeInfoStore::new()),
        target: *semantic.target(),
    };
    let mut machine = Machine::new().expect("machine");
    let address = machine
        .type_info_address(&image, &program, source_type)
        .expect("the generated record describes the requested source type");

    assert!(machine.metadata().type_infos.contains_key(&(
        runtime_owner,
        source_type,
        *image.target,
    )));
    let value = machine
        .type_info_placement(&image, &program, source_type)
        .unwrap()
        .representation(super::ReflectionReferenceKind::Type)
        .unwrap();
    assert_eq!(machine.described_type(&image, &value).unwrap(), None);
    let runtime_semantic = jai_jir::FrozenSemanticImage::from_functions_with_roots(
        program.stores.into_inner().finish(),
        target,
        jai_semantic_model::MetadataOwnerId(29),
        std::iter::empty(),
        std::iter::empty(),
        jai_jir::FrozenSemanticRoots::from_type_ids([source_type]),
        std::iter::empty::<&Function>(),
    )
    .unwrap();
    assert_eq!(
        machine
            .described_type(&Image::from_frozen(&runtime_semantic), &value)
            .unwrap(),
        Some(source_type),
    );
    assert_eq!(
        u64::from_le_bytes(value.initialized_bytes(0..8).unwrap().try_into().unwrap()),
        address
    );
}

#[test]
fn type_info_constant_requires_an_owner_registered_exact_root() {
    let store_owner = jai_semantic_model::SemanticStoreOwner::new();
    let target = TargetSpec::linux_x86_64();
    let mut construction = store_owner.construction();
    let definition = construction
        .declare_aggregate(jai_semantic_model::AggregateKey {
            kind: jai_semantic_model::AggregateKind::Struct,
            qualified_name: "Compiler.Type_Info_Struct_Lookalike".into(),
            source_fingerprint: 1,
        })
        .expect("declare Type_Info lookalike");
    let type_info = construction.intern_type(Type::Aggregate {
        definition,
        arguments: Vec::new(),
    });
    let pointer = construction.intern_type(Type::Pointer {
        pointee: type_info,
        typed: true,
    });
    let described = construction.intern_type(Type::Primitive(PrimitiveType::U64));
    let mut infos = TypeInfoStore::new();
    let info = infos
        .type_info(&mut construction, described, &target)
        .unwrap();
    let metadata_owner = jai_semantic_model::MetadataOwnerId(19);
    infos.set_metadata_owner(metadata_owner);
    drop(construction);
    let stores = store_owner.read();
    let image = Image {
        owner: stores.owner_id(),
        types: &stores.types,
        aggregates: &stores.aggregates,
        constants: &stores.constants,
        target: &target,
        type_infos: Some(&infos),
        semantic: None,
    };
    let mut machine = Machine::new().expect("machine");
    let program = Records(std::cell::RefCell::new(vec![record_image(
        &infos, described, 1, None,
    )]));
    let mut constants = ConstantInterner::new();
    let exact_root = machine
        .type_info_placement(&image, &program, described)
        .unwrap();
    let value = exact_root
        .representation(super::ReflectionReferenceKind::TypeInfo)
        .unwrap();

    assert_eq!(
        machine
            .constant_representation(&image, pointer, &value, &mut constants)
            .unwrap(),
        Some(ConstantValue::TypeInfo {
            owner: metadata_owner,
            id: info,
        }),
        "the exact owner-registered record keeps its reflection identity"
    );
    assert_eq!(
        machine
            .constant(
                &image,
                pointer,
                &exact_root.address().to_le_bytes(),
                &mut constants,
            )
            .unwrap(),
        None,
        "the same physical address without reflection provenance is not Type_Info"
    );
}

#[test]
fn data_pointer_constants_apply_signed_byte_addends_to_loaded_allocations() {
    let mut fixture = Fixture::new();
    let u8_ty = fixture.primitive(PrimitiveType::U8);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: u8_ty,
        typed: true,
    });
    let positive = fixture.constants.intern(ConstantValue::DataPointer {
        target: "backing".into(),
        addend: jai_semantic_model::ByteAddend::from_bytes(3.into()),
    });
    let negative = fixture.constants.intern(ConstantValue::DataPointer {
        target: "backing".into(),
        addend: jai_semantic_model::ByteAddend::from_bytes((-3).into()),
    });
    let image = fixture.image();
    let program = Bodies::default();
    let mut machine = Machine::new().expect("machine");
    machine
        .load_data_image(
            &DataImage {
                bytes: vec![0; 8],
                roots: vec![DataImageRoot {
                    one_past: false,
                    symbol: "backing".into(),
                    ty: u8_ty,
                    offset: 0,
                }],
                allocations: vec![DataImageAllocation {
                    carrier: None,
                    symbol: "backing".into(),
                    offset: 0,
                    size: 8,
                    align: 1,
                    origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
                }],
                relocations: Vec::new(),
            },
            None,
        )
        .unwrap();
    let base = machine.metadata().symbols["backing"].address();

    let positive_storage = machine
        .materialize(
            &mut super::Registers::default(),
            &image,
            super::constants::ConstantInputs::Local(&program.execution_inputs(&image)),
            positive,
            pointer,
        )
        .unwrap();
    let negative_storage = machine
        .materialize(
            &mut super::Registers::default(),
            &image,
            super::constants::ConstantInputs::Local(&program.execution_inputs(&image)),
            negative,
            pointer,
        )
        .unwrap();
    assert_eq!(
        machine
            .memory
            .read_word(positive_storage.address(), 8)
            .unwrap(),
        base + 3
    );
    assert_eq!(
        machine
            .memory
            .read_word(negative_storage.address(), 8)
            .unwrap(),
        base - 3
    );
}

#[test]
fn global_storage_uses_provider_identity_and_is_machine_local() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let initial = fixture.integer(41);
    let global_key = GlobalKey::File {
        owner: jai_base::UnitId(8),
        declaration: GlobalDeclarationId(3),
    };
    let provider = Bodies::default();
    provider
        .globals
        .borrow_mut()
        .insert(global_key.clone(), Global {
            ty: s64,
            symbol: None,
            initialization: super::GlobalInitialization::Ready(Some(initial)),
        });

    let image = fixture.image();
    let mut first_workspace = Machine::new().expect("first machine");
    let mut first_registers = super::Registers::default();
    let first_address = first_workspace
        .global_address(
            &mut first_registers,
            &image,
            &provider.execution_inputs(&image),
            global_key.clone(),
            None,
        )
        .expect("provider global is available");
    assert_eq!(
        first_workspace.memory.read_word(first_address, 8).unwrap(),
        41
    );
    let first_address = first_workspace
        .global_address(
            &mut first_registers,
            &image,
            &provider.execution_inputs(&image),
            global_key.clone(),
            None,
        )
        .expect("the existing provider global is available");

    first_workspace
        .memory
        .write_word(first_address, 8, 42)
        .unwrap();
    let second_address = first_workspace
        .global_address(
            &mut first_registers,
            &image,
            &provider.execution_inputs(&image),
            global_key.clone(),
            None,
        )
        .expect("the same provider global is available to another unit");
    assert_eq!(second_address, first_address);
    assert_eq!(
        first_workspace.memory.read_word(second_address, 8).unwrap(),
        42
    );

    let mut second_workspace = Machine::new().expect("second machine");
    let mut second_registers = super::Registers::default();
    let other_address = second_workspace
        .global_address(
            &mut second_registers,
            &image,
            &provider.execution_inputs(&image),
            global_key,
            None,
        )
        .expect("provider global is available in another workspace");
    assert_eq!(
        second_workspace.memory.read_word(other_address, 8).unwrap(),
        41
    );
    second_workspace
        .memory
        .write_word(other_address, 8, 99)
        .unwrap();
    assert_eq!(
        first_workspace.memory.read_word(first_address, 8).unwrap(),
        42
    );
}

#[test]
fn global_storage_applies_initializer_published_after_early_slot_access() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let initial = fixture.integer(41);
    let global_key = GlobalKey::File {
        owner: jai_base::UnitId(8),
        declaration: GlobalDeclarationId(4),
    };
    let provider = Bodies::default();
    provider
        .globals
        .borrow_mut()
        .insert(global_key.clone(), Global {
            ty: s64,
            symbol: None,
            initialization: super::GlobalInitialization::Pending(
                super::GlobalInitializerGroup::new(jai_engine::SemanticWorkId::fresh()).ticket(0),
            ),
        });

    let image = fixture.image();
    let mut machine = Machine::new().expect("machine");
    let mut registers = super::Registers::default();
    let address = machine
        .global_address(
            &mut registers,
            &image,
            &provider.execution_inputs(&image),
            global_key.clone(),
            None,
        )
        .expect("the typed slot is available before its initializer");
    let projection = machine
        .global_projection(global_key.clone())
        .unwrap()
        .unwrap();
    assert!(
        projection
            .bytes()
            .unwrap_err()
            .message
            .contains("not initialized")
    );
    assert_eq!(
        machine.global_initializer_applied(global_key.clone()),
        Some(false)
    );
    // SAFETY: this test owns the freshly reserved slot, whose backing is physically zeroed.
    let physical = unsafe { (address as *const [u8; 8]).read_unaligned() };
    assert_eq!(physical, [0; 8]);

    provider
        .globals
        .borrow_mut()
        .get_mut(&global_key)
        .expect("published slot")
        .initialization = super::GlobalInitialization::Ready(Some(initial));
    assert_eq!(
        machine
            .global_address(
                &mut registers,
                &image,
                &provider.execution_inputs(&image),
                global_key,
                None,
            )
            .expect("the owner published the initializer"),
        address
    );
    assert_eq!(machine.memory.read_word(address, 8).unwrap(), 41);
}
