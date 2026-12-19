use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

use jai_ffi::{FfiValue, NativeSignature, NativeSignatureKey};
use jai_memory::Representation;
use jai_semantic_model::{ExecutableCallingConvention, Type};

use super::*;
use crate::machine::decode::{Kind, NativeCall, Width};
use crate::machine::exec::SlotWindow;
use crate::machine::memory::{CompilerDataDraft, StorageReference};
use crate::machine::{ExecutionInputs, MachineValue, ReferenceInterpretation, Registers};

fn publish(
    machine: &mut Machine,
    store: &mut jai_engine::WorkspaceStore,
    workspace: jai_engine::WorkspaceHandle,
    bytes: &[u8],
) -> StorageReference {
    let value = Representation::initialized(bytes).unwrap();
    publish_value(machine, store, workspace, &value)
}

pub(super) fn publish_value(
    machine: &mut Machine,
    store: &mut jai_engine::WorkspaceStore,
    workspace: jai_engine::WorkspaceHandle,
    value: &Representation<ReferenceInterpretation>,
) -> StorageReference {
    publish_value_as(
        machine,
        store,
        workspace,
        value,
        jai_engine::CompilerDataSegmentIndex::WritableNoReset,
    )
}

fn publish_value_as(
    machine: &mut Machine,
    store: &mut jai_engine::WorkspaceStore,
    workspace: jai_engine::WorkspaceHandle,
    value: &Representation<ReferenceInterpretation>,
    mode: jai_engine::CompilerDataSegmentIndex,
) -> StorageReference {
    let draft = CompilerDataDraft::new(&machine.memory, value, None).unwrap();
    let provider = super::super::CompilerBacking::provider(&draft.backing(machine));
    let committed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut operation = store
            .prepare_global_data_operation(
                workspace,
                jai_engine::GlobalDataBacking::Addressable(provider.clone()),
                mode,
                None,
            )
            .unwrap();
        store.commit_operation(&mut operation).unwrap()
    }));
    drop(draft);
    let outcome = committed.unwrap_or_else(|panic| std::panic::resume_unwind(panic));
    assert!(matches!(
        outcome,
        jai_engine::CompilerOperationOutcome::Reply(_)
    ));
    crate::machine::CompilerBacking::from_provider(&provider)
        .unwrap()
        .storage
        .clone()
}

#[test]
fn expired_compiler_backing_rejects_publication_without_consuming_the_draft() {
    let machine = Machine::new().unwrap();
    let value = Representation::initialized(b"expired").unwrap();
    let draft = CompilerDataDraft::new(&machine.memory, &value, None).unwrap();
    let provider = super::super::CompilerBacking::provider(&draft.backing(&machine));
    let mut store = jai_engine::WorkspaceStore::new();
    let workspace = store.create("expired-backing").unwrap();
    let mut operation = store
        .prepare_global_data_operation(
            workspace,
            jai_engine::GlobalDataBacking::Addressable(provider.clone()),
            jai_engine::CompilerDataSegmentIndex::ReadOnly,
            None,
        )
        .unwrap();
    drop(draft);

    for _ in 0..2 {
        assert!(matches!(
            store.commit_operation(&mut operation),
            Err(jai_engine::WorkspaceError::DataStorage(_))
        ));
    }
    let absent = jai_engine::GlobalDataHandle { workspace, slot: 0 };
    assert!(matches!(
        store.global_data(absent),
        Err(jai_engine::WorkspaceError::InvalidGlobalData(_))
    ));

    let mut segment = store
        .prepare_data_segment_operation(
            workspace,
            "expired".to_owned(),
            jai_engine::CompilerDataSegmentCharacteristics::READ,
            provider,
        )
        .unwrap();
    for _ in 0..2 {
        assert!(matches!(
            store.commit_operation(&mut segment),
            Err(jai_engine::WorkspaceError::DataStorage(_))
        ));
    }
    let (_, created) = store
        .add_data_segment(
            workspace,
            "expired",
            jai_engine::CompilerDataSegmentCharacteristics::READ,
        )
        .unwrap();
    assert!(created, "a refused bind must not publish the segment");
}

fn add_segment_function(fixture: &mut Fixture) -> jai_jir::Function {
    let string = fixture.primitive(PrimitiveType::String);
    let s64 = fixture.primitive(PrimitiveType::S64);
    let boolean = fixture.primitive(PrimitiveType::Bool);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let name = fixture
        .constants
        .intern(ConstantValue::String(b".custom".to_vec()));
    let flags = fixture.integer(jai_engine::CompilerDataSegmentCharacteristics::READ.abi_value());
    let mut builder = FunctionBuilder::new(
        SignatureId(1),
        signature(Vec::new(), vec![pointer, boolean]),
    );
    builder.set_runtime(false);
    let entry = builder.create_block();
    let name = builder.append_constant(entry, string, name, None).unwrap();
    let u32_ty = fixture.primitive(PrimitiveType::U32);
    let flags = builder.append_constant(entry, u32_ty, flags, None).unwrap();
    let values = builder
        .append_compile_time_values(
            entry,
            &[pointer, boolean],
            jai_jir::CompileTimeOp::CompilerAddDataSegment { name, flags },
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values }, None)
        .unwrap();
    builder.finish().unwrap()
}

#[test]
fn yielded_data_publication_requires_acknowledged_custody_and_releases_abandoned_drafts() {
    use crate::machine::{
        CleanWorkspaceReply as Reply, WorkspaceOperation as Op, WorkspaceStepOutcome as Step,
    };
    let mut fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(key(1), add_segment_function(&mut fixture));
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    for complete_custody in [false, true] {
        let Step::Workspace(first) = machine
            .run_yielding_workspace(
                Rc::clone(&inputs),
                &key(1),
                &[],
                None,
                jai_engine::RuntimeCheckMode::FATAL,
            )
            .unwrap()
        else {
            panic!("expected custody")
        };
        let Op::RetainCompilerDataBacking { handle, backing } = first.operation else {
            panic!("expected a draft")
        };
        let provider = super::super::CompilerBacking::provider(&backing);
        assert_eq!(provider.read_bytes().unwrap(), [0; 8]);
        if complete_custody {
            let Step::Workspace(second) = machine
                .resume_workspace(first.continuation, Reply::Unit, None)
                .unwrap()
            else {
                panic!("expected publication")
            };
            assert_eq!(second.identity.activation, first.identity.activation);
            assert_eq!(second.identity.operation, first.identity.operation + 1);
            assert!(matches!(second.operation, Op::AddDataSegment {backing,..} if backing==handle));
            assert_eq!(provider.read_bytes().unwrap(), [0; 8]);
            drop(second);
            drop(machine.enter_world());
        } else {
            assert!(
                machine
                    .resume_workspace(first.continuation, Reply::Count(7), None)
                    .is_err()
            );
        }
        assert!(
            provider.read_bytes().is_err(),
            "rejected or abandoned draft remained live"
        );
    }
}

#[test]
fn compiler_data_service_binds_the_published_world_and_preserves_its_token() {
    let mut fixture = Fixture::new();
    let function = add_segment_function(&mut fixture);
    let mut machine = Machine::new().unwrap();
    let memory_owner = std::sync::Arc::downgrade(&machine.memory.retained_domain());
    let requests = Rc::new(RefCell::new(Vec::new()));
    let drafts = Rc::new(RefCell::new(Vec::new()));
    let store = Rc::new(RefCell::new(jai_engine::WorkspaceStore::new()));
    let workspace = store.borrow_mut().create("published-token").unwrap();
    let mut bodies = Bodies {
        workspaces: Rc::clone(&store),
        workspace: Some(workspace),
        workspace_probe: Some(WorkspaceWorldProbe {
            execution: Rc::downgrade(&machine.local),
            requests: Rc::clone(&requests),
            drafts: Rc::clone(&drafts),
            failure_at: None,
            panic_at: None,
        }),
        ..Bodies::default()
    };
    bodies.functions.insert(key(1), function);
    let inputs = bodies.execution_inputs(&fixture.image());
    let input = start_input(inputs, key(1));
    let activation = machine.prepare_start(input.clone()).unwrap();
    assert_eq!(
        machine.start(&activation, input, &[]).unwrap(),
        super::super::ActivationStop::Returned
    );
    assert_eq!(*requests.borrow(), [1, 2]);
    assert!(bodies.compiler_backings.borrow().is_empty());
    let returned = activation.observe(&machine).unwrap().returned.unwrap();
    assert_eq!(returned.bytes(1).unwrap(), &[1]);
    let value = MachineValue::new(Arc::clone(&returned), 0).unwrap();
    let jai_memory::ReferenceObservation::Complete(ReferenceInterpretation::Storage(storage)) =
        value.representation().reference(0..8).unwrap()
    else {
        panic!("the returned token retains its allocation authority");
    };
    let storage = storage.clone();
    // A segment token is genuine storage but has no global symbol or
    // constant backing. Even a zero-length view must not erase the token.
    let byte = fixture.primitive(PrimitiveType::U8);
    let view = fixture.types.intern(Type::ArrayView { element: byte });
    let mut descriptor = Representation::initialized(&[0; 16]).unwrap();
    drop(
        descriptor
            .replace(8..16, &storage.pointer_representation(), 0..8)
            .unwrap(),
    );
    assert_eq!(
        machine
            .constant_representation(
                &fixture.image(),
                view,
                &descriptor,
                &mut ConstantInterner::new()
            )
            .unwrap(),
        None
    );
    assert!(storage.same_allocation(&drafts.borrow()[0]));
    let authority = storage
        .compiler_authority(machine.memory.domain())
        .unwrap()
        .unwrap();
    let Some(jai_engine::CompilerDataIdentity::Segment(handle)) = authority.identity() else {
        panic!("the token is bound to a real data segment");
    };
    assert_eq!(handle.workspace, workspace);
    assert_eq!(
        storage
            .read_value(machine.memory.domain(), 8)
            .unwrap()
            .initialized_bytes(0..8)
            .unwrap(),
        &[0; 8]
    );
    let provider = store
        .borrow()
        .data_segment_backing(handle)
        .unwrap()
        .unwrap()
        .clone();
    drop(machine.enter_world());
    assert_eq!(provider.read_bytes().unwrap(), [0; 8]);
    drop(value);
    drop(returned);
    drop(activation);
    {
        let owner = machine.enter_world();
        assert!(storage.read_value(owner.memory.domain(), 8).is_ok());
        store.borrow_mut().destroy(workspace).unwrap();
        assert!(storage.read_value(owner.memory.domain(), 8).is_err());
    }
    assert!(provider.read_bytes().is_err());
    drop(machine);
    assert!(memory_owner.upgrade().is_none());
}

#[test]
fn compiler_data_custody_failure_does_not_issue_publication() {
    check_data_service_cleanup(1, false);
}

#[test]
fn compiler_data_custody_unwind_does_not_issue_publication() {
    check_data_service_cleanup(1, true);
}

#[test]
fn compiler_data_publication_failure_releases_the_unpublished_draft() {
    check_data_service_cleanup(2, false);
}

#[test]
fn compiler_data_publication_unwind_releases_the_unpublished_draft() {
    check_data_service_cleanup(2, true);
}

fn check_data_service_cleanup(interruption: u64, unwind: bool) {
    let mut fixture = Fixture::new();
    let string = fixture.primitive(PrimitiveType::String);
    let s64 = fixture.primitive(PrimitiveType::S64);
    let boolean = fixture.primitive(PrimitiveType::Bool);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let name = fixture
        .constants
        .intern(ConstantValue::String(b"unpublished".to_vec()));
    let flags = fixture.integer(jai_engine::CompilerDataSegmentCharacteristics::READ.abi_value());
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), Vec::new()));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let name = builder.append_constant(entry, string, name, None).unwrap();
    let u32_ty = fixture.primitive(PrimitiveType::U32);
    let flags = builder.append_constant(entry, u32_ty, flags, None).unwrap();
    builder
        .append_compile_time_values(
            entry,
            &[pointer, boolean],
            jai_jir::CompileTimeOp::CompilerAddDataSegment { name, flags },
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    let mut machine = Machine::new().unwrap();
    let requests = Rc::new(RefCell::new(Vec::new()));
    let drafts = Rc::new(RefCell::new(Vec::new()));
    let mut bodies = Bodies {
        workspace_probe: Some(WorkspaceWorldProbe {
            execution: Rc::downgrade(&machine.local),
            requests: Rc::clone(&requests),
            drafts: Rc::clone(&drafts),
            failure_at: (!unwind).then_some(interruption),
            panic_at: unwind.then_some(interruption),
        }),
        ..Bodies::default()
    };
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let input = start_input(inputs, key(1));
    let activation = machine.prepare_start(input.clone()).unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        machine.start(&activation, input, &[])
    }));
    if unwind {
        let panic = result.expect_err("the original service panic propagates");
        assert_eq!(
            panic.downcast_ref::<&str>(),
            Some(&"workspace service interrupted")
        );
    } else {
        assert_eq!(
            result.unwrap().unwrap(),
            super::super::ActivationStop::Failed
        );
        assert_eq!(
            activation.observe(&machine).unwrap().fault.unwrap().message,
            "injected workspace service failure"
        );
    }
    assert!(machine.local.parked_runs.borrow().is_empty());
    assert_eq!(*requests.borrow(), (1..=interruption).collect::<Vec<_>>());
    let drafts = drafts.borrow();
    assert_eq!(drafts.len(), 1, "one draft allocation was prepared");
    assert!(
        drafts[0].read_value(machine.memory.domain(), 8).is_err(),
        "the unbound draft must expire on failure and unwind in either request"
    );
    let inner = machine.activation(&activation).unwrap();
    let core = inner.run.as_ref().unwrap().core();
    assert_eq!(core.workspace_operation, interruption + 1);
    let completion = core.applied.as_ref().unwrap().try_read().unwrap();
    if unwind {
        assert!(matches!(
            completion.as_ref(),
            Some(jai_comptime_protocol::HostCompletion::Unwound)
        ));
    } else {
        assert!(matches!(
            completion.as_ref(),
            Some(jai_comptime_protocol::HostCompletion::Returned(Ok(_)))
        ));
    }
}

#[test]
fn compiler_data_copy_preserves_reference_fragments_after_source_release() {
    let mut machine = Machine::new().unwrap();
    let mut store = jai_engine::WorkspaceStore::new();
    let workspace = store.create("copy").unwrap();
    let pointee = machine.memory.allocate(3, 1).unwrap();
    let pointee_reference = machine.memory.storage_reference(pointee.address()).unwrap();
    machine
        .memory
        .retained_domain()
        .write_reference(
            &pointee_reference,
            &Representation::initialized(&[23, 61, 97]).unwrap(),
        )
        .unwrap();
    let source = machine.memory.allocate(8, 8).unwrap();
    let source_reference = machine.memory.storage_reference(source.address()).unwrap();
    let pointer = pointee_reference.pointer_representation();
    let mut fragmented = Representation::uninitialized(8).unwrap();
    drop(fragmented.replace(0..3, &pointer, 0..3).unwrap());
    drop(fragmented.replace(3..8, &pointer, 3..8).unwrap());
    machine
        .memory
        .retained_domain()
        .write_reference(&source_reference, &fragmented)
        .unwrap();
    let value = source_reference
        .read_value(machine.memory.domain(), 8)
        .unwrap();
    let data = publish_value(&mut machine, &mut store, workspace, &value);
    machine.memory.free(source.address()).unwrap();
    let copied = data.read_value(machine.memory.domain(), 8).unwrap();
    let jai_memory::ReferenceObservation::Complete(ReferenceInterpretation::Storage(target)) =
        copied.reference(0..8).unwrap()
    else {
        panic!("copied pointer provenance")
    };
    assert!(target.same_allocation(&pointee_reference));
    assert_eq!(
        target
            .read_value(machine.memory.domain(), 3)
            .unwrap()
            .initialized_bytes(0..3)
            .unwrap(),
        &[23, 61, 97]
    );
    assert!(
        CompilerDataDraft::new(
            &machine.memory,
            &Representation::uninitialized(1).unwrap(),
            None
        )
        .is_err()
    );
    assert_eq!(store.compiler_global_data(workspace).unwrap().len(), 1);
}

#[test]
fn compiler_callable_discovery_follows_selected_roots_and_storage_edges() {
    jai_base::run_on_compiler_stack(|| {
        let mut machine = Machine::new().unwrap();
        let mut store = jai_engine::WorkspaceStore::new();
        let workspace = store.create("callable-order").unwrap();
        let mut bodies = Bodies::default();
        let keys =
            [1, 2, 3, 4, 5].map(|slot| key(slot).with_stage(jai_jir::ExecutableStage::Runtime));
        for key in &keys {
            let mut builder =
                FunctionBuilder::new(SignatureId(1), signature(Vec::new(), Vec::new()));
            let block = builder.create_block();
            builder
                .set_terminator(block, Terminator::Return { values: Vec::new() }, None)
                .unwrap();
            bodies
                .functions
                .insert(key.clone(), builder.finish().unwrap());
        }
        let mut fixture = Fixture::new();
        let byte = fixture.primitive(PrimitiveType::U8);
        let bytes = fixture.types.intern(Type::FixedArray {
            element: byte,
            length: 8,
        });
        let image = fixture.image();
        let inputs = bodies.execution_inputs(&image);
        let mut procedures = keys
            .iter()
            .map(|key| {
                let function = machine.function_id(&inputs, key).unwrap();
                let address = machine.procedure_value(function, None).unwrap();
                let reference = machine.procedure_reference(function).unwrap().unwrap();
                Representation::from_reference(
                    address.to_le_bytes(),
                    ReferenceInterpretation::Procedure(reference),
                )
            })
            .collect::<Vec<_>>();

        let global = GlobalKey::new(jai_base::UnitId(1023), GlobalDeclarationId(7));
        bodies.globals.borrow_mut().insert(global.clone(), Global {
            ty: bytes,
            symbol: None,
            initialization: super::super::GlobalInitialization::Ready(None),
        });
        let mut registers = Registers::default();
        let address = machine
            .global_address(&mut registers, &image, &inputs, global.clone(), None)
            .unwrap();
        let storage = machine.memory.storage_reference(address).unwrap();
        machine
            .memory
            .retained_domain()
            .write_reference(&storage, &procedures[4])
            .unwrap();
        let first = publish(&mut machine, &mut store, workspace, &[0; 24]);
        let second = publish_value_as(
            &mut machine,
            &mut store,
            workspace,
            &procedures[2],
            jai_engine::CompilerDataSegmentIndex::Writable,
        );
        let child = machine.memory.allocate(16, 8).unwrap();
        let child = machine.memory.storage_reference(child.address()).unwrap();
        let memory = machine.memory.retained_domain();
        memory.write_reference(&child, &procedures[0]).unwrap();
        memory
            .write_reference(
                &child.offset_bytes(8).unwrap(),
                &child.pointer_representation(),
            )
            .unwrap();
        memory
            .write_reference(&first, &child.pointer_representation())
            .unwrap();
        memory
            .write_reference(&first.offset_bytes(8).unwrap(), &procedures[1])
            .unwrap();
        memory
            .write_reference(
                &first.offset_bytes(16).unwrap(),
                &storage.pointer_representation(),
            )
            .unwrap();
        // Reset selects the admitted callable, not this later replacement.
        memory.write_reference(&second, &procedures[3]).unwrap();

        let capture = crate::CompilerDataCapture::from_workspace(&store, workspace).unwrap();
        assert_eq!(
            capture
                .callables(&fixture.types, &fixture.aggregates, fixture.target)
                .unwrap(),
            [1, 2, 0, 4]
                .into_iter()
                .map(|index| keys[index].callable_identity().unwrap())
                .collect::<Vec<_>>()
        );

        let shared =
            MachineValue::from_projection(machine.global_projection(global).unwrap().unwrap());
        // Native selection needs the issuer even when the VM can enumerate
        // and encode these providers without a certified program.
        for result in [
            capture.retained_targets(),
            MachineValue::retained_targets(
                [("alias", &shared)],
                [],
                &fixture.stores,
                fixture.target,
            ),
        ] {
            assert!(
                matches!(result, Err(crate::DataImageError::InvalidValue { message, .. })
                if message.contains("no original certified program"))
            );
        }

        let mut builder =
            crate::DataImageBuilder::new(&fixture.types, &fixture.aggregates, fixture.target);
        builder
            .add_root("plain", bytes, crate::Value::RawBytes {
                bytes: vec![0; 8],
                relocations: vec![jai_semantic_model::DataImageRelocation {
                    offset: 0,
                    target: jai_semantic_model::DataImageRelocationTarget::Function(
                        "plain-function".into(),
                    ),
                    addend: 0,
                    callable: keys[3].callable_identity(),
                    callable_signature: None,
                }],
            })
            .unwrap();
        builder.bind_compiler_data(&capture);
        builder
            .add_argument_root(
                "retained",
                bytes,
                super::super::ExecutionArgument::encoded(procedures.pop().unwrap(), &machine),
            )
            .unwrap();
        for symbol in ["alias_first", "alias_second"] {
            builder
                .add_root(symbol, bytes, crate::Value::Machine {
                    ty: bytes,
                    value: shared.clone(),
                })
                .unwrap();
        }
        let emitted = builder.build_native().unwrap();
        assert_eq!(
            emitted.certified_callables().count(),
            0,
            "providers without certified programs remain valid",
        );
        let sites = emitted
            .relocations()
            .map(|(site, _)| site)
            .collect::<Vec<_>>();
        assert!(matches!(
            sites.as_slice(),
            [
                jai_jir::NativeDataSite::ImageRelocation { .. },
                jai_jir::NativeDataSite::CompilerGlobalRelocation { symbol: first_a, .. },
                jai_jir::NativeDataSite::CompilerGlobalRelocation { symbol: first_b, .. },
                jai_jir::NativeDataSite::CompilerGlobalRelocation { symbol: first_c, .. },
                jai_jir::NativeDataSite::CompilerGlobalRelocation { symbol: second, .. },
                jai_jir::NativeDataSite::ImageRelocation { .. },
                jai_jir::NativeDataSite::ImageRelocation { .. },
                jai_jir::NativeDataSite::ImageRelocation { .. },
                jai_jir::NativeDataSite::ImageRelocation { .. },
            ] if first_a == first_b && first_a == first_c && first_a != second
        ));
        let emitted_callables = emitted.callables().unwrap();
        assert_eq!(
            emitted_callables,
            [3, 1, 2, 4, 4, 0]
                .into_iter()
                .map(|index| keys[index].callable_identity().unwrap())
                .collect::<Vec<_>>(),
            "ordinary, Compiler and retained roots and their backing edges share one walk"
        );
        let graph = jai_jir::ExecutableGraph::new(
            bodies.functions.clone(),
            BTreeMap::new(),
            BTreeMap::new(),
            keys.iter().cloned().collect(),
        )
        .unwrap();
        let selected_bodies = emitted_callables
            .iter()
            .map(|callable| {
                keys.iter()
                    .find(|key| key.callable_identity().as_ref() == Some(callable))
                    .unwrap()
                    .clone()
            })
            .collect::<Vec<_>>();
        let target = jai_semantic_model::FrozenTarget::with_layout(fixture.target);
        let project = |roots: &[ExecutableBodyKey]| {
            graph
                .prepare_output(
                    &target,
                    roots,
                    |body, _, _| Ok::<_, ()>(body.output_origin_bytes().unwrap()),
                    |_, _, _| Ok::<_, ()>(Vec::new()),
                )
                .unwrap()
        };
        let selected_output = project(&selected_bodies);
        let expected_bodies = [3, 1, 2, 4, 4, 0].map(|index| keys[index].clone());
        let expected_output = project(&expected_bodies);
        assert_eq!(
            selected_output.symbol(&keys[0], "body"),
            expected_output.symbol(&keys[0], "body")
        );
        let reversed = selected_bodies.iter().rev().cloned().collect::<Vec<_>>();
        assert_ne!(
            selected_output.symbol(&keys[0], "body"),
            project(&reversed).symbol(&keys[0], "body"),
            "executable output must retain the actual selected body order"
        );
        let (image, globals, _) = emitted.into_parts();
        let image = image.unwrap();
        assert_eq!(
            image
                .roots
                .iter()
                .map(|root| root.symbol.as_str())
                .collect::<Vec<_>>(),
            ["plain", "retained", "alias_first", "alias_second"]
        );
        assert_eq!(image.roots[2].offset, image.roots[3].offset);
        assert_eq!(
            image
                .relocations
                .iter()
                .filter(|relocation| relocation.offset == image.roots[2].offset)
                .count(),
            1,
            "two root aliases emit their shared backing edge once"
        );
        for root in &image.roots {
            assert_eq!(
                &image.bytes[root.offset as usize..root.offset as usize + 8],
                &[0; 8]
            );
        }
        assert_eq!(globals.len(), 2);
    });
}

#[test]
fn compiler_data_pointer_uses_the_selected_unnamed_global_contents() {
    let mut machine = Machine::new().unwrap();
    let mut store = jai_engine::WorkspaceStore::new();
    let workspace = store.create("changed-shared-backing").unwrap();
    let mut fixture = Fixture::new();
    let byte = fixture.primitive(PrimitiveType::U8);
    let image = fixture.image();
    let bodies = Bodies::default();
    let global = GlobalKey::new(jai_base::UnitId(1024), GlobalDeclarationId(8));
    bodies.globals.borrow_mut().insert(global.clone(), Global {
        ty: byte,
        symbol: None,
        initialization: super::super::GlobalInitialization::Ready(None),
    });
    let inputs = bodies.execution_inputs(&image);
    let mut registers = Registers::default();
    let address = machine
        .global_address(&mut registers, &image, &inputs, global.clone(), None)
        .unwrap();
    machine.memory.write(address, &[7]).unwrap();
    let storage = machine.memory.storage_reference(address).unwrap();
    let compiler_root = publish(&mut machine, &mut store, workspace, &[0; 8]);
    machine
        .memory
        .retained_domain()
        .write_reference(&compiler_root, &storage.pointer_representation())
        .unwrap();
    let compiler = crate::CompilerDataCapture::from_workspace(&store, workspace).unwrap();

    machine.memory.write(address, &[9]).unwrap();
    let selected =
        MachineValue::from_projection(machine.global_projection(global).unwrap().unwrap());
    let mut builder =
        crate::DataImageBuilder::new(&fixture.types, &fixture.aggregates, fixture.target);
    builder.bind_compiler_data(&compiler);
    builder
        .add_root("selected_global", byte, crate::Value::Machine {
            ty: byte,
            value: selected,
        })
        .unwrap();
    let (image, globals, _) = builder.build_native().unwrap().into_parts();
    let image = image.unwrap();
    let root = image
        .roots
        .iter()
        .find(|root| root.symbol == "selected_global")
        .unwrap();
    assert_eq!(image.bytes[root.offset as usize], 9);
    assert!(
        globals
            .values()
            .flat_map(|global| &global.relocations)
            .any(|relocation| relocation.target
                == jai_semantic_model::DataImageRelocationTarget::Allocation(
                    "selected_global".into()
                ))
    );
}

#[test]
fn independently_selected_global_observations_cannot_disagree() {
    let mut machine = Machine::new().unwrap();
    let mut fixture = Fixture::new();
    let byte = fixture.primitive(PrimitiveType::U8);
    let image = fixture.image();
    let bodies = Bodies::default();
    let global = GlobalKey::new(jai_base::UnitId(1024), GlobalDeclarationId(10));
    bodies.globals.borrow_mut().insert(global.clone(), Global {
        ty: byte,
        symbol: None,
        initialization: super::super::GlobalInitialization::Ready(None),
    });
    let inputs = bodies.execution_inputs(&image);
    let address = machine
        .global_address(
            &mut Registers::default(),
            &image,
            &inputs,
            global.clone(),
            None,
        )
        .unwrap();
    let storage = machine.memory.storage_reference(address).unwrap();
    let observe = |left, right| {
        let memory = machine.memory.domain();
        let mut builder =
            crate::DataImageBuilder::new(&fixture.types, &fixture.aggregates, fixture.target);
        for (symbol, content) in [("first_global", left), ("second_global", right)] {
            memory.write_reference(&storage, &content).unwrap();
            let value = MachineValue::from_projection(
                machine.global_projection(global.clone()).unwrap().unwrap(),
            );
            builder
                .add_root(symbol, byte, crate::Value::Machine { ty: byte, value })
                .unwrap();
        }
        builder.build_native()
    };
    for (first, second) in [
        (
            Representation::initialized(&[7]).unwrap(),
            Representation::initialized(&[9]).unwrap(),
        ),
        (
            Representation::uninitialized(1).unwrap(),
            Representation::initialized(&[0]).unwrap(),
        ),
    ] {
        let error = observe(first, second)
            .expect_err("independent snapshots cannot give a global two contents");
        assert!(
            matches!(error, crate::DataImageError::InvalidValue { ref message, .. } if message.contains("independently selected contents")),
            "{error:?}"
        );
    }
    assert!(
        observe(
            Representation::uninitialized(1).unwrap(),
            Representation::uninitialized(1).unwrap()
        )
        .is_ok()
    );
}

#[test]
fn independently_selected_equal_global_observations_can_share_backing() {
    let mut machine = Machine::new().unwrap();
    let mut fixture = Fixture::new();
    let byte = fixture.primitive(PrimitiveType::U8);
    let image = fixture.image();
    let bodies = Bodies::default();
    let global = GlobalKey::new(jai_base::UnitId(1024), GlobalDeclarationId(11));
    bodies.globals.borrow_mut().insert(global.clone(), Global {
        ty: byte,
        symbol: None,
        initialization: super::super::GlobalInitialization::Ready(None),
    });
    let inputs = bodies.execution_inputs(&image);
    let address = machine
        .global_address(
            &mut Registers::default(),
            &image,
            &inputs,
            global.clone(),
            None,
        )
        .unwrap();
    machine.memory.write(address, &[7]).unwrap();
    let first =
        MachineValue::from_projection(machine.global_projection(global.clone()).unwrap().unwrap());
    let second = MachineValue::from_projection(machine.global_projection(global).unwrap().unwrap());
    let mut builder =
        crate::DataImageBuilder::new(&fixture.types, &fixture.aggregates, fixture.target);
    for (symbol, value) in [("first_global", first), ("second_global", second)] {
        builder
            .add_root(symbol, byte, crate::Value::Machine { ty: byte, value })
            .unwrap();
    }
    let (image, ..) = builder.build_native().unwrap().into_parts();
    let image = image.unwrap();
    let roots = image
        .roots
        .iter()
        .filter(|root| root.symbol == "first_global" || root.symbol == "second_global")
        .collect::<Vec<_>>();
    assert_eq!(roots.len(), 2);
    assert_eq!(roots[0].offset, roots[1].offset);
    assert_eq!(image.bytes[roots[0].offset as usize], 7);
}

#[test]
fn a_later_any_backing_selects_the_definition_before_its_alias_is_encoded() {
    let mut machine = Machine::new().unwrap();
    let mut fixture = Fixture::new();
    let byte = fixture.primitive(PrimitiveType::U8);
    let any = fixture.primitive(PrimitiveType::Any);
    let type_ty = fixture.primitive(PrimitiveType::Type);
    let bodies = Bodies::default();
    let global = GlobalKey::new(jai_base::UnitId(1024), GlobalDeclarationId(12));
    // The Any payload names the actual definition. The separate image root is
    // an address alias with an older observation of that same physical byte.
    bodies.globals.borrow_mut().insert(global.clone(), Global {
        ty: byte,
        symbol: Some("holder.__payload".into()),
        initialization: super::super::GlobalInitialization::Ready(None),
    });
    let inputs = bodies.execution_inputs(&fixture.image());
    let address = machine
        .global_address(
            &mut Registers::default(),
            &fixture.image(),
            &inputs,
            global.clone(),
            None,
        )
        .unwrap();
    let observe = |v| {
        machine.memory.domain().write(address, &[v]).unwrap();
        crate::Value::Machine {
            ty: byte,
            value: MachineValue::from_projection(
                machine.global_projection(global.clone()).unwrap().unwrap(),
            ),
        }
    };
    let alias = observe(7);
    let actual = observe(9);
    let type_info_id = jai_semantic_model::TypeInfoId::Interned(0);
    let type_infos = jai_semantic_model::TypeInfoStore::new();
    let holder = crate::Value::Any {
        type_info: crate::TypeInfoHandle::local(&type_infos, type_info_id),
        witness: byte,
        value: Box::new(actual),
    };
    for order in [
        [
            ("alias", byte, alias.clone()),
            ("holder", any, holder.clone()),
        ],
        [
            ("holder", any, holder.clone()),
            ("alias", byte, alias.clone()),
        ],
    ] {
        let mut builder =
            crate::DataImageBuilder::new(&fixture.types, &fixture.aggregates, fixture.target);
        builder
            .add_root(type_info_id.image_symbol(), type_ty, crate::Value::Null)
            .unwrap();
        for (name, ty, value) in order {
            builder.add_root(name, ty, value).unwrap();
        }
        let result = builder.build_native().unwrap();
        let image = result.image().unwrap();
        let alias = image.roots.iter().find(|r| r.symbol == "alias").unwrap();
        assert_eq!(image.bytes[alias.offset as usize], 9);
        assert!(image.relocations.iter().any(|r| matches!(&r.target,jai_semantic_model::DataImageRelocationTarget::Allocation(s) if s=="alias")));
    }
}

#[test]
fn compiler_data_pointer_uses_the_selected_named_global_contents() {
    let mut machine = Machine::new().unwrap();
    let mut store = jai_engine::WorkspaceStore::new();
    let workspace = store.create("changed-named-global").unwrap();
    let mut fixture = Fixture::new();
    let byte = fixture.primitive(PrimitiveType::U8);
    let image = fixture.image();
    let bodies = Bodies::default();
    let global = GlobalKey::new(jai_base::UnitId(1024), GlobalDeclarationId(9));
    let symbol = "selected_global";
    bodies.globals.borrow_mut().insert(global.clone(), Global {
        ty: byte,
        symbol: Some(symbol.into()),
        initialization: super::super::GlobalInitialization::Ready(None),
    });
    let inputs = bodies.execution_inputs(&image);
    let mut registers = Registers::default();
    let address = machine
        .global_address(&mut registers, &image, &inputs, global.clone(), None)
        .unwrap();
    machine.memory.write(address, &[7]).unwrap();
    let storage = machine.memory.storage_reference(address).unwrap();
    let compiler_root = publish(&mut machine, &mut store, workspace, &[0; 8]);
    machine
        .memory
        .retained_domain()
        .write_reference(&compiler_root, &storage.pointer_representation())
        .unwrap();
    let compiler = crate::CompilerDataCapture::from_workspace(&store, workspace).unwrap();
    machine.memory.write(address, &[9]).unwrap();
    assert_eq!(compiler.file_target(symbol), Some(&global));
    // The file definition is not in this projection: follow the named edge,
    // not the old contents reachable through the Compiler capture.
    let mut discovery =
        crate::DataImageBuilder::new(&fixture.types, &fixture.aggregates, fixture.target);
    discovery.bind_compiler_data(&compiler);
    let edges = discovery.discover_native_dependencies().unwrap();
    let [edge] = edges.as_slice() else {
        panic!("expected one reference to file storage")
    };
    assert_eq!(
        edge.relocation.target,
        jai_semantic_model::DataImageRelocationTarget::Allocation(symbol.into())
    );
    assert_eq!((edge.relocation.offset, edge.relocation.addend), (0, 0));
    let selected =
        MachineValue::from_projection(machine.global_projection(global).unwrap().unwrap());
    let mut builder =
        crate::DataImageBuilder::new(&fixture.types, &fixture.aggregates, fixture.target);
    builder.bind_compiler_data(&compiler);
    builder
        .add_root(symbol, byte, crate::Value::Machine {
            ty: byte,
            value: selected,
        })
        .unwrap();
    let emitted = builder.build_native().unwrap();
    let (image, globals, _) = emitted.into_parts();
    let image = image.unwrap();
    let root = image
        .roots
        .iter()
        .find(|root| root.symbol == symbol)
        .unwrap();
    assert_eq!(image.bytes[root.offset as usize], 9);
    assert!(
        globals
            .values()
            .flat_map(|global| &global.relocations)
            .any(|relocation| relocation.target
                == jai_semantic_model::DataImageRelocationTarget::Allocation(symbol.into()))
    );
}

#[test]
fn compiler_data_self_and_mutual_pointers_do_not_retain_domains() {
    let mut store = jai_engine::WorkspaceStore::new();
    let workspace = store.create("cycle").unwrap();
    let mut a_machine = Machine::new().unwrap();
    let mut b_machine = Machine::new().unwrap();
    let a_owner = std::sync::Arc::downgrade(&a_machine.memory.retained_domain());
    let b_owner = std::sync::Arc::downgrade(&b_machine.memory.retained_domain());
    let a = publish(&mut a_machine, &mut store, workspace, &[0; 16]);
    let b = publish(&mut b_machine, &mut store, workspace, &[0; 8]);
    a_machine
        .memory
        .retained_domain()
        .write_reference(&a, &a.pointer_representation())
        .unwrap();
    a_machine
        .memory
        .retained_domain()
        .write_reference(&a.offset_bytes(8).unwrap(), &b.pointer_representation())
        .unwrap();
    b_machine
        .memory
        .retained_domain()
        .write_reference(&b, &a.pointer_representation())
        .unwrap();
    let a_symbol = a.static_symbol(a_machine.memory.domain()).unwrap().unwrap();
    let b_symbol = b.static_symbol(b_machine.memory.domain()).unwrap().unwrap();
    drop(b_machine.enter_world());
    let capture = crate::CompilerDataCapture::from_workspace(&store, workspace).unwrap();
    let mut fixture = Fixture::new();
    fixture.primitive(PrimitiveType::U8);
    let mut builder =
        crate::DataImageBuilder::new(&fixture.types, &fixture.aggregates, fixture.target);
    builder.bind_compiler_data(&capture);
    let (image, globals, _) = builder.build_native().unwrap().into_parts();
    assert!(image.is_none());
    assert_eq!(globals[&a_symbol].relocations.len(), 2);
    assert_eq!(globals[&b_symbol].relocations.len(), 1);
    assert_eq!(
        globals[&a_symbol].relocations[0].target,
        jai_semantic_model::DataImageRelocationTarget::Allocation(a_symbol.clone())
    );
    assert_eq!(
        globals[&a_symbol].relocations[1].target,
        jai_semantic_model::DataImageRelocationTarget::Allocation(b_symbol.clone())
    );
    assert_eq!(
        globals[&b_symbol].relocations[0].target,
        jai_semantic_model::DataImageRelocationTarget::Allocation(a_symbol)
    );
    assert!(a.read_value(a_machine.memory.domain(), 16).is_ok());
    let b_owner_scope = b_machine.enter_world();
    assert!(a.read_value(b_owner_scope.memory.domain(), 1).is_err());
    assert!(b.read_value(b_owner_scope.memory.domain(), 8).is_ok());
    drop(a_machine);
    assert!(a_owner.upgrade().is_none());
    assert!(b.read_value(b_owner_scope.memory.domain(), 8).is_ok());
    drop(b_owner_scope);
    drop(b_machine);
    assert!(b_owner.upgrade().is_none());
    assert!(
        store
            .compiler_global_data(workspace)
            .unwrap()
            .iter()
            .all(|entry| entry.backing.read_bytes().is_err())
    );
}

#[test]
fn compiler_data_destroyed_workspace_revokes_vm_reads() {
    let mut machine = Machine::new().unwrap();
    let owner = std::sync::Arc::downgrade(&machine.memory.retained_domain());
    let mut store = jai_engine::WorkspaceStore::new();
    let workspace = store.create("destroy").unwrap();
    let storage = publish(&mut machine, &mut store, workspace, &[19, 47]);
    assert_eq!(
        storage
            .read_value(machine.memory.domain(), 2)
            .unwrap()
            .initialized_bytes(0..2)
            .unwrap(),
        &[19, 47]
    );
    store.destroy(workspace).unwrap();
    assert!(storage.read_value(machine.memory.domain(), 2).is_err());
    drop(machine);
    assert!(owner.upgrade().is_none());
}

#[test]
fn compiler_data_retirement_reclaims_only_expired_backing() {
    let mut machine = Machine::new().unwrap();
    let mut store = jai_engine::WorkspaceStore::new();
    let first = store.create("retire-first").unwrap();
    let second = store.create("retire-second").unwrap();
    let expired = publish(&mut machine, &mut store, first, &[13; 8]);
    let live = publish(&mut machine, &mut store, second, &[19; 8]);

    store.destroy(first).unwrap();
    machine.memory.retire_expired_compiler_data().unwrap();
    assert_eq!(machine.memory.allocation_extent(expired.address()), None);
    assert!(live.read_value(machine.memory.domain(), 8).is_ok());

    let ordinary = machine.memory.allocate(8, 8).unwrap();
    assert_eq!(ordinary.address(), expired.address());
    store.destroy(second).unwrap();
    machine.memory.retire_expired_compiler_data().unwrap();
    assert_eq!(machine.memory.allocation_extent(live.address()), None);
    assert_eq!(
        machine.memory.allocation_extent(ordinary.address()),
        Some(8)
    );
    assert!(expired.read_value(machine.memory.domain(), 8).is_err());
}

#[test]
fn callback_result_keeps_native_compiler_backing_after_workspace_destruction() {
    for foreign_thread in [false, true] {
        let mut fixture = Fixture::new();
        let s64 = fixture.primitive(PrimitiveType::S64);
        let pointer = fixture.types.intern(Type::Pointer {
            pointee: s64,
            typed: true,
        });
        let mut shape = signature(vec![pointer], vec![pointer]);
        shape.calling_convention = ExecutableCallingConvention::C;
        let mut builder = FunctionBuilder::new(SignatureId(1), shape);
        let entry = builder.create_block();
        let argument = builder
            .add_block_parameter(entry, pointer, jai_jir::ValueClass::Runtime)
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
        let execution = Rc::new(crate::CompilationExecution::default());
        let mut machine = Machine::with_compilation_execution(
            jai_module_libraries::ProviderInputs::external_only(),
            Rc::clone(&execution),
        )
        .unwrap();
        let world = Arc::downgrade(&machine.world);
        let mut store = jai_engine::WorkspaceStore::new();
        let workspace = store.create("callback-result-custody").unwrap();
        let storage = publish(&mut machine, &mut store, workspace, &[13; 8]);
        let address = {
            let mut scope = machine.enter_world();
            scope
                .procedure_address(&inputs, &key(1), "identity")
                .unwrap()
        };
        // SAFETY: this fixture's callback takes and returns one pointer-sized
        // C ABI word; the execution retains the published trampoline.
        let callback: unsafe extern "C" fn(u64) -> u64 = unsafe { std::mem::transmute(address) };
        let argument = storage.address();
        let returned = if foreign_thread {
            std::thread::spawn(move || {
                // SAFETY: callback has the C ABI word signature above and
                // the workspace storage remains live until this thread joins.
                unsafe { callback(argument) }
            })
            .join()
            .unwrap()
        } else {
            let mut scope = machine.enter_world();
            let returned = scope
                .call_native_function(None, jai_engine::RuntimeCheckMode::NONFATAL, &[], || {
                    // SAFETY: callback and the live workspace address match
                    // the signature above for this active native invocation.
                    unsafe { callback(argument) }
                })
                .unwrap();
            assert!(returned.trap.is_none());
            returned.value
        };
        assert_eq!(returned, argument);
        store.destroy(workspace).unwrap();
        {
            let machine = machine.enter_world();
            machine.memory.retire_expired_compiler_data().unwrap();
            let replacement = machine.memory.allocate(8, 8).unwrap();
            machine
                .memory
                .write(replacement.address(), &[91; 8])
                .unwrap();
            assert!(storage.read_value(machine.memory.domain(), 1).is_err());
            // SAFETY: the escaped callback result retains the original
            // initialized eight-byte backing and no concurrent writer exists.
            let native_bytes = unsafe { std::slice::from_raw_parts(returned as *const u8, 8) };
            assert_eq!(native_bytes, &[13; 8], "foreign_thread={foreign_thread}");
        }
        assert!(execution.policy().take_callback_failures().is_empty());
        drop(machine);
        assert!(world.upgrade().is_some());
        // SAFETY: callback custody retains the same initialized backing after
        // machine drop, until finish_callbacks below.
        let native_bytes = unsafe { std::slice::from_raw_parts(returned as *const u8, 8) };
        assert_eq!(native_bytes, &[13; 8]);
        execution.finish_callbacks();
        assert!(world.upgrade().is_none());
    }
}

#[test]
fn compiler_data_retirement_keeps_active_native_backing_until_call_return() {
    let mut machine = Machine::new().unwrap();
    let mut store = jai_engine::WorkspaceStore::new();
    let workspace = store.create("native-backing-custody").unwrap();
    let storage = publish(&mut machine, &mut store, workspace, &[13; 8]);
    let super::super::memory::NativeVisibilityPreparation::Ready(native_uses) = machine
        .memory
        .prepare_native_visibility(vec![storage.clone()])
        .unwrap()
    else {
        panic!("compiler data has no unresolved binder input");
    };
    store.destroy(workspace).unwrap();
    machine.memory.retire_expired_compiler_data().unwrap();
    assert_eq!(machine.memory.allocation_extent(storage.address()), Some(8));
    assert!(storage.read_value(machine.memory.domain(), 1).is_err());
    drop(native_uses);
    assert_eq!(machine.memory.allocation_extent(storage.address()), None);
    let reused = machine.memory.allocate(8, 8).unwrap();
    assert_eq!(reused.address(), storage.address());
    assert!(storage.read_value(machine.memory.domain(), 1).is_err());
}

#[test]
fn compiler_capture_refuses_another_stores_same_numbered_allocation() {
    let mut machine = Machine::new().unwrap();
    let mut store = jai_engine::WorkspaceStore::new();
    let local = store.create("local").unwrap();
    let root = publish(&mut machine, &mut store, local, &[0; 8]);
    let mut other = jai_engine::WorkspaceStore::new();
    let foreign = other.create("foreign").unwrap();
    // Same handle, symbol, VM and memory domain; only the issuing store and
    // allocation differ. A spelling/handle-only cut would emit a self-edge.
    let impostor = publish(&mut machine, &mut other, foreign, &[0; 8]);
    assert_eq!(
        root.static_symbol(machine.memory.domain()).unwrap(),
        impostor.static_symbol(machine.memory.domain()).unwrap()
    );
    machine
        .memory
        .retained_domain()
        .write_reference(&root, &impostor.pointer_representation())
        .unwrap();
    for _ in 0..2 {
        let Err(error) = crate::CompilerDataCapture::from_workspace(&store, local) else {
            panic!("foreign edge must be refused")
        };
        assert!(
            matches!(error, crate::DataImageError::InvalidValue { ref message, .. } if message.contains("no allocation in the selected workspace")),
            "{error:?}"
        );
    }
    machine
        .memory
        .retained_domain()
        .write_reference(&root, &root.pointer_representation())
        .unwrap();
    assert!(crate::CompilerDataCapture::from_workspace(&store, local).is_ok());
    store.destroy(local).unwrap();
    assert!(crate::CompilerDataCapture::from_workspace(&store, local).is_err());
}

#[test]
fn compiler_data_native_capture_freezes_symbolic_cycles_once() {
    let mut machine = Machine::new().unwrap();
    let mut store = jai_engine::WorkspaceStore::new();
    let workspace = store.create("native-cycle").unwrap();
    let a = publish(&mut machine, &mut store, workspace, &[0; 16]);
    let b = publish(&mut machine, &mut store, workspace, &[
        0, 0, 0, 0, 0, 0, 0, 0, 53,
    ]);
    machine
        .memory
        .retained_domain()
        .write_reference(&a, &b.pointer_representation())
        .unwrap();
    machine
        .memory
        .retained_domain()
        .write_reference(&a.offset_bytes(8).unwrap(), &a.pointer_representation())
        .unwrap();
    machine
        .memory
        .retained_domain()
        .write_reference(&b, &a.pointer_representation())
        .unwrap();
    let capture = crate::CompilerDataCapture::from_workspace(&store, workspace).unwrap();
    machine
        .memory
        .retained_domain()
        .write_reference(
            &b.offset_bytes(8).unwrap(),
            &Representation::initialized(&[99]).unwrap(),
        )
        .unwrap();
    let mut fixture = Fixture::new();
    fixture.primitive(PrimitiveType::U8);
    let mut builder =
        crate::DataImageBuilder::new(&fixture.types, &fixture.aggregates, fixture.target);
    builder.bind_compiler_data(&capture);
    let (image, globals, _) = builder.build_native().unwrap().into_parts();
    assert!(image.is_none());
    assert_eq!(globals.len(), 2);
    let a_symbol = a.static_symbol(machine.memory.domain()).unwrap().unwrap();
    let b_symbol = b.static_symbol(machine.memory.domain()).unwrap().unwrap();
    assert_eq!(globals[&a_symbol].bytes, [0; 16]);
    assert_eq!(globals[&b_symbol].bytes[8], 53);
    assert_eq!(globals[&a_symbol].relocations.len(), 2);
    assert_eq!(globals[&b_symbol].relocations.len(), 1);
    assert_eq!(
        globals[&a_symbol].relocations[0].target,
        jai_semantic_model::DataImageRelocationTarget::Allocation(b_symbol)
    );
    assert_eq!(
        globals[&a_symbol].relocations[1].target,
        jai_semantic_model::DataImageRelocationTarget::Allocation(a_symbol)
    );
}

#[test]
fn typed_vm_pointer_graph_created_after_unrelated_ffi_call_is_captured() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let pointer_s64 = fixture.types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let pointer_pointer_s64 = fixture.types.intern(Type::Pointer {
        pointee: pointer_s64,
        typed: true,
    });
    let signature = Arc::new(
        NativeSignature::prepare(
            &fixture.types,
            &fixture.aggregates,
            &fixture.target,
            "unrelated capture setup call",
            &NativeSignatureKey {
                calling_convention: ExecutableCallingConvention::C,
                has_context: false,
                arguments: vec![s64],
                result: Some(s64),
                fixed_arguments: None,
                forced_sret: false,
            },
        )
        .unwrap(),
    );
    let integer = Kind::Int(Width {
        bits: 64,
        signed: true,
    });
    let native = NativeCall {
        arguments: vec![(0, integer)],
        result: Some((8, integer)),
        signature,
    };
    let test_root = jai_test_support::TestRoot::new("typed-capture-after-ffi");
    let library_path = super::native_memory::compile_provider(&test_root);
    let mut libraries = jai_ffi::LibraryStore::new();
    let library = libraries
        .load_request(&jai_semantic_model::ResolvedLibraryRequest::External(
            jai_semantic_model::LinkerLibraryIdentity::Path(library_path),
        ))
        .unwrap();
    let symbol = libraries.symbol(library, "unrelated_value").unwrap();

    let mut machine = Machine::new().unwrap();
    let mut native_slots = Representation::uninitialized(16).unwrap();
    let prepared = {
        let mut slots = SlotWindow::new(&mut native_slots, 0..16).unwrap();
        slots.write(0, &41_i64.to_le_bytes()).unwrap();
        machine
            .prepare_native(
                &fixture.image(),
                symbol.address().as_u64(),
                Some(symbol.lease()),
                &native,
                &mut slots,
                Default::default(),
            )
            .unwrap()
    };
    let super::super::foreign::NativePreparation::Call {
        invocation,
        custody,
    } = prepared
    else {
        panic!("the unrelated FFI invocation is ready");
    };
    let call_result = machine
        .invoke_native(
            invocation,
            &mut 0,
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
            &jai_ffi::NativeEnvironment::ordinary(),
        )
        .unwrap();
    drop(custody);
    let super::super::foreign::NativeCompletion {
        value:
            super::super::foreign::NativeValue::Call(Ok(Some(super::super::foreign::NativeReturn {
                slot: 8,
                value: FfiValue::Scalar(value),
                ..
            }))),
        trap: None,
        ..
    } = call_result
    else {
        panic!("the unrelated FFI call returns one scalar");
    };
    assert_eq!(value.integer().unwrap(), 42);
    drop(symbol);
    libraries.unload(library).unwrap();

    let global = GlobalKey::new(jai_base::UnitId(1022), GlobalDeclarationId(1));
    let bodies = Bodies::default();
    bodies.globals.borrow_mut().insert(global.clone(), Global {
        ty: pointer_pointer_s64,
        symbol: None,
        initialization: super::super::GlobalInitialization::Ready(None),
    });
    let image = fixture.image();
    let inputs = bodies.execution_inputs(&image);
    let mut registers = Registers::default();
    let root_address = machine
        .global_address(&mut registers, &image, &inputs, global.clone(), None)
        .unwrap();

    let node = machine.memory.allocate(8, 8).unwrap();
    let leaf = machine.memory.allocate(8, 8).unwrap();
    machine
        .memory
        .write(leaf.address(), &73_i64.to_le_bytes())
        .unwrap();
    let leaf_pointer = leaf.clone().into_representation();
    // SAFETY: these live VM allocations own the two pointer slots being written.
    unsafe {
        machine
            .memory
            .write_pointer_representation(node.address(), &leaf_pointer)
            .unwrap();
    }
    let node_pointer = node.clone().into_representation();
    // SAFETY: the declared pointer global owns this live storage slot.
    unsafe {
        machine
            .memory
            .write_pointer_representation(root_address, &node_pointer)
            .unwrap();
    }

    let projection = machine.global_projection(global).unwrap().unwrap();
    let value = MachineValue::from_projection(projection);
    let mut builder =
        crate::DataImageBuilder::new(&fixture.types, &fixture.aggregates, fixture.target);
    builder
        .add_root(
            "typed_vm_graph",
            pointer_pointer_s64,
            crate::Value::Machine {
                ty: pointer_pointer_s64,
                value,
            },
        )
        .unwrap();
    let (image, globals, _) = builder.build_native().unwrap().into_parts();
    let image = image.expect("the typed VM-owned graph is placed in the native image");
    assert!(globals.is_empty());
    let [root, node, leaf] = image.allocations.as_slice() else {
        panic!("the captured graph contains its root, pointer node, and leaf");
    };
    assert_eq!(root.symbol, "typed_vm_graph");
    assert_eq!(image.relocations.len(), 2);
    assert!(image.relocations.iter().any(|relocation| {
        relocation.target
            == jai_semantic_model::DataImageRelocationTarget::Allocation(node.symbol.clone())
    }));
    assert!(image.relocations.iter().any(|relocation| {
        relocation.target
            == jai_semantic_model::DataImageRelocationTarget::Allocation(leaf.symbol.clone())
    }));
}

#[test]
fn compiler_data_capture_refuses_foreign_written_opaque_host_pointer() {
    let mut machine = Machine::new().unwrap();
    let mut store = jai_engine::WorkspaceStore::new();
    let workspace = store.create("opaque-host-pointer").unwrap();
    let mut pointer = Representation::uninitialized(8).unwrap();
    drop(
        pointer
            .write_reference(
                0..8,
                &0_u64.to_le_bytes(),
                ReferenceInterpretation::NativePointer,
            )
            .unwrap(),
    );
    let backing = publish_value(&mut machine, &mut store, workspace, &pointer);
    let uses = match machine
        .memory
        .prepare_native_visibility(vec![backing.clone()])
        .unwrap()
    {
        super::super::memory::NativeVisibilityPreparation::Ready(uses) => uses,
        _ => panic!("the backing has no unresolved binder input"),
    };
    let host_value = 73_u64;
    let host_address = (&host_value as *const u64) as u64;
    // SAFETY: this test owns the live compiler backing; capture must reject the
    // opaque host address without dereferencing it.
    unsafe {
        (backing.address() as *mut u64).write(host_address);
    }
    drop(uses);

    let capture = crate::CompilerDataCapture::from_workspace(&store, workspace).unwrap();
    let mut fixture = Fixture::new();
    fixture.primitive(PrimitiveType::U8);
    let mut builder =
        crate::DataImageBuilder::new(&fixture.types, &fixture.aggregates, fixture.target);
    builder.bind_compiler_data(&capture);
    let error = builder
        .build_native()
        .expect_err("capture accepted an untracked native pointer as ordinary bytes");
    assert!(
        matches!(
            &error,
            crate::DataImageError::ProcessLocalAddress { root } if root == &store.compiler_global_data(workspace).unwrap()[0].symbol
        ),
        "{error:?}"
    );
}

#[test]
fn compiler_data_and_ordinary_retained_storage_share_one_capture_graph() {
    let mut machine = Machine::new().unwrap();
    let mut store = jai_engine::WorkspaceStore::new();
    let workspace = store.create("ordinary-cycle").unwrap();
    let global = publish(&mut machine, &mut store, workspace, &[0; 8]);
    let ordinary = machine.memory.allocate(8, 8).unwrap();
    machine
        .memory
        .retained_domain()
        .write_reference(&global, &ordinary.clone().into_representation())
        .unwrap();
    let ordinary_reference = machine
        .memory
        .storage_reference(ordinary.address())
        .unwrap();
    machine
        .memory
        .retained_domain()
        .write_reference(&ordinary_reference, &global.pointer_representation())
        .unwrap();
    let capture = crate::CompilerDataCapture::from_workspace(&store, workspace).unwrap();
    let mut fixture = Fixture::new();
    fixture.primitive(PrimitiveType::U8);
    let mut builder =
        crate::DataImageBuilder::new(&fixture.types, &fixture.aggregates, fixture.target);
    builder.bind_compiler_data(&capture);
    let (image, globals, _) = builder.build_native().unwrap().into_parts();
    let image = image.unwrap();
    assert_eq!(image.allocations.len(), 1);
    let symbol = global
        .static_symbol(machine.memory.domain())
        .unwrap()
        .unwrap();
    assert_eq!(
        image.relocations[0].target,
        jai_semantic_model::DataImageRelocationTarget::Allocation(symbol.clone())
    );
    assert_eq!(
        globals[&symbol].relocations[0].target,
        jai_semantic_model::DataImageRelocationTarget::Allocation(
            image.allocations[0].symbol.clone()
        )
    );
}

struct CompilerInputs {
    base: Rc<dyn ExecutionInputs>,
    bindings: Vec<crate::machine::CompilerDataBinding>,
}

impl Program for CompilerInputs {
    fn type_info(
        &self,
        ty: jai_semantic_model::TypeId,
    ) -> Result<crate::machine::TypeInfoImage, crate::machine::Fault> {
        Err(crate::machine::Fault::new(format!(
            "this program makes no Type_Info records (type {})",
            ty.0
        )))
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

    fn compiler_service_owner(&self) -> Option<super::super::ActivationIdentity> {
        self.base.compiler_service_owner()
    }

    fn execution_input_identity(&self) -> Option<super::super::ExecutableInputIdentity> {
        self.base.execution_input_identity()
    }

    fn function(&self, key: &ExecutableBodyKey) -> Option<&Function> {
        self.base.function(key)
    }
    fn call_target(
        &self,
        caller: &ExecutableBodyKey,
        instruction: InstId,
    ) -> Option<&DirectCallTarget> {
        self.base.call_target(caller, instruction)
    }
    fn function_ref_target(
        &self,
        caller: &ExecutableBodyKey,
        instruction: InstId,
    ) -> Option<&DirectCallTarget> {
        self.base.function_ref_target(caller, instruction)
    }
    fn global(&self, key: GlobalKey) -> Option<Global> {
        self.base.global(key)
    }
    fn compiler_data(&self, symbol: &str) -> Option<crate::machine::CompilerDataBinding> {
        self.bindings
            .iter()
            .find(|binding| binding.symbol() == symbol)
            .cloned()
    }
}

impl ExecutionInputs for CompilerInputs {
    fn executable_image(&self) -> std::sync::Arc<dyn crate::machine::ExecutableImage> {
        self.base.executable_image()
    }

    fn image(&self) -> Image<'_> {
        self.base.image()
    }

    fn executable_product(
        &self,
        body: &ExecutableBodyKey,
    ) -> std::sync::Arc<crate::machine::ExecutableInputProduct> {
        self.base.executable_product(body)
    }
}

#[test]
fn compiler_data_stored_procedure_inputs_do_not_close_a_memory_cycle() {
    jai_base::run_on_compiler_stack(|| {
        let mut machine = Machine::new().unwrap();
        let memory_owner = std::sync::Arc::downgrade(&machine.memory.retained_domain());
        let store = Rc::new(RefCell::new(jai_engine::WorkspaceStore::new()));
        let workspace = store.borrow_mut().create("procedure-cycle").unwrap();
        let storage = publish(&mut machine, &mut store.borrow_mut(), workspace, &[0; 8]);
        let mut fixture = Fixture::new();
        let s64 = fixture.primitive(PrimitiveType::S64);
        let answer = fixture.integer(11);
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
        let key = key(1);
        let mut bodies = Bodies::default();
        bodies
            .functions
            .insert(key.clone(), builder.finish().unwrap());
        let base = bodies.execution_inputs(&fixture.image());
        let (global_data, store_identity) = {
            let store = store.borrow();
            (
                store.compiler_global_data(workspace).unwrap(),
                store.identity(),
            )
        };
        let world = Arc::clone(&machine.world);
        let bindings = global_data
            .into_iter()
            .filter_map(|data| match data.backing {
                jai_engine::GlobalDataBacking::Addressable(backing) => Some(
                    crate::machine::CompilerBacking::from_provider(&backing).and_then(|backing| {
                        backing.compiler_data_binding(data.symbol, store_identity)
                    }),
                ),
                jai_engine::GlobalDataBacking::Bytes(_) => None,
            })
            .collect::<Result<Vec<_>, _>>();
        drop(world);
        let bindings = bindings.unwrap();
        let inputs: Rc<dyn ExecutionInputs> = Rc::new(CompilerInputs { base, bindings });
        let function = machine.function_id(&inputs, &key).unwrap();
        let address = machine.procedure_value(function, None).unwrap();
        let reference = machine
            .procedure_reference(function)
            .unwrap()
            .expect("machine procedure retains its exact input");
        let value = Representation::from_reference(
            address.to_le_bytes(),
            ReferenceInterpretation::Procedure(reference),
        );
        machine
            .memory
            .retained_domain()
            .write_reference(&storage, &value)
            .unwrap();
        let reset = publish_value_as(
            &mut machine,
            &mut store.borrow_mut(),
            workspace,
            &value,
            jai_engine::CompilerDataSegmentIndex::Writable,
        );
        machine.memory.write(reset.address(), &[0; 8]).unwrap();
        drop(value);
        drop(inputs);
        drop(machine);
        assert!(memory_owner.upgrade().is_none());
        assert!(
            store
                .borrow()
                .global_data(store.borrow().compiler_global_data(workspace).unwrap()[0].handle)
                .is_err()
        );
    });
}

#[test]
fn prepared_native_heap_edge_selects_a_file_definition_not_working_bytes() {
    let mut machine = Machine::new().unwrap();
    let mut fixture = Fixture::new();
    let byte = fixture.primitive(PrimitiveType::U8);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let outer = fixture.types.intern(Type::Pointer {
        pointee: pointer,
        typed: true,
    });
    let global = GlobalKey::new(jai_base::UnitId(1024), GlobalDeclarationId(11));
    let symbol = "file_leaf";
    let bodies = Bodies::default();
    bodies.globals.borrow_mut().insert(global.clone(), Global {
        ty: byte,
        symbol: Some(symbol.into()),
        initialization: super::super::GlobalInitialization::Ready(None),
    });
    let image = fixture.image();
    let inputs = bodies.execution_inputs(&image);
    let at = machine
        .global_address(&mut Registers::default(), &image, &inputs, global, None)
        .unwrap();
    machine.memory.write(at, &[7]).unwrap();
    let leaf = machine.memory.storage_reference(at).unwrap();
    let node = machine.memory.allocate(8, 8).unwrap();
    let storage = machine.memory.storage_reference(node.address()).unwrap();
    machine
        .memory
        .retained_domain()
        .write_reference(&storage, &leaf.pointer_representation())
        .unwrap();
    let argument = super::super::ExecutionArgument::encoded(node.into_representation(), &machine);
    let build =
        || crate::DataImageBuilder::new(&fixture.types, &fixture.aggregates, fixture.target);
    let detached = || {
        let mut builder = build();
        builder
            .add_argument_root("original", outer, argument.clone())
            .unwrap();
        builder
    };
    let edges = detached().discover_native_dependencies().unwrap();
    let [edge] = edges.as_slice() else {
        panic!("heap edge must reach just the file definition")
    };
    assert_ne!(edge.allocation, "original");
    assert_eq!(
        edge.relocation.target,
        jai_semantic_model::DataImageRelocationTarget::Allocation(symbol.into())
    );
    assert!(
        matches!(detached().build_native(),Err(crate::DataImageError::InvalidValue{message,..}) if message.contains("static data has no exact binding"))
    );
    let mut prepared = crate::machine::PreparedRetainedStorageFreeze::for_native_output();
    prepared
        .include_roots(vec![argument.capture_storage().unwrap().into()])
        .unwrap();
    assert_eq!(prepared.take_native_static_edges(), [symbol]);
    assert!(prepared.take_native_static_edges().is_empty());
    assert!(
        prepared
            .take_native_callable_occurrences()
            .unwrap()
            .is_empty()
    );
    machine.memory.write(at, &[9]).unwrap();
    let mut builder = build();
    builder
        .add_root(symbol, byte, crate::Value::Integer(41.into()))
        .unwrap();
    let data = builder
        .with_prepared_argument_roots(prepared, vec![("original".into(), outer, 8)])
        .unwrap()
        .build_native()
        .unwrap();
    let image = data.image().unwrap();
    assert_eq!(image.allocations.len(), 3);
    let leaf = image.roots.iter().find(|r| r.symbol == symbol).unwrap();
    assert_eq!(image.bytes[leaf.offset as usize], 41);
    let original = image.roots.iter().find(|r| r.symbol == "original").unwrap();
    let heap = image
        .relocations
        .iter()
        .find(|edge| edge.offset == original.offset)
        .unwrap();
    let jai_semantic_model::DataImageRelocationTarget::Allocation(heap) = &heap.target else {
        panic!("expected a heap pointer")
    };
    let heap = image
        .allocations
        .iter()
        .find(|a| a.symbol == *heap)
        .unwrap();
    assert!(
        image
            .relocations
            .iter()
            .any(|edge| edge.offset == heap.offset
                && edge.target
                    == jai_semantic_model::DataImageRelocationTarget::Allocation(symbol.into()))
    );
}

#[test]
fn zero_fill_admits_only_known_zero_lanes_without_relocating_the_initializer() {
    use jai_engine::{CompilerDataSegmentIndex as I, WorkspaceError};
    let mut machine = Machine::new().unwrap();
    let mut store = jai_engine::WorkspaceStore::new();
    let workspace = store.create("zero-fill-input").unwrap();
    let previous = publish(&mut machine, &mut store, workspace, &[53]);
    let symbolic =
        Representation::from_reference([0; 8], ReferenceInterpretation::Storage(previous.clone()));
    let whole = Representation::uninitialized(16).unwrap();
    let mut partial = whole.project(0..16).unwrap();
    drop(partial.replace(3..11, &symbolic, 0..8).unwrap());
    assert!(
        CompilerDataDraft::new(&machine.memory, &partial.project(2..7).unwrap(), None).is_err()
    );
    for value in [
        Representation::initialized(&[0, 1]).unwrap(),
        symbolic,
        partial.project(6..8).unwrap(),
    ] {
        let draft = CompilerDataDraft::new(&machine.memory, &value, None).unwrap();
        let provider = crate::machine::CompilerBacking::provider(&draft.backing(&machine));
        let mut operation = store
            .prepare_global_data_operation(
                workspace,
                jai_engine::GlobalDataBacking::Addressable(provider.clone()),
                I::Bss,
                None,
            )
            .unwrap();
        for _ in 0..2 {
            assert!(matches!(
                store.commit_operation(&mut operation),
                Err(WorkspaceError::DataPlacement(_))
            ));
        }
        assert!(
            crate::machine::CompilerBacking::from_provider(&provider)
                .unwrap()
                .compiler_authority()
                .unwrap()
                .is_none()
        );
        drop(draft);
        assert_eq!(store.compiler_global_data(workspace).unwrap().len(), 1);
        assert_eq!(
            previous
                .read_value(machine.memory.domain(), 1)
                .unwrap()
                .initialized_bytes(0..1)
                .unwrap(),
            &[53]
        );
    }
    let mut selected = whole;
    drop(
        selected
            .replace(4..12, &Representation::initialized(&[0; 8]).unwrap(), 0..8)
            .unwrap(),
    );
    for view in [
        selected.project(4..12).unwrap(),
        selected.project(1..1).unwrap(),
    ] {
        publish_value_as(&mut machine, &mut store, workspace, &view, I::Bss);
    }
    assert_eq!(store.compiler_global_data(workspace).unwrap().len(), 3);
}

#[test]
fn symbolic_descriptor_projection_retains_issued_backing_but_content_is_readable() {
    let mut machine = Machine::new().unwrap();
    let mut store = jai_engine::WorkspaceStore::new();
    let workspace = store.create("symbolic-constant").unwrap();
    let registered = publish(&mut machine, &mut store, workspace, b"abc");
    let mut fixture = Fixture::new();
    let byte = fixture.primitive(PrimitiveType::U8);
    let text = fixture.primitive(PrimitiveType::String);
    let array = fixture.types.intern(Type::ArrayView { element: byte });
    let growable = fixture.types.intern(Type::ResizableArray { element: byte });
    let nested = fixture.types.intern(Type::FixedArray {
        element: text,
        length: 1,
    });
    let image = fixture.image();
    let mut constants = ConstantInterner::new();
    let descriptor = |machine: &mut Machine,
                      ty,
                      count: u64,
                      origin: &Representation<ReferenceInterpretation>| {
        let size = machine.size_of(&image, ty).unwrap() as usize;
        let (data, len) = machine.descriptor_fields(&image, ty).unwrap();
        let mut value = Representation::zeroed(size).unwrap();
        drop(value.replace(data..data + 8, origin, 0..8).unwrap());
        drop(
            value
                .write_initialized(len..len + 8, &count.to_le_bytes())
                .unwrap(),
        );
        value
    };
    let p = registered.offset_bytes(1).unwrap().pointer_representation();
    for (ty, count) in [(array, 0), (array, 2), (growable, 0), (text, 2)] {
        let value = descriptor(&mut machine, ty, count, &p);
        assert_eq!(
            machine
                .constant_representation(&image, ty, &value, &mut constants)
                .unwrap(),
            None
        );
    }
    let value = descriptor(&mut machine, text, 2, &p);
    assert_eq!(
        machine
            .constant_representation(&image, nested, &value, &mut constants)
            .unwrap(),
        None
    );
    assert_eq!(
        machine
            .read_text_representation(&image, text, &value)
            .unwrap(),
        b"bc"
    );
    let mut function = FunctionBuilder::new(SignatureId(1), signature(vec![text], vec![text]));
    let entry = function.create_block();
    let param = function
        .add_block_parameter(entry, text, jai_jir::ValueClass::Runtime)
        .unwrap();
    function
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![param],
            },
            None,
        )
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), function.finish().unwrap());
    let crate::machine::Outcome::Returned(returned) = machine
        .run(
            bodies.execution_inputs(&image),
            &key(1),
            &[crate::machine::ExecutionArgument::encoded(value, &machine)],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap()
    else {
        panic!("expected a physical string return")
    };
    let projection = Arc::new(returned).projection(0).unwrap();
    assert_eq!(
        machine
            .constant_projection(&projection, &mut constants)
            .unwrap(),
        None
    );
    assert_eq!(machine.string_projection_bytes(&projection).unwrap(), b"bc");
    assert_eq!(
        projection.static_data_target_at(8).unwrap(),
        Some((
            registered
                .static_symbol(machine.memory.domain())
                .unwrap()
                .unwrap(),
            1
        ))
    );
    let private = machine.memory.allocate(3, 1).unwrap();
    let private = machine.memory.storage_reference(private.address()).unwrap();
    machine
        .memory
        .domain()
        .write_reference(&private, &Representation::initialized(b"abc").unwrap())
        .unwrap();
    let value = descriptor(
        &mut machine,
        text,
        2,
        &private.offset_bytes(1).unwrap().pointer_representation(),
    );
    assert_eq!(
        machine
            .constant_representation(&image, text, &value, &mut constants)
            .unwrap(),
        Some(ConstantValue::String(b"bc".to_vec()))
    );
    let null = descriptor(
        &mut machine,
        array,
        0,
        &Representation::initialized(&[0; 8]).unwrap(),
    );
    let Some(ConstantValue::ArrayDescriptor { data, .. }) = machine
        .constant_representation(&image, array, &null, &mut constants)
        .unwrap()
    else {
        panic!("null view remains a constant")
    };
    assert_eq!(constants.get(data), Some(&ConstantValue::Null));
    let raw = Representation::initialized(&registered.address().to_le_bytes()).unwrap();
    let unissued = descriptor(&mut machine, text, 2, &raw);
    assert_eq!(
        machine
            .constant_representation(&image, text, &unissued, &mut constants)
            .unwrap(),
        None,
        "address coincidence does not supply a foldable backing"
    );
    let mut split = p.project(0..8).unwrap();
    drop(
        split
            .write_initialized(0..2, p.initialized_bytes(0..2).unwrap())
            .unwrap(),
    );
    let partial = descriptor(&mut machine, text, 2, &split);
    assert!(
        machine
            .constant_representation(&image, text, &partial, &mut constants)
            .is_err()
    );
    assert!(
        machine
            .read_text_representation(&image, text, &partial)
            .is_err()
    );
    let empty = descriptor(&mut machine, text, 0, &p);
    store.destroy(workspace).unwrap();
    assert!(
        machine
            .constant_representation(&image, text, &empty, &mut constants)
            .is_err()
    );
    assert!(
        machine
            .read_text_representation(&image, text, &empty)
            .is_err()
    );
}

#[test]
fn any_projection_does_not_replace_a_named_interior_payload_with_boxed_bytes() {
    let mut machine = Machine::new().unwrap();
    let mut fixture = Fixture::new();
    let byte = fixture.primitive(PrimitiveType::U8);
    let any = fixture.primitive(PrimitiveType::Any);
    let target = fixture.target;
    let mut infos = TypeInfoStore::new();
    infos
        .type_info(&mut fixture.stores.construction(), byte, &target)
        .unwrap();
    let mut image = fixture.image();
    image.type_infos = Some(&infos);
    let program = Records(RefCell::new(vec![record_image(&infos, byte, 1, None)]));
    let witness = machine
        .type_info_placement(&image, &program, byte)
        .unwrap()
        .representation(crate::machine::ReflectionReferenceKind::TypeInfo)
        .unwrap();
    let allocation = machine.memory.allocate(3, 1).unwrap();
    let storage = machine
        .memory
        .storage_reference(allocation.address())
        .unwrap();
    machine
        .memory
        .domain()
        .write_reference(&storage, &Representation::initialized(&[1, 73, 3]).unwrap())
        .unwrap();
    let mut holder = Representation::initialized(&[0; 16]).unwrap();
    drop(holder.replace(0..8, &witness, 0..8).unwrap());
    drop(
        holder
            .replace(
                8..16,
                &storage.offset_bytes(1).unwrap().pointer_representation(),
                0..8,
            )
            .unwrap(),
    );
    let mut constants = ConstantInterner::new();
    let Some(ConstantValue::Any { witness, payload }) = machine
        .constant_representation(&image, any, &holder, &mut constants)
        .unwrap()
    else {
        panic!("ordinary private box remains foldable")
    };
    assert_eq!(witness, byte);
    assert_eq!(
        constants.get(payload),
        Some(&ConstantValue::Integer(73.into()))
    );
    machine
        .memory
        .bind_global_symbol(&allocation.reference, "declared_payload", None)
        .unwrap();
    assert_eq!(
        machine
            .constant_representation(&image, any, &holder, &mut constants)
            .unwrap(),
        None
    );
    assert_eq!(
        machine
            .pointer_payload(&holder, 8, 0, 1)
            .unwrap()
            .initialized_bytes(0..1)
            .unwrap(),
        &[73]
    );
}

#[test]
fn yielded_global_publication_returns_the_bound_allocation_not_the_source_view() {
    check_global_publication(Representation::initialized(b"abc").unwrap(), b"abc");
}

#[test]
fn mixed_global_data_is_readable_but_not_proven_zero_fill() {
    let mut payload = Representation::initialized(&[0; 3]).unwrap();
    let copied = Representation::foreign_opaque(&[std::mem::MaybeUninit::new(0)]).unwrap();
    drop(payload.replace(1..2, &copied, 0..1).unwrap());
    check_global_publication(payload, &[0; 3]);
}

fn check_global_publication(payload: Representation<ReferenceInterpretation>, expected: &[u8; 3]) {
    use crate::machine::{
        CleanWorkspaceReply as Reply, WorkspaceOperation as Op, WorkspaceStepOutcome as Step,
    };
    let mut machine = Machine::new().unwrap();
    let mut fixture = Fixture::new();
    let byte = fixture.primitive(PrimitiveType::U8);
    let word = fixture.primitive(PrimitiveType::U16);
    let segment_type = fixture.types.intern(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let view = fixture.types.intern(Type::ArrayView { element: byte });
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(vec![view], vec![view]));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let bytes = builder
        .add_block_parameter(entry, view, jai_jir::ValueClass::Runtime)
        .unwrap();
    let flags = fixture.integer(jai_engine::CompilerDataSegmentIndex::ReadOnly.abi_value());
    let flags = builder.append_constant(entry, word, flags, None).unwrap();
    let null = fixture.constants.intern(ConstantValue::Null);
    let segment = builder
        .append_constant(entry, segment_type, null, None)
        .unwrap();
    let published = builder
        .append_compile_time_value(
            entry,
            view,
            jai_jir::CompileTimeOp::CompilerAddGlobalData {
                bytes,
                flags,
                segment,
            },
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![published],
            },
            None,
        )
        .unwrap();
    let mut bodies = Bodies::default();
    let store = bodies.workspaces.clone();
    let workspace = store.borrow_mut().create("published global").unwrap();
    bodies.workspace = Some(workspace);
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let image = fixture.image();
    let inputs = bodies.execution_inputs(&image);
    let source = machine.memory.allocate(3, 8).unwrap();
    machine
        .memory
        .domain()
        .write_reference(&source.reference, &payload)
        .unwrap();
    let (ptr, count) = machine.descriptor_fields(&image, view).unwrap();
    let mut descriptor = Representation::initialized(&[0; 16]).unwrap();
    drop(
        descriptor
            .replace(
                ptr..ptr + 8,
                &source.reference.pointer_representation(),
                0..8,
            )
            .unwrap(),
    );
    drop(
        descriptor
            .write_initialized(count..count + 8, &3_i64.to_le_bytes())
            .unwrap(),
    );
    let arg = crate::machine::ExecutionArgument::encoded(descriptor, &machine);
    let Step::Workspace(first) = machine
        .run_yielding_workspace(
            inputs,
            &key(1),
            &[arg],
            None,
            jai_engine::RuntimeCheckMode::FATAL,
        )
        .unwrap()
    else {
        panic!("expected custody")
    };
    let Op::RetainCompilerDataBacking {
        handle: issued,
        backing,
    } = first.operation
    else {
        panic!("expected draft")
    };
    let Step::Workspace(second) = machine
        .resume_workspace(first.continuation, Reply::Unit, None)
        .unwrap()
    else {
        panic!("expected publication")
    };
    let Op::AddGlobalData {
        flags,
        backing: handle,
        segment: None,
    } = second.operation
    else {
        panic!("expected global")
    };
    assert_eq!(handle, issued);
    let provider = super::super::CompilerBacking::provider(&backing);
    // Even when the bits are all zero, a byte-buffer promise at publication
    // is not independent proof that the initializer is a known zero value.
    let mut bss = store
        .borrow()
        .prepare_global_data_operation(
            workspace,
            jai_engine::GlobalDataBacking::Addressable(provider.clone()),
            jai_engine::CompilerDataSegmentIndex::Bss,
            None,
        )
        .unwrap();
    assert!(matches!(
        store.borrow_mut().commit_operation(&mut bss),
        Err(jai_engine::WorkspaceError::DataPlacement(_))
    ));
    let mut op = store
        .borrow()
        .prepare_global_data_operation(
            workspace,
            jai_engine::GlobalDataBacking::Addressable(provider.clone()),
            flags,
            None,
        )
        .unwrap();
    let mut store = store.borrow_mut();
    let jai_engine::CompilerOperationOutcome::Reply(committed) =
        store.commit_operation(&mut op).unwrap()
    else {
        panic!("publication stalled")
    };
    let (reply, _) = committed.into_parts_for(&store).unwrap();
    let jai_engine::CompilerOperationReply::GlobalData {
        handle: id,
        byte_count,
        ..
    } = reply
    else {
        panic!("expected published global")
    };
    drop(store);
    let handle = crate::machine::WorkspaceGlobalData {
        workspace_slot: id.workspace.slot,
        workspace_generation: id.workspace.generation,
        slot: id.slot,
    };
    let token = backing.token().unwrap();
    let executing = bodies.workspace_identity();
    assert!(
        token
            .authenticate(
                machine.memory.domain(),
                executing,
                jai_engine::CompilerDataIdentity::Global(id),
                Some(4)
            )
            .is_err()
    );
    assert!(
        token
            .authenticate(
                machine.memory.domain(),
                None,
                jai_engine::CompilerDataIdentity::Global(id),
                Some(3)
            )
            .is_err()
    );
    let addr = token.storage().address();
    let Step::Vm(crate::machine::Outcome::Returned(result)) = machine
        .resume_workspace(
            second.continuation,
            Reply::GlobalData {
                handle,
                byte_count,
                token,
            },
            None,
        )
        .unwrap()
    else {
        panic!("expected returned descriptor")
    };
    let result = result.bytes(0).unwrap();
    assert_eq!(result[ptr..ptr + 8], addr.to_le_bytes());
    assert_ne!(addr, source.address());
    assert_eq!(result[count..count + 8], 3_i64.to_le_bytes());
    assert_eq!(provider.read_bytes().unwrap(), expected);
}
