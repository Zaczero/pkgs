use jai_base::HashMap;
use jai_semantic_model::{CallingConvention, DataImageRelocation, DataImageRelocationTarget};

use super::*;
use crate::machine::{
    ActivationIdentity, ExecutableInputProduct, ExecutionArgument, ExecutionInputs,
    ExecutionServiceOwner, Outcome, ReferenceInterpretation, TypeInfoImage, local, memory,
};

fn callable_images(
    convention: CallingConvention,
) -> (
    [Arc<ExecutableInputProduct>; 2],
    DataImage,
    ExecutableBodyKey,
) {
    callable_images_for(convention, None)
}

mod shared_backing;

fn callable_images_for(
    convention: CallingConvention,
    declaration: Option<jai_semantic_model::ExecutableProviderDeclaration>,
) -> (
    [Arc<ExecutableInputProduct>; 2],
    DataImage,
    ExecutableBodyKey,
) {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let procedure = fixture.types.intern(Type::Procedure {
        parameters: Vec::new(),
        returns: vec![s64],
        return_names: Vec::new(),
        directives: Default::default(),
        must_returns: Vec::new(),
        generic_parameters: Vec::new(),
        calling_convention: convention,
        context: false,
        variadic_parameter: None,
        specialization_key: Vec::new(),
    });
    let universe = fixture.stores.universe_id();
    let body_key = |slot| {
        ExecutableBodyKey::from(jai_jir::ExecutableBodyIdentity {
            universe,
            ..key(slot).identity().clone()
        })
    };
    let callback = body_key(245);
    let (callback, extra_roots) = if let Some(provider) = declaration {
        let origin = jai_jir::ExecutableBodyOrigin::Declaration {
            provider,
            body_slot: provider.declaration_slot,
            body_fingerprint: provider.declaration_fingerprint,
        };
        let pointer = fixture.types.intern(Type::Pointer {
            pointee: procedure,
            typed: true,
        });
        (
            ExecutableBodyKey::from(jai_jir::ExecutableBodyIdentity {
                origin,
                ..callback.identity().clone()
            }),
            jai_jir::FrozenSemanticRoots::from_type_ids([pointer]),
        )
    } else {
        (callback, jai_jir::FrozenSemanticRoots::default())
    };
    let sibling = body_key(247);
    let echo = body_key(249);
    let mut echo_builder =
        FunctionBuilder::new(SignatureId(4), signature(vec![procedure], vec![procedure]));
    echo_builder.set_runtime(false);
    let block = echo_builder.create_block();
    let parameter = echo_builder
        .add_block_parameter(block, procedure, jai_jir::ValueClass::Runtime)
        .unwrap();
    echo_builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![parameter],
            },
            None,
        )
        .unwrap();
    let echo_body = echo_builder.finish().unwrap();
    let late_failure = body_key(248);
    let invoke = body_key(246);
    let callback_signature = ExecutableSignature {
        calling_convention: match convention {
            CallingConvention::Jai => jai_semantic_model::ExecutableCallingConvention::Jai,
            CallingConvention::C => jai_semantic_model::ExecutableCallingConvention::C,
        },
        ..signature(Vec::new(), vec![s64])
    };
    let mut builder = FunctionBuilder::new(SignatureId(2), signature(vec![procedure], vec![s64]));
    builder.set_runtime(false);
    builder.register_signature(SignatureId(1), callback_signature.clone());
    let block = builder.create_block();
    let parameter = builder
        .add_block_parameter(block, procedure, jai_jir::ValueClass::Runtime)
        .unwrap();
    let results = builder
        .append_call(
            block,
            Callee::Indirect {
                value: parameter,
                signature: SignatureId(1),
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    builder
        .set_terminator(block, Terminator::Return { values: results }, None)
        .unwrap();
    let caller = builder.finish().unwrap();
    let constants = [fixture.integer(31), fixture.integer(79)];
    let mut variadic_signature = callback_signature.clone();
    variadic_signature.variadic = true;
    let mut variadic_builder = FunctionBuilder::new(SignatureId(3), variadic_signature);
    variadic_builder.set_runtime(false);
    let variadic_block = variadic_builder.create_block();
    let variadic_result = variadic_builder
        .append_constant(variadic_block, s64, constants[0], None)
        .unwrap();
    variadic_builder
        .set_terminator(
            variadic_block,
            Terminator::Return {
                values: vec![variadic_result],
            },
            None,
        )
        .unwrap();
    let variadic_body = variadic_builder.finish().unwrap();
    let stores = fixture.stores.finish();
    let programs = constants.map(|constant| {
        let mut builder = FunctionBuilder::new(SignatureId(1), callback_signature.clone());
        builder.set_runtime(false);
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
        let callback_body = builder.finish().unwrap();
        let graph = jai_jir::ExecutableGraph::new(
            BTreeMap::from([
                (callback.clone(), callback_body.clone()),
                (sibling.clone(), callback_body),
                (late_failure.clone(), variadic_body.clone()),
                (invoke.clone(), caller.clone()),
                (echo.clone(), echo_body.clone()),
            ]),
            BTreeMap::new(),
            BTreeMap::new(),
            std::collections::BTreeSet::from([
                invoke.clone(),
                callback.clone(),
                sibling.clone(),
                late_failure.clone(),
                echo.clone(),
            ]),
        )
        .unwrap();
        let target = TargetSpec::linux_x86_64();
        let image = jai_jir::FrozenSemanticImage::from_functions_with_roots(
            stores.clone(),
            target,
            jai_semantic_model::MetadataOwnerId(1),
            std::iter::empty(),
            std::iter::empty(),
            extra_roots.clone(),
            graph.functions().map(|(_, body)| body),
        )
        .unwrap();
        let program = Arc::new(
            jai_jir::CertifiedJirProgram::seal(
                graph,
                image,
                jai_jir::JirRootKind::Program {
                    entry: invoke.clone(),
                },
                jai_jir::JirCertificationIdentity {
                    universe: invoke.universe,
                    target,
                    execution_owner: jai_semantic_model::MetadataOwnerId(1),
                },
                jai_jir::JirCapabilitySet::compile_time_vm(),
                None,
            )
            .unwrap(),
        );
        Arc::new(ExecutableInputProduct::new(
            program,
            None,
            target,
            Some(jai_base::SourceOwnerIdentity::Instance(jai_base::UnitId(
                91,
            ))),
            invoke.clone(),
            None,
        ))
    });
    let image = DataImage {
        bytes: vec![0; 8],
        roots: vec![DataImageRoot {
            one_past: false,
            symbol: "stored-callback".into(),
            ty: procedure,
            offset: 0,
        }],
        allocations: vec![DataImageAllocation {
            carrier: None,
            symbol: "stored-callback".into(),
            offset: 0,
            size: 8,
            align: 8,
            origin: jai_semantic_model::DataImageAllocationOrigin::ImageOwned,
        }],
        relocations: vec![DataImageRelocation {
            offset: 0,
            target: DataImageRelocationTarget::Function("callback".into()),
            addend: 0,
            callable: callback.callable_identity(),
            callable_signature: Some(procedure),
        }],
    };
    assert!(image.relocations[0].callable.is_some());
    (programs, image, invoke)
}

#[test]
fn produced_callable_prepares_its_registered_value_and_retains_the_original_body() {
    let ([original, later], image, invoke) = callable_images(CallingConvention::Jai);
    let ty = image.roots[0].ty;
    let callable = image.relocations[0].callable.clone().unwrap();
    let body = original.callable(&callable).unwrap().clone();
    let frozen = Arc::new(original.image().semantic.unwrap().clone());
    let mut machine = Machine::new().unwrap();
    let function = machine.register_executable(Arc::new(original.for_body(&body)));
    assert!(
        machine.procedures().callbacks.value(function).is_none(),
        "registration alone has not materialized this procedure value"
    );
    let mut source = frozen.semantic_stores_builder();
    let mut wrong = source.types.get(ty).unwrap().clone();
    let Type::Procedure { returns, .. } = &mut wrong else {
        unreachable!()
    };
    returns.clear(); // () -> void is not the selected () -> s64.
    let wrong = source.types.intern(wrong);
    let source = source.finish();
    let wrong_image = jai_jir::FrozenSemanticImage::from_image_records_with_roots(
        &source.image_records(),
        *frozen.target(),
        jai_semantic_model::MetadataOwnerId(1),
        [],
        [],
        jai_jir::FrozenSemanticRoots::from_type_ids([wrong]),
        std::iter::empty::<&Function>(),
    )
    .unwrap();
    let mut wrong_signature = crate::machine::ProducedValuePlacement::new(
        Arc::new(wrong_image),
        wrong,
        crate::machine::ProducedValueInput::Value(crate::Value::FunctionRef {
            symbol: "callback".into(),
            callable: Box::new(callable.clone()),
            signature: Some(wrong),
        }),
    )
    .unwrap();
    assert!(
        matches!(wrong_signature.advance(&mut machine),Err(crate::machine::ProducedValueError::Storage(fault)) if fault.message.contains("another executable signature"))
    );
    assert!(machine.procedures().callbacks.value(function).is_none());
    let mut placement = crate::machine::ProducedValuePlacement::new(
        frozen,
        ty,
        crate::machine::ProducedValueInput::Value(crate::Value::FunctionRef {
            symbol: "callback".into(),
            callable: Box::new(callable),
            signature: Some(ty),
        }),
    )
    .unwrap();
    let read = placement.advance(&mut machine).unwrap();
    let address = machine
        .procedures()
        .callbacks
        .value(function)
        .unwrap()
        .address();
    assert_ne!(address, 0);
    assert_eq!(
        read.representation().initialized_bytes(0..8).unwrap(),
        address.to_le_bytes(),
    );
    assert!(matches!(
        &read.representation().snapshot().unwrap().references()[0].interpretation,
        ReferenceInterpretation::Procedure(reference)
            if reference.product().incarnation() == original.incarnation(),
    ));
    // File initializer access uses the receiving Program's exact certified
    // target. Ordinary argument transport below still retains its own grant.
    let file = crate::machine::MachineValue::from_file_initializer(read.clone()).unwrap();
    let foreign = later.as_ref();
    let global = GlobalKey::new(jai_base::UnitId(91), GlobalDeclarationId(12));
    assert!(
        file.authorize_file_read(&machine, foreign, ty, &global)
            .is_err()
    );
    file.authorize_file_read(&machine, original.as_ref(), ty, &global)
        .unwrap();
    assert!(
        file.authorize_file_read(&machine, foreign, ty, &global)
            .is_err()
    );
    file.authorize_file_read(&machine, original.as_ref(), ty, &global)
        .unwrap();
    // A caller which only loads a File may acquire this receipt at binding,
    // not by reading the same body key/signature out of the Machine. Compare
    // both orders on this same machine and retain the original value below.
    let bound_reader = |slot| {
        super::file_inputs::reader(
            Fixture {
                stores: original.image().semantic.unwrap().semantic_stores_builder(),
                target: *original.target(),
            },
            slot,
            ty,
        )
    };
    let other = GlobalKey::new(jai_base::UnitId(91), GlobalDeclarationId(13));
    let receiver = bound_reader(global.clone());
    let outsider = bound_reader(other.clone());
    let bind = |program: &Arc<jai_jir::CertifiedJirProgram>| {
        let mut binding = crate::machine::FileInputBinding::new(program);
        binding
            .advance(|key| {
                Ok::<_, ()>(Global {
                    ty,
                    symbol: Some("read_file".into()),
                    initialization: if key == &global {
                        crate::machine::GlobalInitialization::Retained(file.clone())
                    } else {
                        assert_eq!(key, &other);
                        crate::machine::GlobalInitialization::Ready(None)
                    },
                })
            })
            .unwrap();
        binding.finish().unwrap()
    };
    for first in [true, false] {
        for allowed in [first, !first] {
            let program = if allowed { &receiver } else { &outsider };
            let binding = bind(program);
            let placed = file.placed_file().unwrap();
            assert_eq!(binding.admits(program, &global, placed), allowed);
            assert!(!binding.admits(if allowed { &outsider } else { &receiver }, &global, placed));
        }
    }
    let repeated = placement.advance(&mut machine).unwrap();
    assert_eq!(
        repeated.representation().initialized_bytes(0..8).unwrap(),
        address.to_le_bytes(),
    );
    drop(original);
    drop(placement);
    let argument = ExecutionArgument::returned(crate::machine::MachineValue::from_projection(read));
    let inputs: Rc<dyn ExecutionInputs> = Rc::new(later.as_ref().clone());
    let Outcome::Returned(returned) = machine
        .run(
            inputs,
            &invoke,
            &[argument],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap()
    else {
        panic!("the retained produced callable must return");
    };
    assert_eq!(
        i64::from_le_bytes(returned.bytes(0).unwrap().try_into().unwrap()),
        31,
        "a later provider of the same semantic callable cannot replace its original body",
    );
}

fn reflected_image(
    original: &ExecutableInputProduct,
    image: DataImage,
    primitive: PrimitiveType,
) -> crate::machine::TypeInfoImage {
    let frozen = original.image();
    let mut stores = frozen.semantic.unwrap().source_stores().builder();
    let mut infos = TypeInfoStore::new();
    let ty = stores.types.intern(Type::Primitive(primitive));
    let id = infos
        .type_info(&mut stores.construction(), ty, frozen.target)
        .unwrap();
    let symbol = image.roots[0].symbol.clone();
    crate::machine::TypeInfoImage {
        image,
        described: vec![(symbol, crate::machine::ReflectionRecord {
            is_canonical: infos.get(id).unwrap().is_canonical,
            source: infos.get(id).unwrap().source,
            handle: crate::TypeInfoHandle::local(&infos, id),
        })],
    }
}

#[test]
fn repeated_reflection_placement_keeps_the_original_unavailable_cell() {
    let ([original, _], image, _) = callable_images(CallingConvention::Jai);
    let records = reflected_image(&original, image, PrimitiveType::U32);
    let mut machine = Machine::new().unwrap();
    let first = machine
        .load_bound_type_info_image(&records, &jai_base::HashMap::default(), false, None)
        .unwrap();
    let cells = machine.procedures().functions.len();
    let second = machine
        .load_bound_type_info_image(&records, &jai_base::HashMap::default(), false, None)
        .unwrap();
    assert_eq!(
        second["stored-callback"].address(),
        first["stored-callback"].address()
    );
    assert_eq!(
        machine.procedures().functions.len(),
        cells,
        "reusing reflection storage must not retain another procedure cell"
    );
}

#[test]
fn reflected_function_relocations_require_the_descriptor_source_universe() {
    let ([original, _], image, _) = callable_images(CallingConvention::Jai);
    let ([foreign, _], foreign_image, _) = callable_images(CallingConvention::Jai);
    assert_eq!(
        image.relocations[0].callable,
        foreign_image.relocations[0].callable
    );
    assert_ne!(original.body().universe, foreign.body().universe);
    let records = reflected_image(&original, image, PrimitiveType::U32);
    let mut machine = Machine::new().unwrap();
    let admitted = machine
        .load_bound_type_info_image(
            &records,
            &HashMap::default(),
            false,
            Some(original.as_ref()),
        )
        .unwrap();
    let value = machine
        .memory
        .domain()
        .read_reference(&admitted["stored-callback"].storage, 8)
        .unwrap();
    let snapshot = value.snapshot().unwrap();
    assert!(matches!(
        &snapshot.references()[0].interpretation,
        ReferenceInterpretation::Procedure(reference)
            if reference.product().incarnation() == original.incarnation()
    ));
    let mut foreign_machine = Machine::new().unwrap();
    let unavailable = foreign_machine
        .load_bound_type_info_image(&records, &HashMap::default(), false, Some(foreign.as_ref()))
        .unwrap();
    let value = foreign_machine
        .memory
        .domain()
        .read_reference(&unavailable["stored-callback"].storage, 8)
        .unwrap();
    assert!(matches!(
        &value.snapshot().unwrap().references()[0].interpretation,
        ReferenceInterpretation::UnavailableProcedure(_)
    ));
}

#[test]
fn rejected_reflection_placement_does_not_publish_procedure_cells() {
    #[derive(Clone, Copy, Debug)]
    enum Refusal {
        Alignment,
        Authority,
    }

    for convention in [CallingConvention::Jai, CallingConvention::C] {
        for available in [false, true] {
            for refusal in [Refusal::Alignment, Refusal::Authority] {
                let ([original, _], image, _) = callable_images(convention);
                let mut records = reflected_image(&original, image, PrimitiveType::U32);
                let mut authorities = HashMap::default();
                match refusal {
                    Refusal::Alignment => records.image.allocations[0].align = 3,
                    Refusal::Authority => {
                        let record = &records.described[0].1;
                        let graph = record.handle.local_graph().unwrap();
                        let receipt = jai_semantic_model::TypeInfoRead::semantic_receipt(
                            graph,
                            record.handle.id(),
                            &record.source.target,
                        )
                        .unwrap()
                        .clone();
                        authorities.insert(
                            "unplaced-authority".into(),
                            memory::TypeValueAuthority::Static {
                                record: record.handle.clone(),
                                source: record.source,
                                receipt,
                            },
                        );
                    },
                }
                let mut machine = Machine::new().unwrap();
                let before = {
                    let procedures = machine.procedures();
                    (
                        procedures.functions.len(),
                        procedures.input_ids.len(),
                        procedures.value_ids.len(),
                        procedures.names.len(),
                    )
                };
                let program: Option<&dyn Program> = if available {
                    Some(original.as_ref())
                } else {
                    None
                };
                for _ in 0..3 {
                    assert!(
                        machine
                            .load_bound_type_info_image(&records, &authorities, false, program)
                            .is_err(),
                        "the placement must reject {refusal:?}, available={available}"
                    );
                    let procedures = machine.procedures();
                    assert_eq!(
                        (
                            procedures.functions.len(),
                            procedures.input_ids.len(),
                            procedures.value_ids.len(),
                            procedures.names.len()
                        ),
                        before,
                        "rejected {refusal:?} placement retained procedure registrations, available={available}"
                    );
                    drop(procedures);
                    assert!(machine.metadata().type_infos.is_empty());
                    assert!(machine.metadata().symbols.is_empty());
                }
                records.image.allocations[0].align = 8;
                authorities.clear();
                let placed = machine
                    .load_bound_type_info_image(&records, &authorities, false, program)
                    .unwrap();
                assert_eq!(machine.procedures().functions.len(), before.0 + 1);
                let value = machine
                    .memory
                    .domain()
                    .read_reference(&placed["stored-callback"].storage, 8)
                    .unwrap();
                let snapshot = value.snapshot().unwrap();
                assert!(if available {
                    matches!(
                        &snapshot.references()[0].interpretation,
                        ReferenceInterpretation::Procedure(_)
                    )
                } else {
                    matches!(
                        &snapshot.references()[0].interpretation,
                        ReferenceInterpretation::UnavailableProcedure(_)
                    )
                });
            }
        }
    }
}

#[test]
fn partial_reflection_reuse_registers_only_new_sites_and_retains_original_products() {
    for convention in [CallingConvention::Jai, CallingConvention::C] {
        let ([original, later], image, invoke) = callable_images(convention);
        let first = reflected_image(&original, image.clone(), PrimitiveType::U32);
        let mut next_image = image.clone();
        next_image.bytes.resize(16, 0);
        next_image.roots[0].symbol = "fresh-callback".into();
        next_image.roots[0].offset = 8;
        next_image.allocations[0].symbol = "fresh-callback".into();
        next_image.allocations[0].offset = 8;
        next_image.relocations[0].offset = 8;
        next_image.relocations[0].callable =
            ExecutableBodyKey::from(jai_jir::ExecutableBodyIdentity {
                universe: original.body().universe,
                ..key(247).identity().clone()
            })
            .callable_identity();
        let next = reflected_image(&original, next_image, PrimitiveType::S64);
        let combined = TypeInfoImage {
            image: DataImage {
                bytes: vec![0; 16],
                roots: first
                    .image
                    .roots
                    .iter()
                    .chain(&next.image.roots)
                    .cloned()
                    .collect(),
                allocations: first
                    .image
                    .allocations
                    .iter()
                    .chain(&next.image.allocations)
                    .cloned()
                    .collect(),
                relocations: first
                    .image
                    .relocations
                    .iter()
                    .chain(&next.image.relocations)
                    .cloned()
                    .collect(),
            },
            described: first
                .described
                .iter()
                .chain(&next.described)
                .cloned()
                .collect(),
        };
        let mut machine = Machine::new().unwrap();
        let old = machine
            .load_bound_type_info_image(&first, &HashMap::default(), false, None)
            .unwrap();
        let old_value = machine
            .memory
            .domain()
            .read_reference(&old["stored-callback"].storage, 8)
            .unwrap();
        let old_bytes = old_value.initialized_bytes(0..8).unwrap().to_vec();
        assert_ne!(old_bytes, [0; 8]);
        let cells = machine.procedures().functions.len();
        let mut rejected = combined.clone();
        rejected.image.allocations[1].align = 3;
        let registry_before = {
            let procedures = machine.procedures();
            (
                procedures.functions.len(),
                procedures.input_ids.len(),
                procedures.value_ids.len(),
                procedures.names.len(),
            )
        };
        if convention == CallingConvention::C {
            let mut failed_extension = combined.clone();
            failed_extension.image.bytes.resize(24, 0);
            let mut late_root = failed_extension.image.roots[1].clone();
            late_root.symbol = "late-callback".into();
            late_root.offset = 16;
            failed_extension.image.roots.push(late_root);
            let mut late_allocation = failed_extension.image.allocations[1].clone();
            late_allocation.symbol = "late-callback".into();
            late_allocation.offset = 16;
            failed_extension.image.allocations.push(late_allocation);
            let mut late_relocation = failed_extension.image.relocations[1].clone();
            late_relocation.offset = 16;
            late_relocation.callable = ExecutableBodyKey::from(jai_jir::ExecutableBodyIdentity {
                universe: original.body().universe,
                ..key(248).identity().clone()
            })
            .callable_identity();
            let late_callable = late_relocation
                .callable
                .as_ref()
                .expect("the late relocation names its callable");
            let late_body = original
                .callable(late_callable)
                .expect("the certified image retains the late variadic callable");
            let late_function = Program::function(original.as_ref(), late_body).unwrap();
            assert!(
                late_function
                    .signatures
                    .get(&late_function.signature)
                    .unwrap()
                    .variadic
            );
            failed_extension.image.relocations.push(late_relocation);
            assert!(
                machine
                    .load_bound_type_info_image(
                        &failed_extension,
                        &HashMap::default(),
                        false,
                        Some(original.as_ref()),
                    )
                    .is_err(),
                "a later variadic callback must refuse extension after an earlier valid new site"
            );
            let procedures = machine.procedures();
            assert_eq!(
                (
                    procedures.functions.len(),
                    procedures.input_ids.len(),
                    procedures.value_ids.len(),
                    procedures.names.len(),
                ),
                registry_before,
                "failed callback preparation must publish none of the extension's registrations"
            );
            drop(procedures);
            assert!(!machine.metadata().symbols.contains_key("fresh-callback"));
            assert!(!machine.metadata().symbols.contains_key("late-callback"));
            assert_eq!(machine.metadata().type_infos.len(), 1);
            let retained = machine
                .memory
                .domain()
                .read_reference(&old["stored-callback"].storage, 8)
                .unwrap();
            assert_eq!(
                retained.initialized_bytes(0..8).unwrap(),
                old_bytes.as_slice()
            );
        }
        for _ in 0..2 {
            assert!(
                machine
                    .load_bound_type_info_image(
                        &rejected,
                        &HashMap::default(),
                        false,
                        Some(original.as_ref()),
                    )
                    .is_err()
            );
            let procedures = machine.procedures();
            assert_eq!(
                (
                    procedures.functions.len(),
                    procedures.input_ids.len(),
                    procedures.value_ids.len(),
                    procedures.names.len(),
                ),
                registry_before,
                "a failed extension must retain only the original registrations"
            );
            drop(procedures);
            assert!(!machine.metadata().symbols.contains_key("fresh-callback"));
            assert_eq!(machine.metadata().type_infos.len(), 1);
            let retained = machine
                .memory
                .domain()
                .read_reference(&old["stored-callback"].storage, 8)
                .unwrap();
            assert_eq!(
                retained.initialized_bytes(0..8).unwrap(),
                old_bytes.as_slice()
            );
        }
        let placed = machine
            .load_bound_type_info_image(
                &combined,
                &HashMap::default(),
                false,
                Some(original.as_ref()),
            )
            .unwrap();
        assert_eq!(
            machine.procedures().functions.len(),
            cells + 1,
            "the existing descriptor's relocation is not a new registration site"
        );
        let retained = machine
            .memory
            .domain()
            .read_reference(&placed["stored-callback"].storage, 8)
            .unwrap();
        assert_eq!(retained.initialized_bytes(0..8).unwrap(), old_bytes);
        assert!(matches!(
            &retained.snapshot().unwrap().references()[0].interpretation,
            ReferenceInterpretation::UnavailableProcedure(_)
        ));
        let fresh = machine
            .memory
            .domain()
            .read_reference(&placed["fresh-callback"].storage, 8)
            .unwrap();
        assert!(
            matches!(&fresh.snapshot().unwrap().references()[0].interpretation,
        ReferenceInterpretation::Procedure(reference)
            if reference.product().incarnation() == original.incarnation())
        );
        machine
            .load_bound_type_info_image(&combined, &HashMap::default(), false, Some(later.as_ref()))
            .unwrap();
        assert_eq!(machine.procedures().functions.len(), cells + 1);
        let inputs: Rc<dyn ExecutionInputs> = Rc::new(later.as_ref().clone());
        let argument = ExecutionArgument::encoded(fresh, &machine);
        let Outcome::Returned(returned) = machine
            .run(
                inputs,
                &invoke,
                &[argument],
                None,
                jai_engine::RuntimeCheckMode::NONFATAL,
            )
            .unwrap()
        else {
            panic!("the first admitted callback must return")
        };
        assert_eq!(
            i64::from_le_bytes(returned.bytes(0).unwrap().try_into().unwrap()),
            31
        );
    }
}

#[test]
fn worker_reflection_native_preparation_uses_its_original_execution_owner() {
    let ([unbound, _], image, _) = callable_images(CallingConvention::C);
    let owner = Arc::new(ExecutionServiceOwner::new(ActivationIdentity::fresh()));
    let original = Arc::new(ExecutableInputProduct::new(
        unbound.shared_image(),
        None,
        *unbound.image().target,
        unbound.source_owner(),
        unbound.body().clone(),
        Some(Arc::clone(&owner)),
    ));
    let records = reflected_image(&original, image, PrimitiveType::U32);
    let inputs: Rc<dyn ExecutionInputs> = Rc::new(original.as_ref().clone());
    let mut machine = Machine::new().unwrap();
    machine
        .bind_execution_services(&owner, original.as_ref())
        .unwrap();
    machine
        .procedure_address(&inputs, original.body(), "invoke")
        .unwrap();
    let execution = Rc::clone(&machine.creator_services().unwrap().execution);
    let _route = execution
        .services()
        .register(crate::ExecutionProgressOwner {
            workspace: Program::workspace_identity(original.as_ref()),
            activation: owner.identity(),
        })
        .unwrap();
    let world = Arc::clone(&machine.world);
    let policy = Arc::clone(&machine.execution_policy);
    let worker = std::thread::spawn(move || {
        let mut worker = Machine::from_world(
            Arc::clone(&world),
            Rc::new(local::Execution::new(world.memory.clone())),
            policy,
            None,
            None,
        );
        let placed = worker
            .load_bound_type_info_image(
                &records,
                &HashMap::default(),
                false,
                Some(original.as_ref()),
            )
            .unwrap();
        let value = worker
            .memory
            .domain()
            .read_reference(&placed["stored-callback"].storage, 8)
            .unwrap();
        u64::from_le_bytes(value.initialized_bytes(0..8).unwrap().try_into().unwrap())
    });
    let crate::ExecutionProgress::Query(demand) = execution.services().next().unwrap() else {
        panic!("native image preparation must be served by its original owner");
    };
    assert_eq!(demand.input().owner().unwrap(), owner.identity());
    assert!(
        demand
            .serve(|input| machine.serve_execution_query(input))
            .is_ok()
    );
    let address = worker.join().unwrap();
    // SAFETY: the original owner published the fixture's contextless C () -> s64 entry.
    let callback = unsafe { std::mem::transmute::<u64, unsafe extern "C" fn() -> i64>(address) };
    let returned = machine
        .call_native_function(None, jai_engine::RuntimeCheckMode::NONFATAL, &[], || {
            // SAFETY: the owner's retained entry has the C signature above
            // and this native call keeps its execution active.
            unsafe { callback() }
        })
        .unwrap();
    assert!(returned.trap.is_none());
    assert_eq!(returned.value, 31);
    execution.finish_callbacks();
}

#[test]
fn committed_reflection_native_entries_keep_their_original_callback_owner() {
    let ([original, later], image, _) = callable_images(CallingConvention::C);
    let records = reflected_image(&original, image, PrimitiveType::U32);
    let mut machine = Machine::new().unwrap();
    let first = machine
        .load_bound_type_info_image(
            &records,
            &HashMap::default(),
            false,
            Some(original.as_ref()),
        )
        .unwrap();
    let value = machine
        .memory
        .domain()
        .read_reference(&first["stored-callback"].storage, 8)
        .unwrap();
    let address = u64::from_le_bytes(value.initialized_bytes(0..8).unwrap().try_into().unwrap());
    assert!(
        matches!(&value.snapshot().unwrap().references()[0].interpretation,
        ReferenceInterpretation::Procedure(reference)
            if reference.product().incarnation() == original.incarnation()
                && matches!(reference.value_key(), Some(jai_semantic_model::ReferenceValueKey::NativeCallback { .. })))
    );
    let cells = machine.procedures().functions.len();
    let second = machine
        .load_bound_type_info_image(&records, &HashMap::default(), false, Some(later.as_ref()))
        .unwrap();
    assert_eq!(
        second["stored-callback"].address(),
        first["stored-callback"].address()
    );
    assert_eq!(machine.procedures().functions.len(), cells);
    // SAFETY: the retained entry is the fixture's contextless C () -> s64 procedure.
    let callback = unsafe { std::mem::transmute::<u64, unsafe extern "C" fn() -> i64>(address) };
    let returned = machine
        .call_native_function(None, jai_engine::RuntimeCheckMode::NONFATAL, &[], || {
            // SAFETY: the retained entry has the C signature above and this
            // native call keeps its execution active.
            unsafe { callback() }
        })
        .unwrap();
    assert!(returned.trap.is_none());
    assert_eq!(returned.value, 31);
}

#[test]
fn projected_callback_issuance_cannot_cross_program_or_select_a_sibling() {
    let ([a, b], image, caller) = callable_images(CallingConvention::Jai);
    let body = a
        .callable(image.relocations[0].callable.as_ref().unwrap())
        .unwrap();
    let issuer = jai_jir::CallableBodyIssuer::default();
    let program = a.certified_reference().unwrap().program().clone();
    let cert = jai_jir::CertifiedDataReference::new(Arc::clone(&program), body.clone()).unwrap();
    let grants = std::collections::BTreeMap::from([(
        body.clone(),
        crate::machine::GraphCallableGrant::Exact(Arc::new(issuer.certify(cert))),
    )]);
    assert!(
        crate::machine::GraphCallableIssuances::bind(
            Arc::clone(b.certified_reference().unwrap().program()),
            &grants
        )
        .is_err()
    );
    let versioned_issuer = jai_jir::CallableBodyIssuer::default();
    let versioned = std::collections::BTreeMap::from([(
        body.clone(),
        crate::machine::GraphCallableGrant::Versioned(versioned_issuer.clone()),
    )]);
    let elsewhere = b.certified_reference().unwrap();
    let rebound = Arc::new(
        crate::machine::GraphCallableIssuances::bind(Arc::clone(elsewhere.program()), &versioned)
            .unwrap(),
    );
    assert!(
        b.as_ref()
            .clone()
            .with_graph_callable_issuances(rebound)
            .unwrap()
            .for_body(body)
            .relocation_certificate()
            .unwrap()
            .unwrap()
            .issued_by(&versioned_issuer)
    );
    let graph = Arc::new(crate::machine::GraphCallableIssuances::bind(program, &grants).unwrap());
    assert!(
        b.as_ref()
            .clone()
            .with_graph_callable_issuances(Arc::clone(&graph))
            .is_err()
    );
    let selected = a
        .as_ref()
        .clone()
        .with_graph_callable_issuances(graph)
        .unwrap();
    assert!(
        selected
            .for_body(body)
            .relocation_certificate()
            .unwrap()
            .unwrap()
            .issued_by(&issuer)
    );
    assert!(
        !selected
            .for_body(&caller)
            .relocation_certificate()
            .unwrap()
            .unwrap()
            .has_source_issuer()
    );
}

#[test]
fn independent_global_callable_observations_require_the_same_program_and_issuer() {
    let ([a, b], image, _) = callable_images(CallingConvention::Jai);
    let ty = image.roots[0].ty;
    let body = a
        .callable(image.relocations[0].callable.as_ref().unwrap())
        .unwrap();
    let mut machine = Machine::new().unwrap();
    let procedure = machine.register_executable(Arc::new(a.for_body(body)));
    let callback_address = machine.procedure_value(procedure, None).unwrap();
    let key = GlobalKey::new(jai_base::UnitId(1024), GlobalDeclarationId(13));
    let address = machine
        .memory
        .place_global(key.clone(), &memory::GlobalPlacement {
            image: a.shared_image(),
            ty,
            size: 8,
            alignment: 8,
            initial: memory::GlobalInitialValue::Zeroed,
        })
        .unwrap();
    let storage = machine.memory.storage_reference(address).unwrap();
    let source = a.image();
    let issuer = jai_jir::CallableBodyIssuer::default();
    let other_issuer = jai_jir::CallableBodyIssuer::default();
    let issued = |product: &ExecutableInputProduct, issuer: &jai_jir::CallableBodyIssuer| {
        let product = product.for_body(body);
        let cert = Arc::new(issuer.certify(product.certified_reference().unwrap()));
        crate::machine::ExactProcedureRef::new(
            Arc::new(product.with_callable_issuance(cert).unwrap()),
            None,
            Some(ty),
        )
        .unwrap()
    };
    // Keep even the original fragment correlation token *and* address bytes
    // unchanged; only the procedure's retained Program or source issuer varies.
    let first = jai_memory::Representation::from_reference(
        callback_address.to_le_bytes(),
        ReferenceInterpretation::Procedure(issued(&a, &issuer)),
    );
    let observe = |value: &jai_memory::Representation<ReferenceInterpretation>| {
        machine
            .memory
            .domain()
            .write_reference(&storage, value)
            .unwrap();
        crate::machine::MachineValue::from_projection(
            machine.global_projection(key.clone()).unwrap().unwrap(),
        )
    };
    let first_global = observe(&first);
    for (product, authority, should_agree) in [
        (&a, &issuer, true),
        (&b, &issuer, false),
        (&a, &other_issuer, false),
    ] {
        let second = first
            .try_map_references(|_| {
                Ok::<_, std::convert::Infallible>(ReferenceInterpretation::Procedure(issued(
                    product, authority,
                )))
            })
            .unwrap();
        let second_global = observe(&second);
        let mut builder =
            crate::DataImageBuilder::new(source.types, source.aggregates, *source.target);
        for (symbol, value) in [("first", first_global.clone()), ("second", second_global)] {
            builder
                .add_root(symbol, ty, crate::Value::Machine { ty, value })
                .unwrap();
        }
        if should_agree {
            let result = builder.build_native().unwrap();
            let certs = result.certified_callables().collect::<Vec<_>>();
            assert_eq!(certs.len(), 1);
            assert!(certs[0].1.issued_by(&issuer));
            assert_eq!(certs[0].1.program().incarnation(), a.incarnation().unwrap());
        } else {
            let error = builder
                .build_native()
                .expect_err("competing procedure authority");
            assert!(
                matches!(error,crate::DataImageError::InvalidValue {ref message,..} if message.contains("independently selected contents")),
                "{error:?}"
            );
        }
    }
}

#[test]
fn one_program_keeps_distinct_callable_issuances_at_equal_addresses() {
    let ([program, _], image, _) = callable_images(CallingConvention::Jai);
    let ty = image.roots[0].ty;
    let callable = image.relocations[0].callable.as_ref().unwrap();
    let key = program.callable(callable).unwrap();
    let product = program.for_body(key);
    let original = product.certified_reference().unwrap();
    let frozen = Arc::new(program.image().semantic.unwrap().clone());
    let issuances = [(); 2]
        .map(|()| Arc::new(jai_jir::CallableBodyIssuer::default().certify(original.clone())));
    let mut machine = Machine::new().unwrap();
    let reads = issuances.each_ref().map(|issuance| {
        let inputs: Rc<dyn ExecutionInputs> = Rc::new(
            product
                .clone()
                .with_callable_issuance(Arc::clone(issuance))
                .unwrap(),
        );
        machine
            .place_source_callable(&inputs, key, "callback", &frozen, ty)
            .unwrap()
    });
    let addresses = reads.each_ref().map(|value| {
        u64::from_le_bytes(
            value
                .representation()
                .initialized_bytes(0..8)
                .unwrap()
                .try_into()
                .unwrap(),
        )
    });
    assert_ne!(addresses[0], 0);
    assert_eq!(addresses[0], addresses[1]);
    let certificates = reads.each_ref().map(|value| {
        value
            .procedure_issuance_at(0)
            .unwrap()
            .unwrap()
            .relocation_certificate()
    });
    assert!(issuances[0].matches_relocation_certificate(&certificates[0]));
    assert!(issuances[1].matches_relocation_certificate(&certificates[1]));
    assert!(!issuances[0].matches_relocation_certificate(&certificates[1]));
    assert!(!issuances[1].matches_relocation_certificate(&certificates[0]));
}

#[test]
fn image_function_relocations_retain_the_first_certified_program() {
    let ([first, second], image, invoke) = callable_images(CallingConvention::Jai);
    let mut machine = Machine::new().unwrap();
    machine
        .load_data_image(&image, Some(first.as_ref()))
        .unwrap();
    machine
        .load_data_image(&image, Some(second.as_ref()))
        .unwrap();
    let placement = machine.metadata().symbols["stored-callback"].clone();
    let value = machine
        .memory
        .domain()
        .read_reference(&placement.storage, 8)
        .unwrap();
    let snapshot = value.snapshot().unwrap();
    let ReferenceInterpretation::Procedure(reference) = &snapshot.references()[0].interpretation
    else {
        panic!("function relocation must retain an exact procedure");
    };
    assert_eq!(reference.product().incarnation(), first.incarnation());
    assert_ne!(reference.product().incarnation(), second.incarnation());
    let dependencies = crate::machine::memory::procedure_dependencies(
        &crate::machine::memory::MemoryAccess::new(&machine),
        &value,
    )
    .unwrap();
    assert_eq!(dependencies.len(), 1);
    assert_eq!(
        dependencies[0].program().incarnation(),
        first.incarnation().unwrap()
    );
    let source = first.image();
    let mut builder = crate::DataImageBuilder::new(source.types, source.aggregates, *source.target);
    builder
        .add_argument_root(
            "selected-callback",
            image.roots[0].ty,
            ExecutionArgument::encoded(value.project(0..value.len()).unwrap(), &machine),
        )
        .unwrap();
    let native = builder.build_native().unwrap();
    let selected = native.certified_callables().collect::<Vec<_>>();
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].1, &dependencies[0]);
    assert_eq!(selected[0].1.body(), reference.body());
    assert!(!selected[0].1.has_source_issuer());

    let issuer = jai_jir::CallableBodyIssuer::default();
    let issuance = Arc::new(issuer.certify(dependencies[0].clone()));
    let issued_product = Arc::new(
        reference
            .product()
            .as_ref()
            .clone()
            .with_callable_issuance(Arc::clone(&issuance))
            .unwrap(),
    );
    let issued =
        crate::machine::ExactProcedureRef::new(issued_product, None, reference.source_signature())
            .unwrap();
    let mut copied = value.project(0..value.len()).unwrap();
    drop(
        copied
            .write_reference(
                0..8,
                value.initialized_bytes(0..8).unwrap(),
                ReferenceInterpretation::Procedure(issued),
            )
            .unwrap(),
    );
    let mut builder = crate::DataImageBuilder::new(source.types, source.aggregates, *source.target);
    builder
        .add_argument_root(
            "copied-callback",
            image.roots[0].ty,
            ExecutionArgument::encoded(copied.project(0..copied.len()).unwrap(), &machine),
        )
        .unwrap();
    let native = builder.build_native().unwrap();
    let certificates = native.certified_callables().collect::<Vec<_>>();
    let [(site, certificate)] = certificates.as_slice() else {
        panic!("expected one relocation certificate")
    };
    let (site, certificate) = (*site, *certificate);
    assert_eq!(site, &jai_jir::NativeDataSite::ImageRelocation { index: 0 });
    assert!(issuance.matches_relocation_certificate(certificate));
    let competing = jai_jir::CallableBodyIssuer::default().certify(dependencies[0].clone());
    assert!(!competing.matches_relocation_certificate(certificate));
    let other_program = second
        .for_body(reference.body())
        .certified_reference()
        .unwrap();
    assert!(
        !issuer
            .certify(other_program)
            .matches_relocation_certificate(certificate)
    );

    // Decode a true return of the second Program and emit its canonical
    // constant, preserving the first Program's receipt rather than its bytes.
    let mut echo_identity = invoke.identity().clone();
    echo_identity.origin = key(249).identity().origin.clone();
    let echo = ExecutableBodyKey::from(echo_identity);
    let inputs: Rc<dyn ExecutionInputs> = Rc::new(second.as_ref().clone());
    let copied_argument = ExecutionArgument::encoded(copied, &machine);
    let mut prepared = crate::machine::PreparedRetainedStorageFreeze::default();
    let mut observed = Vec::new();
    for index in 0..2 {
        prepared
            .include_roots(vec![copied_argument.capture_storage().unwrap().into()])
            .unwrap();
        let mut delta = prepared.take_native_callable_occurrences().unwrap();
        assert_eq!(delta.len(), 1);
        assert_eq!(delta[0].0, crate::machine::NativeCallableSite::Root(index));
        assert_eq!(delta[0].1.range, 0..8);
        assert!(issuance.matches_relocation_certificate(delta[0].1.certificate.as_ref().unwrap()));
        observed.append(&mut delta);
    }
    assert!(
        prepared
            .take_native_callable_occurrences()
            .unwrap()
            .is_empty()
    );
    let prepared_native =
        crate::DataImageBuilder::new(source.types, source.aggregates, *source.target)
            .with_prepared_argument_roots(prepared, vec![
                ("prepared-first".into(), image.roots[0].ty, 8),
                ("prepared-second".into(), image.roots[0].ty, 8),
            ])
            .unwrap()
            .build_native()
            .unwrap();
    assert_eq!(prepared_native.certified_callables().count(), 2);
    for (site, certificate) in prepared_native.certified_callables() {
        let jai_jir::NativeDataSite::ImageRelocation { index } = site else {
            panic!("expected ordinary prepared relocation");
        };
        assert_eq!(prepared_native.prepared_occurrences(site), &[(
            crate::machine::NativeCallableSite::Root(*index),
            0
        )]);
        let prepared_image = prepared_native.image().unwrap();
        assert_eq!(
            prepared_image.relocations[*index].offset,
            prepared_image.roots[*index].offset
        );
        assert_eq!(
            prepared_image.relocations[*index].callable_signature,
            observed[*index].1.signature
        );
        assert!(
            observed[*index]
                .1
                .certificate
                .as_ref()
                .unwrap()
                .same_relocation_certificate(certificate)
        );
    }

    let Outcome::Returned(echoed) = machine
        .run(
            inputs,
            &echo,
            &[copied_argument],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap()
    else {
        panic!("issued callback should return as data");
    };
    let echoed = Arc::new(echoed);
    let projection = echoed.projection(0).unwrap();
    let mut local_constants = jai_semantic_model::ConstantInterner::new();
    let mut occurrences = Vec::new();
    let canonical = machine
        .constant_projection_with_occurrences(
            &projection,
            &mut local_constants,
            Some(&mut occurrences),
        )
        .unwrap()
        .unwrap();
    let [occurrence] = occurrences.as_mut_slice() else {
        panic!("expected one decoded leaf");
    };
    assert_eq!(occurrence.offset, 0);
    assert_eq!(local_constants.get(occurrence.leaf), Some(&canonical));
    let frozen = dependencies[0].program().image();
    let mut destination = frozen.semantic_stores_builder();
    let root = destination.constants.intern(canonical);
    occurrence.leaf = root;
    let destination = destination.finish();
    for (symbol, offset, certified) in [("exact", 0, true), ("sibling", 8, false)] {
        let mut builder =
            crate::DataImageBuilder::new(source.types, source.aggregates, *source.target);
        builder
            .add_constant_root(symbol, projection.ty(), root, &destination.records(), None)
            .unwrap();
        let mut receipt = occurrences[0].clone();
        receipt.offset = offset;
        builder.retain_constant_callable_occurrences(symbol.into(), Box::new([receipt]));
        let native = builder.build_native().unwrap();
        let certificate = native.certified_callables().next();
        assert_eq!(certificate.is_some(), certified);
        if let Some((_, certificate)) = certificate {
            assert!(issuance.matches_relocation_certificate(certificate));
            assert!(!competing.matches_relocation_certificate(certificate));
        }
    }

    let argument = ExecutionArgument::encoded(value, &machine);
    let inputs: Rc<dyn crate::machine::ExecutionInputs> = Rc::new(second.as_ref().clone());
    let Outcome::Returned(returned) = machine
        .run(
            inputs,
            &invoke,
            &[argument],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap()
    else {
        panic!("stored original callback must return");
    };
    assert_eq!(
        i64::from_le_bytes(returned.bytes(0).unwrap().try_into().unwrap()),
        31
    );
}

#[test]
fn unavailable_image_procedures_remain_nonnull_and_cannot_be_upgraded_by_a_later_program() {
    let ([_, later], image, invoke) = callable_images(CallingConvention::Jai);
    let mut machine = Machine::new().unwrap();
    machine.load_data_image(&image, None).unwrap();
    let original = machine.symbol_bytes("stored-callback", 8).unwrap();
    assert_ne!(
        original, [0; 8],
        "unavailable capability is not a null procedure"
    );
    machine
        .load_data_image(&image, Some(later.as_ref()))
        .unwrap();
    assert_eq!(
        machine.symbol_bytes("stored-callback", 8).unwrap(),
        original
    );
    let placement = machine.metadata().symbols["stored-callback"].clone();
    let value = machine
        .memory
        .domain()
        .read_reference(&placement.storage, 8)
        .unwrap();
    assert!(matches!(
        &value.snapshot().unwrap().references()[0].interpretation,
        ReferenceInterpretation::UnavailableProcedure(_),
    ));
    let argument = ExecutionArgument::encoded(value, &machine);
    let inputs: Rc<dyn crate::machine::ExecutionInputs> = Rc::new(later.as_ref().clone());
    assert!(
        machine
            .run(
                inputs,
                &invoke,
                &[argument],
                None,
                jai_engine::RuntimeCheckMode::NONFATAL,
            )
            .is_err(),
        "a missing original capability cannot become native or later code"
    );
}
