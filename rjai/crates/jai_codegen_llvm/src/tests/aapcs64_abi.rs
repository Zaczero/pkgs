use jai_semantic_model::{
    AggregateKind, AggregateMemberLayout, ExecutableCallingConvention, ExecutableSignature,
    PrimitiveType, Target, Type,
};

use super::*;
use crate::abi_plan::{
    AbiCarrierGrouping, AbiParameterCarrier, LoweredAbiParameter, MemoryParameterPassing,
};

fn signature(parameters: &[TypeId], returns: &[TypeId]) -> ExecutableSignature {
    ExecutableSignature {
        parameters: parameters.to_vec(),
        returns: returns.to_vec(),
        calling_convention: ExecutableCallingConvention::C,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    }
}

pub(super) fn aggregate_type(
    types: &mut TypeInterner,
    aggregates: &mut AggregateStore,
    name: &str,
    members: &[(&str, TypeId)],
    fingerprint: u64,
) -> TypeId {
    let definition = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: name.into(),
        source_fingerprint: fingerprint,
    });
    aggregates.get_mut(definition).unwrap().publish_test_fields(
        members
            .iter()
            .map(|&(name, ty)| {
                (
                    name.into(),
                    jai_semantic_model::test_fixtures::default_field(ty),
                    Vec::new(),
                )
            })
            .collect(),
    );
    jai_semantic_model::test_fixtures::complete_empty_member_products(aggregates, definition);
    types.intern(Type::Aggregate {
        definition,
        arguments: Vec::new(),
    })
}

fn aggregate_definition(types: &TypeInterner, ty: TypeId) -> jai_semantic_model::AggregateId {
    let Type::Aggregate { definition, .. } = types.get(ty).unwrap() else {
        panic!("expected an aggregate type");
    };
    *definition
}

fn plan_c(
    types: &TypeInterner,
    aggregates: &AggregateStore,
    target: &FrozenTarget,
    parameters: &[TypeId],
    returns: &[TypeId],
) -> jai_abi::AbiPlan {
    let signature =
        jai_abi::AbiSignature::c(parameters, returns, jai_abi::CResultPolicy::Default).unwrap();
    jai_abi::plan_abi(types, aggregates, *target.semantic(), &signature).unwrap()
}

pub(super) fn identity_function(signature_id: u32, ty: TypeId) -> Function {
    let mut builder =
        FunctionBuilder::new(jai_jir::SignatureId(signature_id), signature(&[ty], &[ty]));
    let entry = builder.create_block();
    let value = builder
        .add_block_parameter(entry, ty, jai_jir::ValueClass::Runtime)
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
    builder.finish().unwrap()
}

pub(super) fn c_forwarder(
    signature_id: u32,
    callee_signature_id: u32,
    callee_symbol: &str,
    parameters: &[TypeId],
    returns: &[TypeId],
) -> Function {
    forward_to(
        signature_id,
        callee_signature_id,
        callee_symbol,
        parameters,
        signature(parameters, returns),
    )
}

fn forward_to(
    signature_id: u32,
    callee_signature_id: u32,
    callee_symbol: &str,
    parameters: &[TypeId],
    callee: ExecutableSignature,
) -> Function {
    let mut builder = FunctionBuilder::new(
        jai_jir::SignatureId(signature_id),
        signature(parameters, &callee.returns),
    );
    builder.register_signature(jai_jir::SignatureId(callee_signature_id), callee);
    let entry = builder.create_block();
    let arguments = parameters
        .iter()
        .map(|&ty| {
            builder
                .add_block_parameter(entry, ty, jai_jir::ValueClass::Runtime)
                .unwrap()
        })
        .collect();
    let results = builder
        .append_call(
            entry,
            Callee::Direct {
                symbol: callee_symbol.into(),
                signature: jai_jir::SignatureId(callee_signature_id),
            },
            arguments,
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: results }, None)
        .unwrap();
    builder.finish().unwrap()
}

#[test]
fn windows_arm64_variadic_calls_scalarize_only_the_pair_crossing_x7() {
    let mut types = TypeInterner::new();
    let double = types.intern(Type::Primitive(PrimitiveType::F64));
    let mut aggregates = AggregateStore::new();
    let pair = aggregate_type(
        &mut types,
        &mut aggregates,
        "Pair",
        &[("x", double), ("y", double)],
        21019,
    );
    let triple = aggregate_type(
        &mut types,
        &mut aggregates,
        "Triple",
        &[("x", double), ("y", double), ("z", double)],
        21020,
    );
    let params = [double, triple, pair, pair, double, pair, double];
    let callee = ExecutableSignature {
        variadic: true,
        ..signature(&params[..5], &[triple])
    };
    let forward = forward_to(21021, 21022, "consume", &params, callee);
    let target = FrozenTarget::of(Target::WindowsArm64);
    let constants = ConstantInterner::new();
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
    let ir = emitter
        .object_fixture(&[("forward", &forward)], &LlvmCodegenOptions::default())
        .unwrap();
    assert!(
        ir.contains("define [3 x double] @forward(double %0, [3 x double] %1, [2 x double] %2"),
        "{ir}"
    );
    let call = ir
        .lines()
        .find(|line| line.contains("call ") && line.contains("@consume("))
        .unwrap();
    assert!(
        call.contains("[3 x double] (double, ptr, [2 x i64], [2 x i64], double, ...)"),
        "{ir}"
    );
    assert_eq!(call.matches(", i64 ").count(), 2, "{ir}");
    assert!(!ir.contains("alignstack("), "{ir}");
}

#[test]
fn aapcs64_c_bool_forwarding_keeps_its_w1_without_extension() {
    let mut types = TypeInterner::new();
    let bool_ty = types.intern(Type::Primitive(PrimitiveType::Bool));
    let aggregates = AggregateStore::new();
    let target = FrozenTarget::of(Target::LinuxArm64);
    let plan = plan_c(&types, &aggregates, &target, &[bool_ty], &[bool_ty]);
    let jai_abi::ParameterTransport::Direct(parameter) =
        plan.canonical().parameters()[0].transport()
    else {
        panic!("AAPCS64 bool parameter must remain direct");
    };
    assert_eq!(
        parameter.pieces()[0].carrier(),
        jai_abi::AbiScalar::Integer(jai_abi::IntegerWidth::W1)
    );
    assert_eq!(parameter.pieces()[0].extension(), jai_abi::Extension::None);
    let jai_abi::ReturnTransport::Direct(result) = plan.canonical().return_transport() else {
        panic!("AAPCS64 bool result must remain direct");
    };
    assert_eq!(
        result.pieces()[0].carrier(),
        jai_abi::AbiScalar::Integer(jai_abi::IntegerWidth::W1)
    );
    assert_eq!(result.pieces()[0].extension(), jai_abi::Extension::None);

    let constants = ConstantInterner::new();
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
    let forward = c_forwarder(21000, 21001, "aapcs_bool_callee", &[bool_ty], &[bool_ty]);
    let ir = emitter
        .emit_module(&[("aapcs_bool_forward", &forward)])
        .unwrap();
    assert!(ir.contains("define i1 @aapcs_bool_forward(i1 "), "{ir}");
    assert!(ir.contains("call i1 @aapcs_bool_callee(i1 "), "{ir}");
}

#[test]
fn hfa_arguments_and_returns_use_scalar_lanes_even_with_vectorized_storage() {
    let mut types = TypeInterner::new();
    let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
    let mut aggregates = AggregateStore::new();
    let hfa = aggregate_type(
        &mut types,
        &mut aggregates,
        "AapcsHfa4",
        &[("a", f32_ty), ("b", f32_ty), ("c", f32_ty), ("d", f32_ty)],
        21001,
    );
    let target = FrozenTarget::of(Target::LinuxArm64);
    let constants = ConstantInterner::new();
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);
    let c_signature = signature(&[hfa], &[hfa]);
    let plan = plan_c(&types, &aggregates, &target, &[hfa], &[hfa]);

    assert_eq!(
        native_parameters(&emitter, &c_signature, &plan),
        "[4 x float] alignstack(8)"
    );
    assert_eq!(
        native_signature(&emitter, &c_signature, &plan),
        "[4 x float] ([4 x float])"
    );
    let LoweredAbiParameter::Direct(carriers) = emitter
        .lower_abi_parameter(&plan.canonical().parameters()[0])
        .unwrap()
    else {
        panic!("an HFA must use direct carrier transport");
    };
    assert_eq!(carriers.len(), 1);
    assert_eq!(
        inspect_type(&emitter, |types| crate::abi::carrier_type(
            types,
            &carriers[0]
        )),
        "[4 x float]"
    );
    let AbiParameterCarrier::Grouped {
        grouping:
            AbiCarrierGrouping::Array {
                element: jai_abi::AbiScalar::Float32,
                alignstack: Some(alignment),
                ..
            },
        lanes,
    } = &carriers[0]
    else {
        panic!("an HFA uses an aligned float array")
    };
    assert_eq!(alignment.get(), 8);
    assert_eq!(
        lanes.iter().map(|(lane, _)| *lane).collect::<Vec<_>>(),
        vec![0, 1, 2, 3]
    );

    let identity = identity_function(21002, hfa);
    let forward = c_forwarder(21003, 21004, "aapcs_hfa_identity", &[hfa], &[hfa]);
    let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .emit_module(&[
            ("aapcs_hfa_identity", &identity),
            ("aapcs_hfa_forward", &forward),
        ])
        .unwrap();
    assert!(
        ir.contains("define [4 x float] @aapcs_hfa_identity([4 x float] alignstack(8)"),
        "{ir}"
    );
    assert!(
        ir.contains("call [4 x float] @aapcs_hfa_identity([4 x float] alignstack(8)"),
        "{ir}"
    );
    assert!(ir.contains("ret [4 x float]"), "{ir}");

    let llvm = jai_llvm::Llvm::load().unwrap();
    let context = jai_llvm::Context::new(llvm).unwrap();
    let (module, _) = crate::build_standalone_module(&emitter, &context, &[
        ("aapcs_hfa_identity", &identity),
        ("aapcs_hfa_forward", &forward),
    ])
    .unwrap();
    module.verify().unwrap();
    let native_ir = module.print_ir().unwrap();
    assert!(
        native_ir.contains("define [4 x float] @aapcs_hfa_identity(")
            && native_ir.contains("call [4 x float]"),
        "{native_ir}"
    );
}

#[test]
fn stacked_hfas_and_composites_keep_their_direct_grouped_carriers() {
    let mut types = TypeInterner::new();
    let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
    let u8_ty = types.intern(Type::Primitive(PrimitiveType::U8));
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let f64_ty = types.intern(Type::Primitive(PrimitiveType::F64));
    let mut aggregates = AggregateStore::new();
    let overaligned_hfa = aggregate_type(
        &mut types,
        &mut aggregates,
        "AapcsOverAlignedHfa",
        &[("a", f32_ty), ("b", f32_ty), ("c", f32_ty), ("d", f32_ty)],
        21005,
    );
    aggregates
        .get_mut(aggregate_definition(&types, overaligned_hfa))
        .unwrap()
        .update_test_field("a", |field| {
            field.layout = AggregateMemberLayout {
                alignment: Some(16),
                placement: jai_semantic_model::AggregateMemberPlacement::Absent,
            }
        });

    let pair = aggregate_type(
        &mut types,
        &mut aggregates,
        "AapcsPair",
        &[("a", u64_ty), ("b", u64_ty)],
        21006,
    );

    let packed = aggregate_type(
        &mut types,
        &mut aggregates,
        "AapcsPacked",
        &[("a", u8_ty), ("b", f64_ty)],
        21007,
    );
    let packed_definition = aggregate_definition(&types, packed);
    {
        let definition = aggregates.get_mut(packed_definition).unwrap();
        definition.no_padding = true;
        definition.update_test_field("b", |field| {
            field.layout = AggregateMemberLayout {
                alignment: Some(1),
                placement: jai_semantic_model::AggregateMemberPlacement::Absent,
            }
        });
    }

    let target = FrozenTarget::of(Target::LinuxArm64);
    let constants = ConstantInterner::new();
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);

    let mut hfa_parameters = vec![f32_ty; 5];
    hfa_parameters.extend([overaligned_hfa, f32_ty]);
    let hfa_results = [f32_ty];
    let hfa_signature = signature(&hfa_parameters, &hfa_results);
    let hfa_plan = plan_c(&types, &aggregates, &target, &hfa_parameters, &hfa_results);
    let LoweredAbiParameter::Direct(hfa_carriers) = emitter
        .lower_abi_parameter(&hfa_plan.canonical().parameters()[5])
        .unwrap()
    else {
        panic!("a stack-assigned HFA remains a direct array value");
    };
    assert_eq!(hfa_carriers.len(), 1);
    assert_eq!(
        inspect_type(&emitter, |types| crate::abi::carrier_type(
            types,
            &hfa_carriers[0]
        )),
        "[4 x float]"
    );
    let AbiParameterCarrier::Grouped {
        grouping:
            AbiCarrierGrouping::Array {
                alignstack: Some(alignment),
                ..
            },
        lanes,
    } = &hfa_carriers[0]
    else {
        panic!("a spilled HFA keeps its aligned array")
    };
    assert_eq!(alignment.get(), 16);
    assert!(
        lanes
            .iter()
            .all(|(_, piece)| matches!(piece.location(), jai_abi::TypedAbiLocation::Stack(_)))
    );
    let lowered_hfa = native_parameters(&emitter, &hfa_signature, &hfa_plan);
    assert!(
        lowered_hfa.contains("[4 x float] alignstack(16), float"),
        "{lowered_hfa}"
    );

    let mut sink_builder = FunctionBuilder::new(jai_jir::SignatureId(21009), hfa_signature.clone());
    let sink_entry = sink_builder.create_block();
    let sink_parameters = hfa_parameters
        .iter()
        .map(|&ty| {
            sink_builder
                .add_block_parameter(sink_entry, ty, jai_jir::ValueClass::Runtime)
                .unwrap()
        })
        .collect::<Vec<_>>();
    sink_builder
        .set_terminator(
            sink_entry,
            Terminator::Return {
                values: vec![*sink_parameters.last().unwrap()],
            },
            None,
        )
        .unwrap();
    let sink = sink_builder.finish().unwrap();
    let forward = c_forwarder(
        21010,
        21011,
        "aapcs_hfa_spill_sink",
        &hfa_parameters,
        &hfa_results,
    );
    let spill_ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .emit_module(&[
            ("aapcs_hfa_spill_sink", &sink),
            ("aapcs_hfa_spill_forward", &forward),
        ])
        .unwrap();
    assert!(
        spill_ir.contains("[4 x float] alignstack(16) %5"),
        "{spill_ir}"
    );
    let carrier = spill_ir
        .lines()
        .find_map(|line| {
            let (result, insert) = line.trim().split_once(" = insertvalue [4 x float] ")?;
            insert.ends_with(", 3").then_some(result)
        })
        .expect("completed four-lane HFA");
    assert!(
        spill_ir.contains(&format!(
            "call float @aapcs_hfa_spill_sink(float %0, float %1, float %2, float %3, float %4, [4 x float] alignstack(16) {carrier}, float %6)"
        )),
        "{spill_ir}"
    );

    let mut pressure_parameters = vec![u64_ty; 6];
    pressure_parameters.extend([pair, u64_ty]);
    let pressure_signature = signature(&pressure_parameters, &[]);
    let pressure_plan = plan_c(&types, &aggregates, &target, &pressure_parameters, &[]);
    let LoweredAbiParameter::Direct(pair_carriers) = emitter
        .lower_abi_parameter(&pressure_plan.canonical().parameters()[6])
        .unwrap()
    else {
        panic!("a stack-assigned AAPCS64 composite remains direct");
    };
    assert_eq!(pair_carriers.len(), 1);
    assert_eq!(
        inspect_type(&emitter, |types| crate::abi::carrier_type(
            types,
            &pair_carriers[0]
        )),
        "[2 x i64]"
    );
    assert!(
        native_parameters(&emitter, &pressure_signature, &pressure_plan).contains("[2 x i64], i64")
    );

    let packed_plan = plan_c(&types, &aggregates, &target, &[packed], &[]);
    let LoweredAbiParameter::Direct(packed_carriers) = emitter
        .lower_abi_parameter(&packed_plan.canonical().parameters()[0])
        .unwrap()
    else {
        panic!("the packed AAPCS64 composite is directly transported");
    };
    assert_eq!(packed_carriers.len(), 1);
    assert_eq!(
        inspect_type(&emitter, |types| crate::abi::carrier_type(
            types,
            &packed_carriers[0]
        )),
        "[2 x i64]"
    );
    let AbiParameterCarrier::Grouped {
        grouping: AbiCarrierGrouping::Array {
            alignstack: None, ..
        },
        lanes,
    } = &packed_carriers[0]
    else {
        panic!("a packed composite uses array lanes without HFA alignment")
    };
    let mut fragments = lanes
        .iter()
        .flat_map(|(_, piece)| piece.source_fragments())
        .map(|fragment| {
            (
                fragment.source().offset().get(),
                fragment.source().size().get(),
            )
        })
        .collect::<Vec<_>>();
    fragments.sort_unstable();
    assert_eq!(fragments, vec![(0, 8), (8, 1)]);
}

#[test]
fn aapcs64_large_aggregates_use_explicit_copy_and_x8_sret_transport() {
    let mut types = TypeInterner::new();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let s8_ty = types.intern(Type::Primitive(PrimitiveType::S8));
    let s128_ty = types.intern(Type::Primitive(PrimitiveType::S128));
    let mut aggregates = AggregateStore::new();
    let large = aggregate_type(
        &mut types,
        &mut aggregates,
        "AapcsLarge",
        &[("a", u64_ty), ("b", u64_ty), ("c", u64_ty)],
        21008,
    );
    let target = FrozenTarget::of(Target::LinuxArm64);
    let constants = ConstantInterner::new();
    let emitter = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target);

    let large_signature = signature(&[large], &[large]);
    let large_plan = plan_c(&types, &aggregates, &target, &[large], &[large]);
    let jai_abi::ReturnTransport::Indirect(result) = large_plan.canonical().return_transport()
    else {
        panic!("a 24-byte AAPCS64 aggregate result uses indirect storage");
    };
    assert!(matches!(
        result.pointer(),
        jai_abi::TypedAbiLocation::Register(jai_abi::AbiPhysicalRegister::Aarch64X(register))
            if register.index() == 8
    ));
    let jai_abi::ParameterTransport::Indirect(indirect) =
        large_plan.canonical().parameters()[0].transport()
    else {
        panic!("a large AAPCS64 argument uses an owned copy");
    };
    assert_eq!(indirect.purpose(), jai_abi::IndirectPurpose::CCallerCopy);
    assert!(matches!(
        emitter
            .lower_abi_parameter(&large_plan.canonical().parameters()[0])
            .unwrap(),
        LoweredAbiParameter::Memory {
            passing: MemoryParameterPassing::ExplicitCopy,
            copy_alignment: 8,
        }
    ));
    assert_eq!(
        native_parameters(&emitter, &large_signature, &large_plan),
        "ptr sret({ i64, i64, i64 }) align 8, ptr"
    );
    assert_eq!(
        native_signature(&emitter, &large_signature, &large_plan),
        "void (ptr, ptr)"
    );

    let scalar_signature = signature(&[s8_ty], &[s8_ty]);
    let scalar_plan = plan_c(&types, &aggregates, &target, &[s8_ty], &[s8_ty]);
    assert_eq!(
        native_parameters(&emitter, &scalar_signature, &scalar_plan),
        "i8"
    );
    assert_eq!(
        native_signature(&emitter, &scalar_signature, &scalar_plan)
            .split_once(" (")
            .unwrap()
            .0,
        "i8"
    );

    let s128_signature = signature(&[s128_ty], &[s128_ty]);
    let s128_plan = plan_c(&types, &aggregates, &target, &[s128_ty], &[s128_ty]);
    let LoweredAbiParameter::Direct(s128_carriers) = emitter
        .lower_abi_parameter(&s128_plan.canonical().parameters()[0])
        .unwrap()
    else {
        panic!("an AAPCS64 i128 scalar stays direct");
    };
    assert_eq!(s128_carriers.len(), 1);
    assert_eq!(
        inspect_type(&emitter, |types| crate::abi::carrier_type(
            types,
            &s128_carriers[0]
        )),
        "i128"
    );
    assert!(matches!(s128_carriers[0], AbiParameterCarrier::Integer128));
    assert_eq!(
        native_parameters(&emitter, &s128_signature, &s128_plan),
        "i128"
    );

    let s128_identity = identity_function(21012, s128_ty);
    let s128_forward = c_forwarder(21013, 21014, "aapcs_s128_identity", &[s128_ty], &[s128_ty]);
    let s128_ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .emit_module(&[
            ("aapcs_s128_identity", &s128_identity),
            ("aapcs_s128_forward", &s128_forward),
        ])
        .unwrap();
    assert!(
        s128_ir.contains("define i128 @aapcs_s128_identity(i128"),
        "{s128_ir}"
    );
    assert!(
        s128_ir.contains("call i128 @aapcs_s128_identity(i128"),
        "{s128_ir}"
    );
}

#[test]
fn arm64_aligned_records_pass_as_one_i128_without_reading_padding() {
    let mut types = TypeInterner::new();
    let [tag, id32, id64] = [PrimitiveType::U8, PrimitiveType::U32, PrimitiveType::U64]
        .map(|ty| types.intern(Type::Primitive(ty)));
    let mut aggregates = AggregateStore::new();
    let constants = ConstantInterner::new();
    // C: struct { _Alignas(16) unsigned char tag; uint32_t (or uint64_t) id; }.
    // The high word is entirely padding in the first case, live in the second.
    for (name, id, key) in [("Short", id32, 21015), ("Both", id64, 21016)] {
        let record = aggregate_type(
            &mut types,
            &mut aggregates,
            name,
            &[("tag", tag), ("id", id)],
            key,
        );
        aggregates
            .get_mut(aggregate_definition(&types, record))
            .unwrap()
            .update_test_field("tag", |field| field.layout.alignment = Some(16));
        let forward = c_forwarder(21017, 21018, "consume", &[id32, record], &[record]);
        for target in [Target::MacosArm64, Target::LinuxArm64, Target::WindowsArm64] {
            let target = FrozenTarget::of(target);
            let ir =
                LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
                    .emit_module(&[("forward", &forward)])
                    .unwrap();
            assert!(ir.contains("define i128 @forward(i32 %0, i128 %1)"), "{ir}");
            assert!(ir.contains("call i128 @consume(i32 %0, i128 "), "{ir}");
            assert!(
                !ir.contains("load i128") && !ir.contains("store i128"),
                "{ir}"
            );
            assert!(ir.contains("load i8,"), "{ir}");
            assert_eq!(ir.contains("load i64,"), id == id64, "{ir}");
        }
    }
}
