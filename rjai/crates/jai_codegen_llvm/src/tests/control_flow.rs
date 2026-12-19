use super::*;

#[test]
fn lowers_value_carrying_branch_to_phi_and_verifies_it() {
    jai_test_support::require_llvm_tools(&["clang", "ld.lld"]);
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let bool_ty = types.intern(Type::Primitive(PrimitiveType::Bool));
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut constants = ConstantInterner::new();
    let condition = constants.intern(ConstantValue::Bool(true));
    let carried = constants.intern(ConstantValue::Integer(17.into()));
    let fallback = constants.intern(ConstantValue::Integer(23.into()));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(7), signature);
    let entry = builder.create_block();
    let selected = builder.create_block();
    let otherwise = builder.create_block();
    let condition_value = builder
        .append_constant(entry, bool_ty, condition, None)
        .unwrap();
    let carried_value = builder.append_constant(entry, s32, carried, None).unwrap();
    let selected_value = builder
        .add_block_parameter(selected, s32, jai_jir::ValueClass::Runtime)
        .unwrap();
    builder
        .set_terminator(
            entry,
            jai_jir::Terminator::ConditionalBranch {
                condition: condition_value,
                then_target: selected,
                then_arguments: vec![carried_value],
                else_target: otherwise,
                else_arguments: Vec::new(),
            },
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            selected,
            jai_jir::Terminator::Return {
                values: vec![selected_value],
            },
            None,
        )
        .unwrap();
    let fallback_value = builder
        .append_constant(otherwise, s32, fallback, None)
        .unwrap();
    builder
        .set_terminator(
            otherwise,
            jai_jir::Terminator::ConditionalBranch {
                condition: condition_value,
                then_target: selected,
                then_arguments: vec![fallback_value],
                else_target: selected,
                else_arguments: vec![carried_value],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .object_fixture(&[("phi", &function)], &LlvmCodegenOptions::default())
    .unwrap();
    // Only the repeated destination needs another predecessor.
    assert!(
        ir.contains("phi i32 [ 17, %bb0 ], [ 23, %bb2 ], [ 17, %bb2_edge"),
        "{ir}"
    );
    let root = jai_test_support::TestRoot::new("codegen-llvm-phi");
    let object = root.join("object.o");
    std::fs::write(&object, &ir.object).unwrap();
    assert!(object.is_file());
}

#[test]
fn emits_conditional_control_flow() {
    let aggregates = AggregateStore::new();
    let mut types = TypeInterner::new();
    let bool_ty = types.intern(Type::Primitive(PrimitiveType::Bool));
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut constants = ConstantInterner::new();
    let condition = constants.intern(ConstantValue::Bool(true));
    let one = constants.intern(ConstantValue::Integer(1.into()));
    let two = constants.intern(ConstantValue::Integer(2.into()));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(3), signature);
    let entry = builder.create_block();
    let then_block = builder.create_block();
    let else_block = builder.create_block();
    let condition_value = builder
        .append_constant(entry, bool_ty, condition, None)
        .unwrap();
    builder
        .set_terminator(
            entry,
            jai_jir::Terminator::ConditionalBranch {
                condition: condition_value,
                then_target: then_block,
                then_arguments: Vec::new(),
                else_target: else_block,
                else_arguments: Vec::new(),
            },
            None,
        )
        .unwrap();
    let then_value = builder.append_constant(then_block, s32, one, None).unwrap();
    builder
        .set_terminator(
            then_block,
            jai_jir::Terminator::Return {
                values: vec![then_value],
            },
            None,
        )
        .unwrap();
    let else_value = builder.append_constant(else_block, s32, two, None).unwrap();
    builder
        .set_terminator(
            else_block,
            jai_jir::Terminator::Return {
                values: vec![else_value],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    let ir = LlvmModuleEmitter::new_with_aggregates(
        &types,
        &constants,
        &aggregates,
        &jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
    )
    .emit_module(&[("branch", &function)])
    .unwrap();
    assert!(ir.contains("br i1 true, label %bb1, label %bb2"));
    assert!(ir.contains("bb1:") && ir.contains("bb2:"));
}

#[test]
fn emits_switch_as_one_complete_terminator_record() {
    let mut types = TypeInterner::new();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let mut constants = ConstantInterner::new();
    let selector = constants.intern(ConstantValue::Integer(11.into()));
    let selected = constants.intern(ConstantValue::Integer(23.into()));
    let fallback = constants.intern(ConstantValue::Integer(29.into()));
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![s32],
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(4), signature);
    let entry = builder.create_block();
    let selected_block = builder.create_block();
    let fallback_block = builder.create_block();
    let selector_value = builder.append_constant(entry, s32, selector, None).unwrap();
    let first = builder.append_constant(entry, s32, selected, None).unwrap();
    let second = builder.append_constant(entry, s32, fallback, None).unwrap();
    let selected_value = builder
        .add_block_parameter(selected_block, s32, jai_jir::ValueClass::Runtime)
        .unwrap();
    let fallback_value = builder
        .add_block_parameter(fallback_block, s32, jai_jir::ValueClass::Runtime)
        .unwrap();
    let case = |value, target, arg| jai_jir::SwitchCase {
        value,
        target,
        arguments: vec![arg],
    };
    builder
        .set_terminator(
            entry,
            jai_jir::Terminator::Switch {
                value: selector_value,
                cases: vec![
                    case(11, selected_block, first),
                    case(12, selected_block, second),
                    case(13, fallback_block, first),
                ],
                default: fallback_block,
                default_arguments: vec![second],
            },
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            selected_block,
            jai_jir::Terminator::Return {
                values: vec![selected_value],
            },
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            fallback_block,
            jai_jir::Terminator::Return {
                values: vec![fallback_value],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    let aggregates = AggregateStore::new();
    let target = jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
    let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
        .object_fixture(
            &[("switch_probe", &function)],
            &LlvmCodegenOptions::default(),
        )
        .unwrap();
    assert!(
        ir.contains(
            "switch i32 11, label %bb2 [\n    i32 11, label %bb1\n    i32 12, label %bb0_edge"
        ) && ir.contains("i32 13, label %bb0_edge")
            && ir.contains("phi i32 [ 23, %bb0 ], [ 29, %bb0_edge")
            && ir.contains("phi i32 [ 29, %bb0 ], [ 23, %bb0_edge"),
        "{ir}"
    );
}
