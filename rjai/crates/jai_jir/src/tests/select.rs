use jai_semantic_model::PrimitiveType;

use super::*;

#[test]
fn select_certification_checks_condition_operands_and_result_types() {
    let mut types = TypeInterner::new();
    let boolean = types.intern(Type::Primitive(PrimitiveType::Bool));
    let integer = types.intern(Type::Primitive(PrimitiveType::S64));
    let signature = ExecutableSignature {
        parameters: vec![boolean, integer, integer],
        returns: vec![integer],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(SignatureId(9901), signature);
    let entry = builder.create_block();
    let condition = builder
        .add_block_parameter(entry, boolean, ValueClass::Runtime)
        .unwrap();
    let left = builder
        .add_block_parameter(entry, integer, ValueClass::Runtime)
        .unwrap();
    let right = builder
        .add_block_parameter(entry, integer, ValueClass::Runtime)
        .unwrap();
    let result = builder
        .append_select(entry, integer, condition, left, right, None)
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
    let function = builder.finish().unwrap();
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let target = TargetSpec::linux_x86_64();
    verify_typed(&function, &constants, &types, &aggregates, &target).unwrap();
    for (name, condition, then_value, else_value, result_type) in [
        ("select condition", left, left, right, integer),
        ("select operand", condition, left, condition, integer),
        ("select result", condition, left, right, boolean),
    ] {
        let mut invalid = function.clone();
        invalid.instructions[0].kind = InstructionKind::Select {
            condition,
            then_value,
            else_value,
        };
        invalid.values[result.0 as usize].ty = result_type;
        let errors = verify_typed(&invalid, &constants, &types, &aggregates, &target).unwrap_err();
        assert!(
            errors.iter().any(|error| matches!(
                &error.kind, VerifyErrorKind::TypeMismatch { label, .. } if *label == name
            )),
            "{name}: {errors:?}"
        );
    }
}
