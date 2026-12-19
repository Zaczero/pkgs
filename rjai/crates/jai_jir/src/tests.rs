use jai_semantic_model::test_fixtures::AggregateFieldTestSetup;

use super::*;

mod binder_inputs;
mod certification;
mod compile_time_domain;
mod demand;
mod descriptors;
mod effects;
mod initialization;
mod native_code;
mod places;
mod select;
mod temporaries;
mod type_info;
mod typed_calls;
mod typed_constants;
mod verify_error;
mod well_formedness;

fn inline_asm_test_plan(
    mnemonic: &str,
    operands: &[&str],
    bindings: &[(
        &str,
        jai_asm_x64::InlineAsmRegisterClass,
        Option<jai_asm_x64::InlineAsmFixedRegister>,
    )],
) -> jai_asm_x64::InlineAsmInstructionPlan {
    let bindings = bindings
        .iter()
        .enumerate()
        .map(
            |(slot, (name, class, fixed_register))| jai_asm_x64::InlineAsmPlanBinding {
                slot: slot as u32,
                name: (*name).to_owned(),
                class: *class,
                fixed_register: *fixed_register,
                value_extent: None,
            },
        )
        .collect::<Vec<_>>();
    jai_asm_x64::select_inline_asm_plan(mnemonic, operands, &bindings).unwrap()
}

fn verify_typed(
    function: &Function,
    constants: &ConstantInterner,
    types: &TypeInterner,
    aggregates: &AggregateStore,
    target: &TargetSpec,
) -> Result<(), Vec<VerifyError>> {
    TypedConstantEnvironment::new(constants, types, aggregates, target, None)
        .validate_function(function)
        .map(|_| ())
}

fn call_graph_function(id: SignatureId, calls: &[SignatureId]) -> Function {
    let signature = ExecutableSignature {
        parameters: Vec::new(),
        returns: Vec::new(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(id, signature.clone());
    for callee in calls {
        builder.register_signature(*callee, signature.clone());
    }
    let entry = builder.create_block();
    for callee in calls {
        builder
            .append_call(
                entry,
                Callee::Direct {
                    symbol: "test".into(),
                    signature: *callee,
                },
                Vec::new(),
                None,
                jai_base::Inlining::Automatic,
            )
            .unwrap();
    }
    builder
        .set_terminator(entry, Terminator::Return { values: Vec::new() }, None)
        .unwrap();
    builder.finish().unwrap()
}

fn function_with_constant(ty: TypeId, constant: ConstId) -> Function {
    let signature_id = SignatureId(10_000 + constant.payload());
    let mut builder = FunctionBuilder::new(signature_id, ExecutableSignature {
        parameters: Vec::new(),
        returns: vec![ty],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    });
    let entry = builder.create_block();
    let value = builder.append_constant(entry, ty, constant, None).unwrap();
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

fn signature() -> ExecutableSignature {
    ExecutableSignature {
        parameters: vec![TypeId(1)],
        returns: vec![TypeId(1)],
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    }
}
