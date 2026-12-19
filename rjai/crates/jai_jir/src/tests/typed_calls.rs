//! Indirect calls retain their own ABI even without a selected declaration.

use jai_semantic_model::{
    CallingConvention, PrimitiveType, ProcedureParameter, ProcedureParameterPolicy,
};

use super::*;

#[test]
fn indirect_c_calls_check_source_and_fixed_types_before_dispatch() {
    let mut types = TypeInterner::new();
    let int = types.intern(Type::Primitive(PrimitiveType::S32));
    let word = types.intern(Type::Primitive(PrimitiveType::U32));
    let void = types.intern(Type::Primitive(PrimitiveType::Void));
    let pointer = types.intern(Type::Pointer {
        pointee: void,
        typed: false,
    });
    let procedure = types.intern(Type::Procedure {
        parameters: [int, void]
            .into_iter()
            .map(|ty| ProcedureParameter {
                name: None,
                ty,
                default_source: None,
                using: false,
                policy: ProcedureParameterPolicy::Runtime,
            })
            .collect(),
        returns: vec![int],
        return_names: vec![None],
        directives: Default::default(),
        must_returns: vec![false],
        generic_parameters: Vec::new(),
        calling_convention: CallingConvention::C,
        context: false,
        variadic_parameter: Some(1),
        specialization_key: Vec::new(),
    });
    let mut fixed_only = types.get(procedure).unwrap().clone();
    let Type::Procedure {
        parameters,
        variadic_parameter,
        ..
    } = &mut fixed_only
    else {
        unreachable!();
    };
    parameters.pop();
    *variadic_parameter = None;
    let fixed_only = types.intern(fixed_only);
    let signature = ExecutableSignature {
        parameters: vec![int],
        returns: vec![int],
        calling_convention: ExecutableCallingConvention::C,
        context_type: None,
        variadic: true,
        compile_time_only: false,
    };
    let verify = |callee_type, reference: Option<ExecutableSignature>, fixed| {
        let mut builder = FunctionBuilder::new(SignatureId(0), ExecutableSignature {
            parameters: vec![callee_type, fixed, word],
            variadic: false,
            ..signature.clone()
        });
        builder.set_runtime(false);
        builder.register_signature(SignatureId(1), signature.clone());
        let block = builder.create_block();
        let [dynamic, first, tail] = [callee_type, fixed, word].map(|ty| {
            builder
                .add_block_parameter(block, ty, ValueClass::Runtime)
                .unwrap()
        });
        let value = if let Some(reference) = reference {
            builder.register_signature(SignatureId(2), reference);
            builder
                .append_function_ref(block, callee_type, "callback", SignatureId(2), None, None)
                .unwrap()
        } else {
            dynamic
        };
        let values = builder
            .append_call(
                block,
                Callee::Indirect {
                    value,
                    signature: SignatureId(1),
                },
                vec![first, tail],
                None,
                jai_base::Inlining::Automatic,
            )
            .unwrap();
        builder
            .set_terminator(block, Terminator::Return { values }, None)
            .unwrap();
        builder.finish().unwrap().verify_with_types(&types)
    };
    verify(procedure, None, int).unwrap();
    verify(pointer, None, int).unwrap();
    verify(procedure, Some(signature.clone()), int).unwrap();
    let mismatch = |result: Result<(), Vec<VerifyError>>, expected: &str| {
        let errors = result.unwrap_err();
        assert!(errors.iter().any(|error| {
            matches!(&error.kind, VerifyErrorKind::TypeMismatch { label, .. } if *label == expected)
        }), "{errors:?}");
    };
    mismatch(verify(procedure, None, word), "call argument");
    mismatch(verify(fixed_only, None, int), "indirect call signature");
    let wrong = ExecutableSignature {
        returns: vec![word],
        ..signature.clone()
    };
    mismatch(
        verify(procedure, Some(wrong.clone()), int),
        "function reference signature",
    );
    mismatch(verify(pointer, Some(wrong), int), "indirect call signature");
}
