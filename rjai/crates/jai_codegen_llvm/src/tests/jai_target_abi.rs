use jai_semantic_model::{FrozenTarget, Target};

use super::*;

#[test]
fn jai_signatures_lower_and_codegen_for_aapcs64_and_wasm64() {
    let mut types = TypeInterner::new();
    let u64_ty = types.intern(Type::Primitive(PrimitiveType::U64));
    let u128_ty = types.intern(Type::Primitive(PrimitiveType::U128));
    let f32_ty = types.intern(Type::Primitive(PrimitiveType::F32));
    let small = types.intern(Type::FixedArray {
        element: u64_ty,
        length: 1,
    });
    let medium = types.intern(Type::FixedArray {
        element: u64_ty,
        length: 2,
    });
    let large = types.intern(Type::FixedArray {
        element: u64_ty,
        length: 3,
    });
    let view = types.intern(Type::ArrayView { element: u64_ty });
    let resizable = types.intern(Type::ResizableArray { element: u64_ty });
    let context_pointer = types.intern(Type::Pointer {
        pointee: u64_ty,
        typed: true,
    });
    let parameters = [
        f32_ty, u128_ty, small, medium, large, view, resizable, u64_ty,
    ];
    let returns = [u64_ty, large];
    let signature = ExecutableSignature {
        parameters: parameters.to_vec(),
        returns: returns.to_vec(),
        calling_convention: ExecutableCallingConvention::Jai,
        context_type: Some(context_pointer),
        variadic: false,
        compile_time_only: false,
    };
    let mut builder = FunctionBuilder::new(jai_jir::SignatureId(22001), signature.clone());
    let entry = builder.create_block();
    let arguments = parameters
        .iter()
        .map(|&ty| {
            builder
                .add_block_parameter(entry, ty, jai_jir::ValueClass::Runtime)
                .unwrap()
        })
        .collect::<Vec<_>>();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![arguments[7], arguments[4]],
            },
            None,
        )
        .unwrap();
    let function = builder.finish().unwrap();
    let constants = ConstantInterner::new();
    let aggregates = AggregateStore::new();
    let expected_parameters = "ptr, float, i128, ptr, ptr, ptr, ptr, ptr, i64, ptr, ptr";

    for target in [Target::LinuxArm64, Target::WindowsArm64, Target::Wasm64] {
        let frozen = FrozenTarget::of(target);
        let emitter =
            LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &frozen);
        let plan = jai_abi::plan_abi(
            &types,
            &aggregates,
            *frozen.semantic(),
            &jai_abi::AbiSignature::jai(&parameters, &returns, true),
        )
        .unwrap();
        assert_eq!(
            native_parameters(&emitter, &signature, &plan),
            expected_parameters,
            "target: {target:?}"
        );

        let module = emitter
            .object_fixture(
                &[("jai_target_signature", &function)],
                &LlvmCodegenOptions::default(),
            )
            .unwrap();
        assert!(
            module
                .ir
                .contains(&format!("target triple = \"{}\"", frozen.codegen_triple())),
            "target: {target:?}\n{}",
            module.ir
        );
        assert!(
            module.ir.contains(
                "define void @jai_target_signature(ptr noundef align 8 dereferenceable(8) %0,"
            ),
            "target: {target:?}\n{}",
            module.ir
        );
        assert!(module.ir.contains("i128 "), "{}", module.ir);
        assert!(module.ir.contains("ptr %9, align 8"), "{}", module.ir);
        assert!(module.ir.contains("ptr %10, align 8"), "{}", module.ir);

        let root = jai_test_support::TestRoot::new(&format!("llvm-jai-target-abi-{target:?}"));
        let object = root.join("jai-target-signature.o");
        std::fs::write(&object, &module.object).unwrap();
        assert!(
            std::fs::metadata(&object).unwrap().len() > 0,
            "LLVM emitted an empty target object for {target:?}"
        );
    }
}
