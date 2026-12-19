use super::*;

#[test]
fn jir_inlining_modifiers_reach_llvm_functions_and_calls() {
    jai_base::run_on_compiler_stack(|| {
        use jai_base::Inlining::{Always, Automatic, Never};
        let mut types = TypeInterner::new();
        let ty = types.intern(Type::Primitive(PrimitiveType::S32));
        let constants = ConstantInterner::new();
        let aggregates = AggregateStore::new();
        let target = FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
        let sig = ExecutableSignature {
            parameters: vec![ty],
            returns: vec![ty],
            calling_convention: ExecutableCallingConvention::Jai,
            context_type: None,
            variadic: false,
            compile_time_only: false,
        };
        let id = jai_jir::SignatureId(465);
        let leaf = |hint| {
            let mut b = FunctionBuilder::new(id, sig.clone());
            b.set_policy(jai_base::ProcedurePolicy::Ordinary(hint));
            let entry = b.create_block();
            let v = b
                .add_block_parameter(entry, ty, jai_jir::ValueClass::Runtime)
                .unwrap();
            b.set_terminator(entry, Terminator::Return { values: vec![v] }, None)
                .unwrap();
            b.finish().unwrap()
        };
        let yes = leaf(Always);
        let no = leaf(Never);
        let mut b = FunctionBuilder::new(id, sig.clone());
        let entry = b.create_block();
        let mut v = b
            .add_block_parameter(entry, ty, jai_jir::ValueClass::Runtime)
            .unwrap();
        for (symbol, hint) in [
            ("declared_inline", Automatic),
            ("declared_inline", Never),
            ("declared_no_inline", Always),
            ("declared_no_inline", Automatic),
        ] {
            v = b
                .append_call(
                    entry,
                    Callee::Direct {
                        symbol: symbol.into(),
                        signature: id,
                    },
                    vec![v],
                    None,
                    hint,
                )
                .unwrap()[0];
        }
        b.set_terminator(entry, Terminator::Return { values: vec![v] }, None)
            .unwrap();
        let probe = b.finish().unwrap();
        let ir = LlvmModuleEmitter::new_with_aggregates(&types, &constants, &aggregates, &target)
            .emit_module(&[
                ("declared_inline", &yes),
                ("declared_no_inline", &no),
                ("probe", &probe),
            ])
            .unwrap();
        for (name, attribute) in [
            ("declared_inline", "alwaysinline"),
            ("declared_no_inline", "noinline"),
        ] {
            let definition = ir
                .lines()
                .find(|line| line.starts_with("define ") && line.contains(&format!("@{name}(")))
                .unwrap();
            assert!(
                ir_attributes(&ir, definition).contains(attribute),
                "{definition}"
            );
        }
        let requests = ir
            .lines()
            .filter(|line| {
                line.contains("call ")
                    && (line.contains("@declared_inline(") || line.contains("@declared_no_inline("))
            })
            .collect::<Vec<_>>();
        assert_eq!(requests.len(), 4, "{ir}");
        assert!(
            !requests[0].contains("alwaysinline") && !requests[0].contains("noinline"),
            "{ir}"
        );
        assert!(ir_attributes(&ir, requests[1]).contains("noinline"), "{ir}");
        assert!(
            ir_attributes(&ir, requests[2]).contains("alwaysinline"),
            "{ir}"
        );
        assert!(
            !requests[3].contains("alwaysinline") && !requests[3].contains("noinline"),
            "{ir}"
        );
    });
}

#[test]
fn explicit_inlining_and_call_overrides_are_honored_at_o0_and_o2() {
    let ir = r#"
target triple = "x86_64-unknown-linux-gnu"
define i64 @declared_inline(i64 %x) alwaysinline {
  %v = add i64 %x, 7
  ret i64 %v
}
define i64 @declared_no_inline(i64 %x) noinline {
  %v = add i64 %x, 13
  ret i64 %v
}
define i64 @inline_default(i64 %x) {
  %v = call i64 @declared_inline(i64 %x)
  ret i64 %v
}
define i64 @no_inline_default(i64 %x) {
  %v = call i64 @declared_no_inline(i64 %x)
  ret i64 %v
}
define i64 @inline_override(i64 %x) {
  %v = call i64 @declared_no_inline(i64 %x) alwaysinline
  ret i64 %v
}
define i64 @no_inline_override(i64 %x) {
  %v = call i64 @declared_inline(i64 %x) noinline
  ret i64 %v
}
"#;
    let root = jai_test_support::TestRoot::new("explicit-inlining");
    for optimization_level in [0u8, 2] {
        for disable_inlining in [false, true] {
            let object = root.join(format!("{optimization_level}-{disable_inlining}.o"));
            required_toolchain()
                .compile_ir_to_object_with_options(
                    &EmittedLlvmModule::without_snapshot_requirements(ir),
                    &object,
                    &FrozenTarget::of(jai_semantic_model::Target::LinuxX64),
                    &LlvmCodegenOptions {
                        optimization_level: optimization_level.try_into().unwrap(),
                        passes: crate::PassOptions {
                            disable_inlining,
                            ..Default::default()
                        },
                        ..LlvmCodegenOptions::default()
                    },
                )
                .unwrap();
            let disassembly = super::inline_asm::disassemble_x64_elf(&object);
            for (caller, callee, normally_inlined) in [
                ("inline_default", "declared_inline", true),
                ("no_inline_default", "declared_no_inline", false),
                ("inline_override", "declared_no_inline", true),
                ("no_inline_override", "declared_inline", false),
            ] {
                let body = disassembly
                    .split_once(&format!("<{caller}>:"))
                    .unwrap()
                    .1
                    .split("\n\n")
                    .next()
                    .unwrap();
                assert_eq!(
                    body.contains(callee),
                    disable_inlining || !normally_inlined,
                    "O{optimization_level}, disable_inlining={disable_inlining}, {caller}:\n{disassembly}",
                );
            }
        }
    }
}
