use jai_llvm::{CodeGenLevel, CodegenProcess, PassOptions, TargetMachine};

use super::*;

const FOUR_CALL_LOOP: &str = r#"
target triple = "x86_64-unknown-linux-gnu"
declare void @observe()

define void @loop() {
entry:
  br label %loop

loop:
  %index = phi i32 [ 0, %entry ], [ %next, %loop ]
  call void @observe()
  %next = add nuw nsw i32 %index, 1
  %done = icmp eq i32 %next, 4
  br i1 %done, label %exit, label %loop

exit:
  ret void
}
"#;

const FORCED_TWO_CALL_LOOP: &str = r#"
target triple = "x86_64-unknown-linux-gnu"
declare void @observe()

define void @loop() {
entry:
  br label %loop

loop:
  %index = phi i32 [ 0, %entry ], [ %next, %loop ]
  call void @observe()
  %next = add nuw nsw i32 %index, 1
  %done = icmp eq i32 %next, 4
  br i1 %done, label %exit, label %loop, !llvm.loop !0

exit:
  ret void
}

!0 = distinct !{!0, !1}
!1 = !{!"llvm.loop.unroll.count", i32 2}
"#;

const BRANCH_ALLOCA: &str = r#"
target triple = "x86_64-unknown-linux-gnu"

define i32 @value(i1 %condition) {
entry:
  %slot = alloca i32, align 4
  br i1 %condition, label %left, label %right

left:
  store i32 17, ptr %slot, align 4
  br label %merge

right:
  store i32 23, ptr %slot, align 4
  br label %merge

merge:
  %value = load i32, ptr %slot, align 4
  ret i32 %value
}
"#;

fn run_pipeline(
    ir: &str,
    pipeline: &str,
    options: &PassOptions,
) -> Result<String, jai_llvm::LlvmError> {
    let llvm = CodegenProcess::claim(CodegenMode::Normal, &[])?;
    let context = llvm.context()?;
    let module = context.parse_ir(ir, "llvm-controls.ll")?;
    let target = TargetMachine::new(
        &llvm,
        &jai_semantic_model::FrozenTarget::default(),
        "generic",
        "",
        CodeGenLevel::Default,
        jai_llvm::RelocationModel::Default,
    )?;
    module.set_target(&target)?;
    target.run_passes(&module, pipeline, options)?;
    module.print_ir()
}

#[test]
fn forced_loop_metadata_remains_effective_when_heuristic_unrolling_is_disabled() {
    let output = run_pipeline(FORCED_TWO_CALL_LOOP, "default<O2>", &PassOptions {
        loop_unrolling: false,
        ..PassOptions::default()
    })
    .unwrap();
    assert_eq!(output.matches("call void @observe").count(), 2, "{output}");
    assert!(
        output.contains("br i1"),
        "the forced count leaves the remaining trip count as a loop:\n{output}"
    );
}

#[test]
fn heuristic_loop_unrolling_tracks_the_stock_pass_builder_setting() {
    let disabled = run_pipeline(FOUR_CALL_LOOP, "default<O2>", &PassOptions {
        loop_unrolling: false,
        ..PassOptions::default()
    })
    .unwrap();
    assert!(
        disabled.contains("br i1"),
        "the unannotated loop backedge should remain when heuristic unrolling is disabled:\n{disabled}"
    );
    assert_eq!(
        disabled.matches("call void @observe").count(),
        1,
        "{disabled}"
    );

    let enabled = run_pipeline(FOUR_CALL_LOOP, "default<O2>", &PassOptions {
        loop_unrolling: true,
        ..PassOptions::default()
    })
    .unwrap();
    assert_eq!(
        enabled.matches("call void @observe").count(),
        4,
        "the eligible constant-trip loop should be fully unrolled:\n{enabled}"
    );
    assert!(
        !enabled.contains("%index = phi"),
        "the unrolled loop must no longer retain its induction variable:\n{enabled}"
    );
}

#[test]
fn noduplicate_call_prevents_heuristic_loop_duplication() {
    let ir = r#"
target triple = "x86_64-unknown-linux-gnu"
declare void @observe() noduplicate

define void @loop() {
entry:
  br label %loop

loop:
  %index = phi i32 [ 0, %entry ], [ %next, %loop ]
  call void @observe()
  %next = add nuw nsw i32 %index, 1
  %done = icmp eq i32 %next, 4
  br i1 %done, label %exit, label %loop

exit:
  ret void
}
"#;
    let output = run_pipeline(ir, "default<O2>", &PassOptions {
        loop_unrolling: true,
        ..PassOptions::default()
    })
    .unwrap();
    assert_eq!(output.matches("call void @observe").count(), 1, "{output}");
    assert!(output.contains("br i1"), "{output}");
}

#[test]
fn blockaddress_prevents_heuristic_loop_duplication() {
    let ir = r#"
target triple = "x86_64-unknown-linux-gnu"
@loop_address = global ptr blockaddress(@loop, %loop)
declare void @observe()

define void @loop() {
entry:
  br label %loop

loop:
  %index = phi i32 [ 0, %entry ], [ %next, %loop ]
  call void @observe()
  %next = add nuw nsw i32 %index, 1
  %done = icmp eq i32 %next, 4
  br i1 %done, label %exit, label %loop

exit:
  ret void
}
"#;
    let output = run_pipeline(ir, "default<O2>", &PassOptions {
        loop_unrolling: true,
        ..PassOptions::default()
    })
    .unwrap();
    assert_eq!(output.matches("call void @observe").count(), 1, "{output}");
    assert!(output.contains("br i1"), "{output}");
}

#[test]
fn o0_always_inline_pipeline_does_not_add_loop_optimization() {
    let enabled = run_pipeline(FOUR_CALL_LOOP, "always-inline", &PassOptions {
        loop_unrolling: true,
        reroll_loops: true,
        ..PassOptions::default()
    })
    .unwrap();
    let disabled = run_pipeline(FOUR_CALL_LOOP, "always-inline", &PassOptions {
        loop_unrolling: false,
        reroll_loops: true,
        ..PassOptions::default()
    })
    .unwrap();
    assert_eq!(enabled, disabled);
    assert!(enabled.contains("%index = phi"));
}

#[test]
fn reroll_request_is_rejected_before_the_selected_stock_pipeline_runs() {
    let error = run_pipeline(FOUR_CALL_LOOP, "default<O2>", &PassOptions {
        reroll_loops: true,
        ..PassOptions::default()
    })
    .unwrap_err();
    assert_eq!(error.kind(), jai_llvm::LlvmErrorKind::UnsupportedOption);
    let error = error.to_string();
    assert!(error.contains("reroll_loops=true"), "{error}");
    assert!(error.contains("LoopReroll was removed upstream"), "{error}");
    assert!(error.contains("reroll_loops=false"), "{error}");
}

#[test]
fn an_explicit_promote_pass_can_eliminate_a_branch_alloca() {
    let output = run_pipeline(BRANCH_ALLOCA, "function(mem2reg)", &PassOptions::default()).unwrap();
    assert!(!output.contains("%slot = alloca"), "{output}");
    assert!(output.contains("phi i32"), "{output}");
}

#[test]
fn disable_mem2reg_preserves_o0_storage_and_rejects_optimized_pipelines() {
    let options = PassOptions {
        disable_mem2reg: true,
        ..PassOptions::default()
    };
    let output = run_pipeline(BRANCH_ALLOCA, "always-inline", &options).unwrap();
    assert!(output.contains("%slot = alloca"), "{output}");
    assert!(output.contains("load i32"), "{output}");
    assert!(output.contains("store i32"), "{output}");

    for pipeline in ["default<O1>", "default<O2>", "default<O3>"] {
        let error = run_pipeline(BRANCH_ALLOCA, pipeline, &options).unwrap_err();
        assert_eq!(error.kind(), jai_llvm::LlvmErrorKind::UnsupportedOption);
        let error = error.to_string();
        assert!(
            error.contains("llvm_options.disable_mem2reg=true"),
            "{error}"
        );
        assert!(
            error.contains("llvm_options.disable_mem2reg=false"),
            "{error}"
        );
        assert!(error.contains("code_gen_size_level=0"), "{error}");
    }
}

#[test]
fn codegen_defaults_keep_the_three_public_control_defaults() {
    let options = LlvmCodegenOptions::default();
    assert!(options.passes.loop_unrolling);
    assert!(!options.passes.reroll_loops);
    assert!(!options.passes.disable_mem2reg);
}

#[test]
fn optimized_pipelines_vectorize_independent_fp_lanes_without_fast_math() {
    let input = EmittedLlvmModule::without_snapshot_requirements(
        r#"
target triple = "x86_64-unknown-linux-gnu"

define void @loop_probe(ptr noalias %dst, ptr noalias readonly %src, i64 %count) {
entry:
  %empty = icmp eq i64 %count, 0
  br i1 %empty, label %exit, label %loop
loop:
  %i = phi i64 [ 0, %entry ], [ %next, %loop ]
  %p = getelementptr inbounds float, ptr %src, i64 %i
  %x = load float, ptr %p, align 4
  %value = fadd float %x, 1.0
  %q = getelementptr inbounds float, ptr %dst, i64 %i
  store float %value, ptr %q, align 4
  %next = add nuw i64 %i, 1
  %done = icmp eq i64 %next, %count
  br i1 %done, label %exit, label %loop
exit:
  ret void
}

define void @slp_probe(ptr noalias %dst, ptr noalias readonly %src) {
entry:
  %s1 = getelementptr inbounds float, ptr %src, i64 1
  %s2 = getelementptr inbounds float, ptr %src, i64 2
  %s3 = getelementptr inbounds float, ptr %src, i64 3
  %x0 = load float, ptr %src, align 4
  %x1 = load float, ptr %s1, align 4
  %x2 = load float, ptr %s2, align 4
  %x3 = load float, ptr %s3, align 4
  %y0 = fadd float %x0, 1.0
  %y1 = fadd float %x1, 1.0
  %y2 = fadd float %x2, 1.0
  %y3 = fadd float %x3, 1.0
  %d1 = getelementptr inbounds float, ptr %dst, i64 1
  %d2 = getelementptr inbounds float, ptr %dst, i64 2
  %d3 = getelementptr inbounds float, ptr %dst, i64 3
  store float %y0, ptr %dst, align 4
  store float %y1, ptr %d1, align 4
  store float %y2, ptr %d2, align 4
  store float %y3, ptr %d3, align 4
  ret void
}
"#,
    );
    let target = FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
    for optimization_level in [0u8, 2, 3] {
        let (output, _) = required_toolchain()
            .compile_ir_to_bytes_with_options(
                &input,
                &target,
                &LlvmCodegenOptions {
                    optimization_level: optimization_level.try_into().unwrap(),
                    target_cpu: Some("x86-64".into()),
                    ..LlvmCodegenOptions::default()
                },
                LlvmOutputFormat::Ir,
                &[],
            )
            .unwrap();
        let output = String::from_utf8(output).unwrap();
        let (_, slp) = output.split_once("@slp_probe(").unwrap();
        assert_eq!(
            output.contains("\nvector.body:"),
            optimization_level != 0,
            "{output}"
        );
        assert_eq!(
            slp.contains(" = fadd <4 x float>"),
            optimization_level != 0,
            "{output}"
        );
        assert!(
            !output.contains("fadd fast") && !output.contains("fadd contract"),
            "{output}"
        );
    }
}

#[test]
fn optimized_aliases_reject_each_vectorizer_disable_before_mutating_the_module() {
    let llvm = CodegenProcess::claim(CodegenMode::Normal, &[]).unwrap();
    let context = llvm.context().unwrap();
    let module = context.parse_ir(FOUR_CALL_LOOP, "loop.ll").unwrap();
    let target = TargetMachine::new(
        &llvm,
        &FrozenTarget::default(),
        "generic",
        "",
        CodeGenLevel::Default,
        jai_llvm::RelocationModel::Default,
    )
    .unwrap();
    let before = module.print_ir().unwrap();
    for (loop_vectorization, slp_vectorization, name) in [
        (false, true, "enable_loop_vectorization"),
        (true, false, "enable_slp_vectorization"),
    ] {
        let options = PassOptions {
            loop_vectorization,
            slp_vectorization,
            ..PassOptions::default()
        };
        for pipeline in ["default<O2>", "default<O3>", "always-inline,default<O2>"] {
            let error = target.run_passes(&module, pipeline, &options).unwrap_err();
            assert_eq!(error.kind(), jai_llvm::LlvmErrorKind::UnsupportedOption);
            assert!(error.to_string().contains(name), "{error}");
            assert_eq!(module.print_ir().unwrap(), before);
        }
        for pipeline in ["always-inline", "default<O1>"] {
            run_pipeline(FOUR_CALL_LOOP, pipeline, &options).unwrap();
        }
    }
}

#[test]
fn linux_x64_defaults_to_popcnt_with_explicit_v1_opt_down() {
    let input = EmittedLlvmModule::without_snapshot_requirements(
        "target triple = \"x86_64-unknown-linux-gnu\"\ndeclare i64 @llvm.ctpop.i64(i64)\ndefine i64 @count(i64 %v) {\n %n = call i64 @llvm.ctpop.i64(i64 %v)\n ret i64 %n\n}",
    );
    let target = FrozenTarget::of(jai_semantic_model::Target::LinuxX64);
    for (cpu, expected) in [
        (None, true),
        (Some("x86-64"), false),
        (Some("x86-64-v2"), true),
        (Some("x86-64-v3"), true),
    ] {
        let (bytes, _) = required_toolchain()
            .compile_ir_to_bytes_with_options(
                &input,
                &target,
                &LlvmCodegenOptions {
                    optimization_level: crate::CodeGenLevel::Default,
                    target_cpu: cpu.map(str::to_owned),
                    ..Default::default()
                },
                LlvmOutputFormat::Object,
                &[],
            )
            .unwrap();
        let object = object::File::parse(&*bytes).unwrap();
        let text = object.section_by_name(".text").unwrap().data().unwrap();
        // F3 REX.W 0F B8 is the 64-bit POPCNT opcode.
        assert_eq!(
            text.windows(4)
                .any(|s| s[0] == 0xF3 && s[1] & 0xF8 == 0x48 && s[2..] == [0x0F, 0xB8]),
            expected,
            "{cpu:?}: {text:x?}"
        );
    }
}
