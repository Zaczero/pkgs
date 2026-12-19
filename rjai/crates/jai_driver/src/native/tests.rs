use jai_semantic_model::Target;

use super::NativeBuildOptions;

#[test]
fn reusable_linux_outputs_support_pie_without_changing_custom_handoffs() {
    use jai_codegen_llvm::RelocationModel::{Default, PositionIndependent};
    use jai_link::OutputKind::{Relocatable, StaticArchive};

    for kind in [Relocatable, StaticArchive] {
        let mut options = NativeBuildOptions::new("peer");
        options.output_kind = kind;
        let relocation = |options: &NativeBuildOptions, target| {
            options.llvm_codegen_options(target, None).relocation
        };
        for target in [Target::LinuxX64, Target::LinuxArm64] {
            assert_eq!(relocation(&options, target), PositionIndependent);
        }
        assert_eq!(relocation(&options, Target::WindowsX64), Default);
        options.default_pie = false;
        assert_eq!(relocation(&options, Target::LinuxX64), PositionIndependent);
        options.external_link = true;
        assert_eq!(relocation(&options, Target::LinuxX64), Default);
    }
}

#[test]
fn direct_entry_does_not_change_other_executable_relocations() {
    use Target::{LinuxArm64, LinuxX64};
    use jai_codegen_llvm::RelocationModel::{Default, PositionIndependent};
    use jai_link::OutputKind::{Executable, PositionIndependentExecutable};

    use super::DriverNativeStartupPlan::{Direct, RuntimeSupport};

    let relocation = |kind, target, startup| {
        let mut options = NativeBuildOptions::new("image");
        options.output_kind = kind;
        options
            .llvm_codegen_options(target, Some(startup))
            .relocation
    };
    assert_eq!(
        relocation(Executable, LinuxX64, Direct),
        PositionIndependent
    );
    assert_eq!(
        relocation(Executable, LinuxX64, RuntimeSupport),
        PositionIndependent
    );
    assert_eq!(
        relocation(Executable, LinuxArm64, RuntimeSupport),
        PositionIndependent
    );
    assert_eq!(relocation(Executable, LinuxArm64, Direct), Default);
    assert_eq!(
        relocation(PositionIndependentExecutable, LinuxArm64, Direct),
        PositionIndependent
    );
}

#[test]
fn native_options_forward_the_three_llvm_controls_to_codegen() {
    let mut native = NativeBuildOptions::new("output");
    native.passes.loop_unrolling = false;
    native.passes.reroll_loops = true;
    native.passes.disable_mem2reg = true;

    let codegen = native.llvm_codegen_options(Target::LinuxX64, None);
    assert!(!codegen.passes.loop_unrolling);
    assert!(codegen.passes.reroll_loops);
    assert!(codegen.passes.disable_mem2reg);
}

#[test]
fn inline_asm_vector_requirements_reach_llvm_target_features() {
    let mut native = NativeBuildOptions::new("output");
    assert_eq!(
        native
            .llvm_codegen_options(Target::LinuxX64, None)
            .target_features,
        None
    );
    native.enable_x86_feature("AVX2");
    native.target_system_features = Some("+bmi2".into());
    assert_eq!(
        native
            .llvm_codegen_options(Target::LinuxX64, None)
            .target_features
            .as_deref(),
        Some("+avx,+avx2,+bmi2")
    );
}

#[test]
fn normalizes_logical_library_identities_for_ld() {
    jai_base::run_on_compiler_stack(|| {
        assert_eq!(
            super::link::normalize_link_library_name("libc"),
            Some("c".into())
        );
        assert_eq!(
            super::link::normalize_link_library_name("linux/libvulkan"),
            Some("vulkan".into())
        );
        assert_eq!(
            super::link::normalize_link_library_name("libvulkan.so.1"),
            None
        );
        assert_eq!(super::link::normalize_link_library_name("-lm"), None);
        assert_eq!(super::link::normalize_link_library_name("  "), None);
    });
}

#[allow(clippy::disallowed_methods, reason = "test fixture path assertions")]
mod providers;

#[test]
fn jobs_cap_the_host_plan_without_forcing_a_split() {
    let mut native = NativeBuildOptions::new("program");
    native.debug_format = Some(jai_codegen_llvm::DebugFormat::Dwarf);
    let jobs = |options: &NativeBuildOptions| {
        options
            .cgu_options(128, &options.llvm_codegen_options(Target::LinuxX64, None))
            .jobs
    };
    let host = jobs(&native);
    let uncapped = jai_base::WorkerCap::HostDefault.workers_for(4, None);
    assert_eq!(
        host,
        uncapped.min(usize::from(
            jai_session::SessionConfig::default_jobs().get()
        ))
    );
    native.codegen_jobs = std::num::NonZeroU8::new(1);
    assert_eq!(jobs(&native), 1);
    native.codegen_jobs = std::num::NonZeroU8::new(2);
    assert_eq!(jobs(&native), host.min(2));
    native.codegen_jobs = std::num::NonZeroU8::new(255);
    assert_eq!(jobs(&native), uncapped);
    native.output_llvm_ir = true;
    assert_eq!(jobs(&native), 1);
    native.output_llvm_ir = false;
    native.optimization_level = jai_codegen_llvm::CodeGenLevel::Default;
    assert_eq!(jobs(&native), 1);
}

#[test]
fn startup_preserves_stack_policy_and_target_tuning_without_optimization() {
    let mut native = NativeBuildOptions::new("output");
    assert!(native.passes.function_sections);
    native.passes.disable_redzone = true;
    native.passes.enable_frame_pointers = true;
    native.passes.verify_each = true;
    native.optimization_level = jai_codegen_llvm::CodeGenLevel::Aggressive;
    native.enable_x86_feature("AVX");
    let image = native.llvm_codegen_options(Target::LinuxX64, None);
    assert_eq!(image.passes, native.passes);
    let startup =
        super::options::startup_codegen_options(image, jai_semantic_model::TargetOs::Linux, false);
    assert_eq!(startup.target_features.as_deref(), Some("+avx"));
    assert!(!startup.is_optimized());
    assert!(!startup.passes.function_sections);
    assert!(startup.passes.disable_redzone);
    assert!(startup.passes.enable_frame_pointers);
    assert!(!startup.passes.verify_each);
    assert!(startup.passes.enable_tail_calls);
}
