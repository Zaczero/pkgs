use super::*;

#[test]
fn scalar_definitions_publish_bank_relative_byte_footprints() {
    let plan = |mnemonic, immediate| {
        select_inline_asm_plan(mnemonic, &["value", immediate], &[binding(0, "value")]).unwrap()
    };
    for (mnemonic, immediate, operand_extent, definition_extent) in [
        ("mov.b", "0xAA", 1, 1),
        ("mov.w", "0xBBAA", 2, 2),
        ("mov.d", "0x12345678", 4, 8),
        ("mov.q", "0x1122334455667788", 8, 8),
    ] {
        let selected = plan(mnemonic, immediate);
        let effect = &selected.effects().bindings[0];
        let definition = InlineAsmByteRanges::prefix(definition_extent);
        assert_eq!(effect.width_bytes, operand_extent);
        assert!(effect.access.reads.is_empty(), "{mnemonic}");
        assert_eq!(effect.access.possible_writes, definition, "{mnemonic}");
        assert_eq!(effect.access.definite_writes, definition, "{mnemonic}");
    }
}

#[test]
fn legacy_conditional_dword_write_does_not_kill_the_qword_upper_half() {
    let plan = select_inline_asm_plan("cmovne.d", &["value", "other"], &[
        binding(0, "value"),
        binding(1, "other"),
    ])
    .unwrap();
    let value = plan
        .effects()
        .bindings
        .iter()
        .find(|effect| effect.slot == 0)
        .unwrap();

    assert_eq!(value.width_bytes, 4);
    assert_eq!(value.access.reads, InlineAsmByteRanges::prefix(4));
    assert_eq!(value.access.possible_writes, InlineAsmByteRanges::prefix(8));
    assert!(value.access.definite_writes.is_empty());
}

#[test]
fn implicit_high_byte_effects_keep_their_register_offset() {
    let accumulator = InlineAsmPlanBinding {
        fixed_register: Some(InlineAsmFixedRegister::A),
        ..binding(0, "accumulator")
    };
    let lahf = select_inline_asm_plan("lahf", &[], std::slice::from_ref(&accumulator)).unwrap();
    let sahf = select_inline_asm_plan("sahf", &[], std::slice::from_ref(&accumulator)).unwrap();
    let high_byte = InlineAsmByteRanges::from_range(1..2);

    assert_eq!(lahf.effects().bindings[0].access.possible_writes, high_byte);
    assert_eq!(lahf.effects().bindings[0].access.definite_writes, high_byte);
    assert_eq!(sahf.effects().bindings[0].access.reads, high_byte);
    assert_eq!(lahf.llvm_intel_template(), "lahf");
    assert_eq!(sahf.llvm_intel_template(), "sahf");
}

#[test]
fn clobbers_flags_matches_the_public_flag_effect_masks() {
    for (mnemonic, operands, expected) in [
        ("mov.q", &["rax", "rbx"][..], false),
        ("seto", &["rbx"][..], false),
        ("add.q", &["rax", "rbx"][..], true),
        ("and.q", &["rax", "rbx"][..], true),
        ("clc", &[][..], true),
        ("stc", &[][..], true),
    ] {
        let plan = select_inline_asm_plan(mnemonic, operands, &[]).unwrap();
        let effects = plan.effects();
        let modified = effects.flags_written
            | effects.flags_cleared
            | effects.flags_set
            | effects.flags_undefined;
        assert_eq!(plan.clobbers_flags(), expected, "{mnemonic}");
        assert_eq!(
            plan.clobbers_flags(),
            modified != RflagsBits::NONE,
            "{mnemonic}"
        );
        assert_eq!(
            plan.llvm_clobbers().iter().any(|name| name == "flags"),
            expected
        );
    }
}

#[test]
fn legacy_xmm_and_vex_xmm_writes_have_distinct_ymm_footprints() {
    let legacy = select_inline_asm_plan("movups.x", &["destination", "[base]"], &[
        typed_vector_binding(0, "destination", 32),
        binding(1, "base"),
    ])
    .unwrap();
    let vex = select_inline_asm_plan("pxor.x", &["destination", "source", "source"], &[
        typed_vector_binding(0, "destination", 32),
        typed_vector_binding(1, "source", 16),
    ])
    .unwrap();
    let legacy_effect = &legacy.effects().bindings[0];
    let vex_effect = &vex.effects().bindings[0];

    assert_eq!(legacy.code(), Code::Movups_xmm_xmmm128);
    assert!(legacy_effect.access.reads.is_empty());
    assert_eq!(
        legacy_effect.access.definite_writes,
        InlineAsmByteRanges::prefix(16)
    );
    assert_eq!(vex.code(), Code::VEX_Vpxor_xmm_xmm_xmmm128);
    assert_eq!(
        vex_effect.access.definite_writes.intersect_prefix(32),
        InlineAsmByteRanges::prefix(32)
    );
}

#[test]
fn vsib_gather_keeps_masked_destination_and_mask_dependencies() {
    let plan = selected_gather_plan(Some(32));
    for slot in [0, 2] {
        let effect = plan
            .effects()
            .bindings
            .iter()
            .find(|effect| effect.slot == slot)
            .unwrap();
        assert!(!effect.access.reads.is_empty());
        assert!(!effect.access.possible_writes.is_empty());
        assert!(effect.access.definite_writes.is_empty());
    }
}

#[test]
fn preserves_scalar_xmm_and_mixed_ymm_xmm_binding_views() {
    for (mnemonic, extent, expected_code) in [
        ("movss", 4, Code::Movss_xmm_xmmm32),
        ("movsd", 8, Code::Movsd_xmm_xmmm64),
    ] {
        let plan = select_inline_asm_plan(mnemonic, &["value", "xmm1"], &[typed_vector_binding(
            0, "value", extent,
        )])
        .unwrap();
        assert_eq!(plan.code(), expected_code);
        assert_eq!(plan.effects().bindings[0].width_bytes, 16);
    }

    let broadcast = select_inline_asm_plan("broadcastss.y", &["wide", "scalar"], &[
        typed_vector_binding(0, "wide", 32),
        typed_vector_binding(1, "scalar", 4),
    ])
    .unwrap();
    assert_eq!(broadcast.code(), Code::VEX_Vbroadcastss_ymm_xmm);
    assert_eq!(
        broadcast
            .effects()
            .bindings
            .iter()
            .map(|effect| (effect.slot, effect.width_bytes))
            .collect::<Vec<_>>(),
        [(0, 32), (1, 16)]
    );

    let extracted_lane = select_inline_asm_plan("extracti128.y", &["narrow", "wide", "0"], &[
        typed_vector_binding(0, "narrow", 16),
        typed_vector_binding(1, "wide", 32),
    ])
    .unwrap();
    assert_eq!(
        extracted_lane.code(),
        Code::VEX_Vextracti128_xmmm128_ymm_imm8
    );
    assert_eq!(
        extracted_lane
            .effects()
            .bindings
            .iter()
            .map(|effect| (effect.slot, effect.width_bytes))
            .collect::<Vec<_>>(),
        [(0, 16), (1, 32)]
    );

    let wide_with_unused_narrow = select_inline_asm_plan("pxor.y", &["wide", "wide"], &[
        typed_vector_binding(0, "unused_narrow", 4),
        typed_vector_binding(1, "wide", 32),
    ])
    .unwrap();
    assert_eq!(
        wide_with_unused_narrow.code(),
        Code::VEX_Vpxor_ymm_ymm_ymmm256
    );
    assert_eq!(
        wide_with_unused_narrow
            .effects()
            .bindings
            .iter()
            .map(|effect| effect.slot)
            .collect::<Vec<_>>(),
        [1]
    );
}

#[test]
fn binding_effect_width_covers_all_selected_operand_views() {
    let wide_binding = [typed_vector_binding(0, "value", 32)];
    let wide =
        select_inline_asm_plan("extracti128.y", &["value", "value", "0"], &wide_binding).unwrap();
    assert_eq!(wide.effects().bindings[0].width_bytes, 32);

    let error = select_inline_asm_plan("extracti128.y", &["value", "value", "0"], &[
        typed_vector_binding(0, "value", 16),
    ])
    .unwrap_err();
    assert_eq!(error.binding_slot, Some(0));
    assert_eq!(error.operand_index, Some(0));
    assert_eq!(
        error.message,
        "inline-assembly YMM form requires at least 32 bytes, but binding `value` has 16 bytes"
    );
}

#[test]
fn cpuid_instruction_uses_the_x64_baseline_feature() {
    let plan = select_inline_asm_plan("cpuid", &["leaf", "result_b", "subleaf", "result_d"], &[
        InlineAsmPlanBinding {
            fixed_register: Some(InlineAsmFixedRegister::A),
            ..binding(0, "leaf")
        },
        InlineAsmPlanBinding {
            fixed_register: Some(InlineAsmFixedRegister::B),
            ..binding(1, "result_b")
        },
        InlineAsmPlanBinding {
            fixed_register: Some(InlineAsmFixedRegister::C),
            ..binding(2, "subleaf")
        },
        InlineAsmPlanBinding {
            fixed_register: Some(InlineAsmFixedRegister::D),
            ..binding(3, "result_d")
        },
    ])
    .unwrap();

    assert_eq!(plan.code(), Code::Cpuid);
    assert_eq!(plan.effects().cpuid_features, [InlineAsmFeature::Baseline]);
}

#[test]
fn lzcnt_and_popcnt_plans_require_their_own_features() {
    let lzcnt = select_inline_asm_plan("lzcnt.q", &["destination", "source"], &[
        binding(0, "destination"),
        binding(1, "source"),
    ])
    .unwrap();
    let popcnt = select_inline_asm_plan("popcnt.q", &["destination", "source"], &[
        binding(0, "destination"),
        binding(1, "source"),
    ])
    .unwrap();

    assert_eq!(lzcnt.code(), Code::Lzcnt_r64_rm64);
    assert_eq!(lzcnt.effects().cpuid_features, [InlineAsmFeature::Lzcnt]);
    assert_eq!(InlineAsmFeature::Lzcnt.target_name(), Some("LZCNT"));
    assert_eq!(popcnt.code(), Code::Popcnt_r64_rm64);
    assert_eq!(popcnt.effects().cpuid_features, [InlineAsmFeature::Popcnt]);
    assert_eq!(InlineAsmFeature::Popcnt.target_name(), Some("POPCNT"));
    assert_eq!(
        InlineAsmFeature::parse_source_name("LZCNT"),
        Some(InlineAsmFeature::Lzcnt)
    );
    assert_eq!(
        InlineAsmFeature::parse_source_name("POPCNT"),
        Some(InlineAsmFeature::Popcnt)
    );
}

#[test]
fn supported_system_instructions_keep_their_typed_requirements() {
    for (mnemonic, operands, code, feature) in [
        (
            "syscall",
            &["rcx", "r11", "rax"][..],
            Code::Syscall,
            InlineAsmFeature::Baseline,
        ),
        ("sysret", &[][..], Code::Sysretq, InlineAsmFeature::Baseline),
        (
            "rdtsc",
            &["eax", "edx"][..],
            Code::Rdtsc,
            InlineAsmFeature::Tsc,
        ),
        (
            "rdtscp",
            &["eax", "edx", "ecx"][..],
            Code::Rdtscp,
            InlineAsmFeature::Rdtscp,
        ),
        (
            "rdfsbase",
            &["rax"][..],
            Code::Rdfsbase_r64,
            InlineAsmFeature::Fsgsbase,
        ),
        (
            "wrfsbase",
            &["r12"][..],
            Code::Wrfsbase_r64,
            InlineAsmFeature::Fsgsbase,
        ),
        (
            "rdgsbase",
            &["rax"][..],
            Code::Rdgsbase_r64,
            InlineAsmFeature::Fsgsbase,
        ),
        (
            "wrgsbase",
            &["r12"][..],
            Code::Wrgsbase_r64,
            InlineAsmFeature::Fsgsbase,
        ),
        (
            "rdpmc",
            &["eax", "edx", "ecx"][..],
            Code::Rdpmc,
            InlineAsmFeature::Rdpmc,
        ),
        (
            "serialize",
            &[][..],
            Code::Serialize,
            InlineAsmFeature::Serialize,
        ),
    ] {
        let plan = select_inline_asm_plan(mnemonic, operands, &[]).unwrap();

        assert_eq!(plan.code(), code, "{mnemonic}");
        assert_eq!(plan.effects().cpuid_features, [feature], "{mnemonic}");
        if feature != InlineAsmFeature::Baseline {
            let name = feature.source_name().unwrap();
            assert_eq!(feature.target_name(), Some(name), "{mnemonic}");
            assert_eq!(
                InlineAsmFeature::parse_source_name(name),
                Some(feature),
                "{mnemonic}"
            );
        }
    }
}

#[test]
fn syscall_keeps_the_fixed_prefix_and_transports_caller_pinned_abi_registers() {
    use InlineAsmFixedRegister as Fixed;
    use InlineAsmOperandRole::{Def, UseDef};

    use crate::ExtendedGpr;
    assert_eq!(
        InlineAsmFeature::parse_source_name("SYSCALL_SYSRET"),
        Some(InlineAsmFeature::Baseline)
    );
    let bindings = [
        ("c", Fixed::C),
        ("_11", Fixed::Gpr(ExtendedGpr::R11)),
        ("number", Fixed::A),
        ("arg", Fixed::B),
        ("result", Fixed::Gpr(ExtendedGpr::R8)),
    ]
    .into_iter()
    .enumerate()
    .map(|(slot, (name, register))| InlineAsmPlanBinding {
        fixed_register: Some(register),
        ..binding(slot as u32, name)
    })
    .collect::<Vec<_>>();
    let plan = select_inline_asm_plan(
        "syscall",
        &["c", "_11", "number", "arg", "result"],
        &bindings,
    )
    .unwrap();
    assert_eq!(plan.llvm_intel_template(), "syscall");
    assert_eq!(plan.effects().bindings, [
        binding_effect(0, Def, 8),
        binding_effect(1, Def, 8),
        binding_effect(2, UseDef, 8),
        binding_effect(3, UseDef, 8),
        binding_effect(4, UseDef, 8)
    ]);
    let bare = select_inline_asm_plan("syscall", &[], &[]).unwrap();
    let implicit = bare.llvm_clobbers();
    for reg in ["rcx", "r11"] {
        assert!(implicit.iter().any(|name| name == reg), "{implicit:?}");
    }
    let raw = select_inline_asm_plan("syscall", &["c", "_11", "a", "r13"], &[]).unwrap();
    let clobbers = raw.llvm_clobbers();
    for reg in ["rcx", "r11", "rax", "r13"] {
        assert!(clobbers.iter().any(|name| name == reg), "{clobbers:?}");
    }
}

#[test]
fn syscall_rejects_bad_prefix_or_ambiguous_abi_registers() {
    for (operands, index) in [
        (["c", "_11", "b", "r9"], 2),
        (["c", "_11", "a", "unbound"], 3),
        (["c", "_11", "a", "xmm1"], 3),
        (["c", "_11", "a", "rcx"], 3),
    ] {
        let error =
            select_inline_asm_plan("syscall", &operands, &[binding(0, "unbound")]).unwrap_err();
        assert_eq!(error.operand_index, Some(index), "{error:?}");
    }
}
