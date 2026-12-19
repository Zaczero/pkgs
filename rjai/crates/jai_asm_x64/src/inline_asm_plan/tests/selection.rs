use super::*;

#[test]
fn selected_form_survives_physical_register_assignment() {
    let plan = select_inline_asm_plan("mov.q", &["destination", "7"], &[binding(0, "destination")])
        .unwrap();

    assert_eq!(plan.code(), Code::Mov_r64_imm64);
    assert_eq!(plan.encode(&[Register::Rax]).unwrap(), [
        0x48, 0xB8, 7, 0, 0, 0, 0, 0, 0, 0
    ]);
    assert_eq!(plan.encode(&[Register::Rdx]).unwrap(), [
        0x48, 0xBA, 7, 0, 0, 0, 0, 0, 0, 0
    ]);
    assert_eq!(plan.effects().bindings, [binding_effect(
        0,
        InlineAsmOperandRole::Def,
        8
    )]);
}

#[test]
fn memory_address_binding_is_instantiated_without_reselection() {
    let plan = select_inline_asm_plan("mov.q", &["destination", "[address]"], &[
        binding(0, "destination"),
        binding(1, "address"),
    ])
    .unwrap();

    assert_eq!(plan.code(), Code::Mov_r64_rm64);
    assert_eq!(plan.encode(&[Register::Rax, Register::Rcx]).unwrap(), [
        0x48, 0x8B, 0x01
    ]);
    assert_eq!(plan.encode(&[Register::Rdx, Register::R8]).unwrap(), [
        0x49, 0x8B, 0x10
    ]);
    assert_eq!(plan.effects().bindings, [
        binding_effect(0, InlineAsmOperandRole::Def, 8),
        binding_effect(1, InlineAsmOperandRole::Use, 8),
    ]);
}

#[test]
fn named_shift_count_selects_and_pins_legacy_cl_form() {
    let plan = select_inline_asm_plan("shl.q", &["value", "count"], &[
        binding(0, "value"),
        binding(1, "count"),
    ])
    .unwrap();

    assert_eq!(plan.code(), Code::Shl_rm64_CL);
    assert!(
        plan.binding_constraints()
            .contains(&InlineAsmBindingConstraint {
                slot: 1,
                fixed_register: InlineAsmFixedRegister::C,
                operand_index: Some(1),
            })
    );
    assert_eq!(plan.effects().bindings, [
        binding_effect(0, InlineAsmOperandRole::UseDef, 8),
        binding_effect(1, InlineAsmOperandRole::Use, 1),
    ]);
}

#[test]
fn named_shift_count_reports_a_conflicting_pin_at_its_operand() {
    let mut count = binding(1, "count");
    count.fixed_register = Some(InlineAsmFixedRegister::B);
    let error = select_inline_asm_plan("shl.q", &["value", "count"], &[binding(0, "value"), count])
        .unwrap_err();

    assert_eq!(error.operand_index, Some(1));
    assert_eq!(error.binding_slot, Some(1));
    assert!(error.message.contains("count"));
    assert!(error.message.contains("cl"));
}

#[test]
fn numeric_256_suffix_selects_the_ymm_form() {
    let bindings = [
        vector_binding(0, "destination"),
        vector_binding(1, "source"),
    ];
    let y = select_inline_asm_plan("pxor.y", &["destination", "source"], &bindings).unwrap();
    let numeric =
        select_inline_asm_plan("pxor.256", &["destination", "source"], &bindings).unwrap();

    assert_eq!(y.code(), Code::VEX_Vpxor_ymm_ymm_ymmm256);
    assert_eq!(numeric.code(), y.code());
}

#[test]
fn explicit_vector_shift_source_selects_three_operand_vex_form() {
    let bindings = [
        vector_binding(0, "destination"),
        vector_binding(1, "source"),
    ];
    let plan =
        select_inline_asm_plan("psraw.y", &["destination", "source", "6"], &bindings).unwrap();

    assert_eq!(plan.code(), Code::VEX_Vpsraw_ymm_ymm_imm8);
}

#[test]
fn widthless_vector_forms_use_typed_width_before_declared_scratch_default() {
    let scratch = [
        vector_binding(0, "destination"),
        vector_binding(1, "source"),
    ];
    let xmm = select_inline_asm_plan("pxor", &["destination", "source"], &scratch).unwrap();
    let declared_ymm = select_inline_asm_plan_with_context(
        InlineAsmPlanContext {
            declared_vector_default: Some(InlineAsmVectorWidth::Ymm256),
        },
        "pxor",
        &["destination", "source"],
        &scratch,
    )
    .unwrap();
    let typed_xmm = select_inline_asm_plan_with_context(
        InlineAsmPlanContext {
            declared_vector_default: Some(InlineAsmVectorWidth::Ymm256),
        },
        "pxor",
        &["destination", "source"],
        &[
            typed_vector_binding(0, "destination", 16),
            typed_vector_binding(1, "source", 16),
        ],
    )
    .unwrap();

    assert_eq!(xmm.code(), Code::Pxor_xmm_xmmm128);
    assert_eq!(declared_ymm.code(), Code::VEX_Vpxor_ymm_ymm_ymmm256);
    assert_eq!(typed_xmm.code(), Code::Pxor_xmm_xmmm128);
}

#[test]
fn rejects_narrow_typed_bindings_in_selected_ymm_views() {
    let assert_rejected = |result: Result<InlineAsmInstructionPlan, InlineAsmPlanError>,
                           name: &str,
                           extent: u8,
                           slot: u32,
                           operand_index: usize| {
        let error = result.unwrap_err();
        assert_eq!(error.binding_slot, Some(slot));
        assert_eq!(error.operand_index, Some(operand_index));
        assert_eq!(
            error.message,
            format!(
                "inline-assembly YMM form requires at least 32 bytes, but binding `{name}` has {extent} bytes"
            )
        );
    };

    for (mnemonic, extent) in [("addps", 4), ("addpd", 8)] {
        let two_operand_bindings = [
            typed_vector_binding(0, "narrow", extent),
            typed_vector_binding(1, "wide", 32),
        ];
        let two_operands = ["narrow", "wide"];
        assert_rejected(
            select_inline_asm_plan(mnemonic, &two_operands, &two_operand_bindings),
            "narrow",
            extent,
            0,
            0,
        );
        assert_rejected(
            select_inline_asm_plan(
                &format!("{mnemonic}.y"),
                &two_operands,
                &two_operand_bindings,
            ),
            "narrow",
            extent,
            0,
            0,
        );

        let three_operand_bindings = [
            typed_vector_binding(0, "destination", 32),
            typed_vector_binding(1, "narrow", extent),
            typed_vector_binding(2, "wide", 32),
        ];
        let three_operands = ["destination", "narrow", "wide"];
        assert_rejected(
            select_inline_asm_plan(mnemonic, &three_operands, &three_operand_bindings),
            "narrow",
            extent,
            1,
            1,
        );
        assert_rejected(
            select_inline_asm_plan(
                &format!("{mnemonic}.y"),
                &three_operands,
                &three_operand_bindings,
            ),
            "narrow",
            extent,
            1,
            1,
        );

        let physical_ymm_bindings = [typed_vector_binding(0, "narrow", extent)];
        assert_rejected(
            select_inline_asm_plan(mnemonic, &["narrow", "ymm1"], &physical_ymm_bindings),
            "narrow",
            extent,
            0,
            0,
        );
    }
}

#[test]
fn gather_plan_uses_selected_views_for_extents_and_uniqueness() {
    let xmm = selected_gather_plan(Some(16));
    let ymm = selected_gather_plan(Some(32));
    let scratch_ymm = selected_gather_plan(None);

    assert_eq!(xmm.code(), Code::VEX_Vgatherdps_xmm_vm32x_xmm);
    assert_eq!(ymm.code(), Code::VEX_Vgatherdps_ymm_vm32y_ymm);
    assert_eq!(scratch_ymm.code(), Code::VEX_Vgatherdps_ymm_vm32y_ymm);
    assert_eq!(xmm.effects().bindings, [
        InlineAsmBindingEffect {
            slot: 0,
            width_bytes: 16,
            access: InlineAsmByteAccess {
                reads: InlineAsmByteRanges::prefix(16),
                possible_writes: InlineAsmByteRanges::from_range(0..64),
                definite_writes: InlineAsmByteRanges::empty(),
            },
        },
        InlineAsmBindingEffect {
            slot: 1,
            width_bytes: 16,
            access: InlineAsmByteAccess {
                reads: InlineAsmByteRanges::prefix(16),
                possible_writes: InlineAsmByteRanges::empty(),
                definite_writes: InlineAsmByteRanges::empty(),
            },
        },
        InlineAsmBindingEffect {
            slot: 2,
            width_bytes: 16,
            access: InlineAsmByteAccess {
                reads: InlineAsmByteRanges::prefix(16),
                possible_writes: InlineAsmByteRanges::from_range(0..64),
                definite_writes: InlineAsmByteRanges::empty(),
            },
        },
        binding_effect(3, InlineAsmOperandRole::Use, 8),
    ]);
    assert_eq!(
        ymm.effects()
            .bindings
            .iter()
            .map(|effect| effect.width_bytes)
            .collect::<Vec<_>>(),
        [32, 32, 32, 8]
    );
    assert_eq!(scratch_ymm.unique_binding_pairs(), [(0, 1), (0, 2), (1, 2)]);
}

#[test]
fn gather_instantiation_preserves_xmm_ymm_views_and_register_permutations() {
    for (extent, expected_code, expected_view) in [
        (Some(16), Code::VEX_Vgatherdps_xmm_vm32x_xmm, false),
        (Some(32), Code::VEX_Vgatherdps_ymm_vm32y_ymm, true),
    ] {
        let plan = selected_gather_plan(extent);
        let bytes = plan
            .encode(&[
                Register::Xmm(2),
                Register::Xmm(3),
                Register::Xmm(1),
                Register::Rax,
            ])
            .unwrap();
        let mut decoder = iced_x86::Decoder::with_ip(64, &bytes, 0, iced_x86::DecoderOptions::NONE);
        let instruction = decoder.decode();

        assert_eq!(instruction.code(), expected_code);
        assert_eq!(instruction.op_register(0).number(), 2);
        assert_eq!(instruction.memory_index().number(), 3);
        assert_eq!(instruction.op_register(2).number(), 1);
        assert_eq!(instruction.op_register(0).is_ymm(), expected_view);
        assert_eq!(instruction.memory_index().is_ymm(), expected_view);
        assert_eq!(instruction.op_register(2).is_ymm(), expected_view);
        assert!(!decoder.can_decode());
    }
}

#[test]
fn gather_rejects_duplicate_logical_and_physical_vector_banks() {
    let duplicate = select_inline_asm_plan_with_context(
        InlineAsmPlanContext {
            declared_vector_default: Some(InlineAsmVectorWidth::Ymm256),
        },
        "gatherdps",
        &["destination", "[base + destination*4]", "mask"],
        &[
            vector_binding(0, "destination"),
            vector_binding(1, "mask"),
            binding(2, "base"),
        ],
    )
    .unwrap_err();
    assert_eq!(duplicate.operand_index, Some(1));
    assert_eq!(duplicate.binding_slot, Some(0));
    assert!(
        duplicate
            .message
            .contains("distinct vector register numbers")
    );

    let physical_index = select_inline_asm_plan_with_context(
        InlineAsmPlanContext {
            declared_vector_default: Some(InlineAsmVectorWidth::Ymm256),
        },
        "gatherdps",
        &["destination", "[base + ymm2*4]", "mask"],
        &[
            InlineAsmPlanBinding {
                fixed_register: Some(InlineAsmFixedRegister::Vec(2)),
                ..vector_binding(0, "destination")
            },
            vector_binding(1, "mask"),
            binding(2, "base"),
        ],
    )
    .unwrap_err();
    assert_eq!(physical_index.operand_index, Some(1));
    assert_eq!(physical_index.binding_slot, Some(0));

    let aliased_assignment = selected_gather_plan(Some(32))
        .encode(&[
            Register::Xmm(2),
            Register::Xmm(2),
            Register::Xmm(1),
            Register::Rax,
        ])
        .unwrap_err();
    assert!(matches!(
        aliased_assignment,
        EncodingError::InvalidRegisterConstraint {
            operand_index: 1,
            ..
        }
    ));
}

#[test]
fn physical_vector_register_view_selects_widthless_form() {
    let xmm = select_inline_asm_plan("pxor", &["xmm0", "xmm1"], &[]).unwrap();
    let ymm = select_inline_asm_plan("pxor", &["ymm0", "ymm1"], &[]).unwrap();

    assert_eq!(xmm.code(), Code::Pxor_xmm_xmmm128);
    assert_eq!(ymm.code(), Code::VEX_Vpxor_ymm_ymm_ymmm256);
}

#[test]
fn explicit_and_typed_vector_widths_constrain_selected_form() {
    let bindings = [
        typed_vector_binding(0, "destination", 32),
        typed_vector_binding(1, "source", 32),
    ];
    let narrow_explicit =
        select_inline_asm_plan("pxor.x", &["destination", "source"], &bindings).unwrap();
    assert_eq!(narrow_explicit.code(), Code::Pxor_xmm_xmmm128);

    let short_typed = [
        typed_vector_binding(0, "destination", 16),
        typed_vector_binding(1, "source", 16),
    ];
    let error =
        select_inline_asm_plan("pxor.y", &["destination", "source"], &short_typed).unwrap_err();
    assert_eq!(error.operand_index, Some(0));
    assert!(error.message.contains("at least 32 bytes"));

    let error = select_inline_asm_plan("pxor.x", &["ymm0", "ymm1"], &[]).unwrap_err();
    assert_eq!(error.operand_index, Some(0));
    assert_eq!(error.binding_slot, None);
    assert_eq!(
        error.message,
        "inline-assembly operand register view conflicts with the explicit `.x` width"
    );

    let error = select_inline_asm_plan("pxor", &["narrow", "wide"], &[
        typed_vector_binding(0, "narrow", 16),
        typed_vector_binding(1, "wide", 32),
    ])
    .unwrap_err();
    assert_eq!(error.operand_index, Some(1));
    assert_eq!(error.binding_slot, Some(1));
    assert_eq!(
        error.message,
        "inline-assembly vector width conflicts with typed `wide` binding"
    );
}

#[test]
fn broadcast_width_comes_only_from_the_destination() {
    for (name, wide, narrow, memory) in [
        (
            "pbroadcastb",
            Code::VEX_Vpbroadcastb_ymm_xmmm8,
            Code::VEX_Vpbroadcastb_xmm_xmmm8,
            Code::VEX_Vpbroadcastb_ymm_xmmm8,
        ),
        (
            "pbroadcastw",
            Code::VEX_Vpbroadcastw_ymm_xmmm16,
            Code::VEX_Vpbroadcastw_xmm_xmmm16,
            Code::VEX_Vpbroadcastw_ymm_xmmm16,
        ),
        (
            "pbroadcastd",
            Code::VEX_Vpbroadcastd_ymm_xmmm32,
            Code::VEX_Vpbroadcastd_xmm_xmmm32,
            Code::VEX_Vpbroadcastd_ymm_xmmm32,
        ),
        (
            "broadcastss",
            Code::VEX_Vbroadcastss_ymm_xmm,
            Code::VEX_Vbroadcastss_xmm_xmm,
            Code::VEX_Vbroadcastss_ymm_m32,
        ),
    ] {
        assert_eq!(
            crate::inline_asm_implicit_binding_class(name, 0),
            InlineAsmRegisterClass::Vec
        );
        let operands = ["dst", "seed"];
        let mut bindings = [
            typed_vector_binding(0, "dst", 32),
            typed_vector_binding(1, "seed", 16),
        ];
        let plan = select_inline_asm_plan(name, &operands, &bindings).unwrap();
        assert_eq!(plan.code(), wide);
        assert_eq!(plan.effects().bindings[0].width_bytes, 32);
        assert_eq!(plan.effects().bindings[1].width_bytes, 16);
        bindings[0] = vector_binding(0, "dst");
        let context = InlineAsmPlanContext {
            declared_vector_default: Some(InlineAsmVectorWidth::Ymm256),
        };
        assert_eq!(
            select_inline_asm_plan_with_context(context, name, &operands, &bindings)
                .unwrap()
                .code(),
            wide
        );
        bindings[0] = typed_vector_binding(0, "dst", 16);
        bindings[1] = typed_vector_binding(1, "seed", 32);
        assert_eq!(
            select_inline_asm_plan(name, &operands, &bindings)
                .unwrap()
                .code(),
            narrow
        );
        assert_eq!(
            select_inline_asm_plan(name, &["ymm0", "xmm1"], &[])
                .unwrap()
                .code(),
            wide
        );
        assert_eq!(
            select_inline_asm_plan(name, &["ymm0", "[rax]"], &[])
                .unwrap()
                .code(),
            memory
        );
        for (suffix, args) in [
            (".y", ["ymm0", "ymm1"]),
            ("", ["xmm0", "ymm1"]),
            (".y", ["xmm0", "xmm1"]),
            (".x", ["ymm0", "xmm1"]),
            (".z", ["xmm0", "xmm1"]),
            (".y", ["ymm0", "rax"]),
        ] {
            assert!(
                select_inline_asm_plan(&format!("{name}{suffix}"), &args, &[]).is_err(),
                "{name}{suffix} {args:?}"
            );
        }
    }
    let plan = select_inline_asm_plan("pbroadcastb.y", &["dst", "xmm1"], &[vector_binding(
        0, "dst",
    )])
    .unwrap();
    assert_eq!(plan.encode(&[Register::Xmm(0)]).unwrap(), [
        0xC4, 0xE2, 0x7D, 0x78, 0xC1
    ]);
    assert!(select_inline_asm_plan("pxor.y", &["ymm0", "xmm1"], &[]).is_err());
}

#[test]
fn extract_lane_uses_fixed_output_and_input_views() {
    let bindings = [
        typed_vector_binding(0, "dst", 16),
        typed_vector_binding(1, "src", 32),
    ];
    let expected = [0xC4, 0xE3, 0x7D, 0x39, 0xC8, 1];
    for name in ["extracti128", "extracti128.y", "EXTRACTI128.256"] {
        assert_eq!(
            crate::inline_asm_implicit_binding_class(name, 0),
            InlineAsmRegisterClass::Vec
        );
        let plan = select_inline_asm_plan(name, &["dst", "src", "1"], &bindings).unwrap();
        assert_eq!(
            plan.encode(&[Register::Xmm(0), Register::Xmm(1)]).unwrap(),
            expected
        );
        let physical = select_inline_asm_plan(name, &["xmm0", "ymm1", "1"], &[]).unwrap();
        assert_eq!(physical.encode(&[]).unwrap(), expected);
        let memory = select_inline_asm_plan(name, &["[rax]", "ymm1", "1"], &[]).unwrap();
        assert_eq!(memory.encode(&[]).unwrap(), [
            0xC4, 0xE3, 0x7D, 0x39, 0x08, 1
        ]);
        for args in [["ymm0", "ymm1", "1"], ["xmm0", "xmm1", "1"], [
            "[rax]", "xmm1", "1",
        ]] {
            assert!(
                select_inline_asm_plan(name, &args, &[]).is_err(),
                "{name} {args:?}"
            );
        }
    }
    for name in ["extracti128.x", "extracti128.128", "extracti128.z"] {
        assert!(select_inline_asm_plan(name, &["dst", "src", "1"], &bindings).is_err());
    }
    let short =
        select_inline_asm_plan("extracti128", &["[rax]", "dst", "1"], &bindings).unwrap_err();
    assert_eq!(short.binding_slot, Some(0));
}

#[test]
fn fixed_vector_forms_reject_reinterpreted_registers() {
    for (name, args, wrong) in [
        ("perm2i128", "ymm0, ymm1, ymm2, 0", "ymm0, ymm1, xmm2, 0"),
        ("pinsrb.x", "xmm0, rax, 1", "ymm0, rax, 1"),
        ("pextrd", "[rax], xmm1, 0", "[rax], ymm1, 0"),
        ("movss", "xmm0, [rax]", "ymm0, [rax]"),
    ] {
        crate::encode_inline_asm_statement(name, args, &[]).unwrap();
        assert!(
            crate::encode_inline_asm_statement(name, wrong, &[]).is_err(),
            "{name} {wrong}"
        );
    }
    assert!(select_inline_asm_plan("perm2i128.x", &["ymm0", "ymm1", "ymm2", "1"], &[]).is_err());
    assert!(select_inline_asm_plan("pextrd.y", &["rax", "ymm1", "1"], &[]).is_err());
}

#[test]
fn mixed_vector_forms_default_scratch_classes_by_operand() {
    use InlineAsmRegisterClass::{Gpr, Vec};
    for (name, classes) in [
        ("pmovmskb", [Gpr, Vec]),
        ("pmovmskb.x", [Gpr, Vec]),
        ("PMOVMSKB.Y", [Gpr, Vec]),
        ("pextrd.x", [Gpr, Vec]),
        ("pinsrb", [Vec, Gpr]),
        ("movdqa.x", [Vec, Vec]),
    ] {
        assert_eq!(
            classes,
            [0, 1].map(|i| crate::inline_asm_implicit_binding_class(name, i)),
            "{name}"
        );
    }
    let name = "pmovmskb.x";
    let operands = ["bitmap", "input"];
    let mut bindings = [binding(0, operands[0]), vector_binding(1, operands[1])];
    for (index, binding) in bindings.iter_mut().enumerate() {
        binding.class = crate::inline_asm_implicit_binding_class(name, index);
    }
    let plan = select_inline_asm_plan(name, &operands, &bindings).unwrap();
    assert_eq!(plan.code(), Code::Pmovmskb_r32_xmm);
    assert_eq!(plan.encode(&[Register::Rax, Register::Xmm(1)]).unwrap(), [
        0x66, 0x0F, 0xD7, 0xC1
    ]);
    assert_eq!(
        plan.effects().bindings[0].access.definite_writes,
        InlineAsmByteRanges::prefix(8)
    );
    bindings[0].class = Vec;
    assert!(select_inline_asm_plan(name, &operands, &bindings).is_err());
}
