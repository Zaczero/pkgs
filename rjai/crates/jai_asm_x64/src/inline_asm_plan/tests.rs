use super::*;

fn binding(slot: u32, name: &str) -> InlineAsmPlanBinding {
    InlineAsmPlanBinding {
        slot,
        name: name.to_owned(),
        class: InlineAsmRegisterClass::Gpr,
        fixed_register: None,
        value_extent: None,
    }
}

fn vector_binding(slot: u32, name: &str) -> InlineAsmPlanBinding {
    InlineAsmPlanBinding {
        slot,
        name: name.to_owned(),
        class: InlineAsmRegisterClass::Vec,
        fixed_register: None,
        value_extent: None,
    }
}

fn typed_vector_binding(slot: u32, name: &str, extent: u8) -> InlineAsmPlanBinding {
    InlineAsmPlanBinding {
        value_extent: Some(extent),
        ..vector_binding(slot, name)
    }
}

fn binding_effect(
    slot: u32,
    role: InlineAsmOperandRole,
    width_bytes: u8,
) -> InlineAsmBindingEffect {
    let full = InlineAsmByteRanges::prefix(width_bytes);
    let mut access = InlineAsmByteAccess::default();
    if role.reads() {
        access.reads = full.clone();
    }
    if role.writes() {
        access.possible_writes = full.clone();
        access.definite_writes = full;
    }
    InlineAsmBindingEffect {
        slot,
        width_bytes,
        access,
    }
}

fn gather_bindings(extent: Option<u8>) -> [InlineAsmPlanBinding; 4] {
    [
        InlineAsmPlanBinding {
            value_extent: extent,
            ..vector_binding(0, "destination")
        },
        InlineAsmPlanBinding {
            value_extent: extent,
            ..vector_binding(1, "index")
        },
        InlineAsmPlanBinding {
            value_extent: extent,
            ..vector_binding(2, "mask")
        },
        binding(3, "base"),
    ]
}

fn selected_gather_plan(extent: Option<u8>) -> InlineAsmInstructionPlan {
    select_inline_asm_plan_with_context(
        InlineAsmPlanContext {
            declared_vector_default: Some(InlineAsmVectorWidth::Ymm256),
        },
        "gatherdps",
        &["destination", "[base + index*4]", "mask"],
        &gather_bindings(extent),
    )
    .unwrap()
}

#[test]
fn selected_scalar_plan_formats_an_llvm_intel_template() {
    let plan = select_inline_asm_plan("add.q", &["value", "1"], &[binding(0, "value")]).unwrap();
    let template = plan.llvm_intel_template();
    assert!(template.starts_with("add ${0:q},"));
    assert!(template.ends_with("1"));
}

#[test]
fn selection_preserves_operand_boundaries() {
    let plan = select_inline_asm_plan("shl.q", &[" rax ", " cl "], &[]).unwrap();
    assert_eq!(plan.llvm_intel_template(), "shl rax,cl");
    assert!(select_inline_asm_plan("mov.q", &["rax, rbx"], &[]).is_err());
}

#[test]
fn llvm_template_preserves_memory_register_views_and_physical_registers() {
    let base = InlineAsmPlanBinding {
        fixed_register: Some(InlineAsmFixedRegister::B),
        ..binding(0, "base")
    };
    let bindings = [base, binding(1, "offset")];
    let plan = select_inline_asm_plan("mov.q", &["base", "[base+offset*2-8]"], &bindings).unwrap();
    assert_eq!(plan.llvm_intel_template(), "mov ${0:q},[${0:q}+${1:q}*2-8]");
    assert_eq!(plan.encode(&[Register::Rbx, Register::Rcx]).unwrap(), [
        0x48, 0x8B, 0x5C, 0x4B, 0xF8
    ],);

    let plan = select_inline_asm_plan("mov.q", &["rax", "[base+offset*2-8]"], &bindings).unwrap();
    assert_eq!(plan.llvm_intel_template(), "mov rax,[${0:q}+${1:q}*2-8]");
}

#[test]
fn selected_vector_views_format_llvm_register_modifiers() {
    let wide = typed_vector_binding(0, "value", 32);
    let xmm = select_inline_asm_plan("paddd.x", &["value", "value"], std::slice::from_ref(&wide))
        .unwrap();
    let ymm_move = select_inline_asm_plan("movdqu.y", &["value", "value"], &[wide]).unwrap();
    let ymm = selected_gather_plan(Some(32));
    assert_eq!(xmm.llvm_intel_template(), "paddd ${0:x},${0:x}");
    assert_eq!(ymm_move.llvm_intel_template(), "vmovdqu ${0:t},${0:t}");
    assert!(ymm.llvm_intel_template().contains("${0:t}"));
}

mod effects;

mod footprints;

mod selection;
