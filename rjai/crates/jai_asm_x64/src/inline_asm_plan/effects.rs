use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
/// Selected operand view and exact byte-access facts for one binding.
pub struct InlineAsmBindingEffect {
    pub slot: u32,
    /// Selected instruction operand view in bytes, not its definition footprint.
    pub width_bytes: u8,
    /// Read and write ranges derived from the selected instruction.
    pub access: InlineAsmByteAccess,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InlineAsmRegisterEffect {
    pub register: IcedRegister,
    pub role: InlineAsmOperandRole,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InlineAsmInstructionEffects {
    pub bindings: Vec<InlineAsmBindingEffect>,
    pub registers: Vec<InlineAsmRegisterEffect>,
    pub cpuid_features: Vec<InlineAsmFeature>,
    pub flags_read: u32,
    pub flags_written: u32,
    pub flags_cleared: u32,
    pub flags_set: u32,
    pub flags_undefined: u32,
    pub privileged: bool,
}

pub(super) fn instruction_uses_implicit_register(
    instruction: Instruction,
    register: IcedRegister,
) -> bool {
    let explicitly_used =
        (0..instruction.op_count()).any(|operand| match instruction.op_kind(operand) {
            OpKind::Register => same_register_bank(instruction.op_register(operand), register),
            OpKind::Memory => {
                same_register_bank(instruction.memory_base(), register)
                    || same_register_bank(instruction.memory_index(), register)
            },
            _ => false,
        });
    if explicitly_used {
        return false;
    }
    let mut factory = InstructionInfoFactory::new();
    factory
        .info(&instruction)
        .used_registers()
        .iter()
        .any(|used| same_register_bank(used.register(), register))
}

pub(super) fn fixed_operand_effects(
    mnemonic: &str,
    operands: &[&str],
    bindings: &[InlineAsmPlanBinding],
    constraints: &[InlineAsmBindingConstraint],
) -> Result<(Vec<InlineAsmBindingEffect>, Vec<InlineAsmRegisterEffect>), InlineAsmPlanError> {
    let Some(instruction) = crate::inline_asm_fixed_instruction(mnemonic) else {
        return Ok((Vec::new(), Vec::new()));
    };
    let Some(form) = instruction.form(operands.len()) else {
        return Ok((Vec::new(), Vec::new()));
    };
    let mut binding_effects = Vec::new();
    let mut register_effects = Vec::new();
    for (index, operand) in operands.iter().enumerate() {
        let operand = operand.trim();
        let binding = bindings
            .iter()
            .find(|binding| operand.trim_end_matches(':') == binding.name);
        let register = if let Some(binding) = binding {
            constraints
                .iter()
                .find(|constraint| constraint.slot == binding.slot)
                .map(|constraint| Register::from(constraint.fixed_register))
        } else {
            inline_asm_register(operand)
        };
        let error = |message| InlineAsmPlanError {
            operand_index: Some(index),
            binding_slot: binding.map(|binding| binding.slot),
            message,
        };
        let (register, role) = if index >= form.operand_count {
            // Jai's syscall ABI tail has no input/output separator. Carry each
            // pinned value both ways instead of assuming the host's syscall ABI.
            let reg = register
                .ok_or_else(|| error("syscall ABI operands require a pinned GPR".into()))?;
            (reg, InlineAsmOperandRole::UseDef)
        } else if let Some(spec) = form.operand(index, binding.is_some() || register.is_some()) {
            let expected = Register::from(spec.register);
            if register != Some(expected) {
                return Err(error(format!(
                    "inline-assembly `{}` operand {} must use `{}`",
                    instruction.mnemonic,
                    index + 1,
                    spec.register
                )));
            }
            (expected, spec.role)
        } else {
            continue;
        };
        if let Some(binding) = binding {
            let width_bytes = if matches!(register, Register::Xmm(_)) {
                16
            } else {
                8
            };
            binding_effects.push(InlineAsmBindingEffect {
                slot: binding.slot,
                width_bytes,
                access: access_for_role(role, width_bytes),
            });
        } else if let Ok(register) = iced_register(register) {
            register_effects.push(InlineAsmRegisterEffect { register, role });
        }
    }
    Ok((binding_effects, register_effects))
}

pub(super) fn instruction_effects(
    instruction: Instruction,
    bindings: &[BindingRegister],
) -> InlineAsmInstructionEffects {
    let mut factory = InstructionInfoFactory::new();
    let info = factory.info(&instruction);
    let mut binding_effects = Vec::<InlineAsmBindingEffect>::new();
    let mut register_effects = Vec::<InlineAsmRegisterEffect>::new();
    // A masked or VSIB effect can expose a wide write for bytes that are not
    // overwritten on every path.
    let conditional_write =
        instruction.is_vsib() || (instruction.has_op_mask() && instruction.merging_masking());
    for used in info.used_registers() {
        let role = role_from_access(used.access());
        let Some(range) = register_byte_range(used.register()) else {
            continue;
        };
        let access = access_for_instruction_register(used.access(), range, !conditional_write);
        let matching = bindings
            .iter()
            .filter(|binding| {
                same_register_bank(
                    used.register(),
                    iced_register(binding.placeholder).unwrap_or(IcedRegister::None),
                )
            })
            .collect::<Vec<_>>();
        if matching.is_empty() {
            register_effects.push(InlineAsmRegisterEffect {
                register: used.register(),
                role,
            });
        } else {
            for binding in matching {
                let effect = InlineAsmBindingEffect {
                    slot: binding.slot,
                    width_bytes: binding_view_width(instruction, binding.placeholder)
                        .unwrap_or(used.register().size() as u8),
                    access: access.clone(),
                };
                if let Some(existing) = binding_effects
                    .iter_mut()
                    .find(|existing| existing.slot == effect.slot)
                {
                    existing.access.merge(&effect.access);
                    existing.width_bytes = existing.width_bytes.max(effect.width_bytes);
                } else {
                    binding_effects.push(effect);
                }
            }
        }
    }
    binding_effects.sort_by_key(|effect| effect.slot);
    if instruction.encoding() == iced_x86::EncodingKind::Legacy {
        for effect in &mut binding_effects {
            let Some(binding) = bindings.iter().find(|binding| binding.slot == effect.slot) else {
                continue;
            };
            if matches!(binding.placeholder, Register::Xmm(_)) || effect.access.reads.is_empty() {
                continue;
            }
            let Some(view) = binding_view_range(instruction, binding.placeholder) else {
                continue;
            };
            let view = InlineAsmByteRanges::from_range(view);
            if !effect.access.definite_writes.subtract(&view).is_empty() {
                // Legacy 32-bit conditional writes can be reported as a
                // widened R64 write plus a narrow read. Without a definite
                // write fact, preserve every demanded byte conservatively.
                effect.access.definite_writes = InlineAsmByteRanges::empty();
            }
        }
    }
    InlineAsmInstructionEffects {
        bindings: binding_effects,
        registers: register_effects,
        cpuid_features: instruction
            .cpuid_features()
            .iter()
            .copied()
            .map(InlineAsmFeature::from_cpuid)
            .collect(),
        flags_read: instruction.rflags_read(),
        flags_written: instruction.rflags_written(),
        flags_cleared: instruction.rflags_cleared(),
        flags_set: instruction.rflags_set(),
        flags_undefined: instruction.rflags_undefined(),
        privileged: instruction.is_privileged(),
    }
}

pub(super) fn access_for_instruction_register(
    access: OpAccess,
    range: Range<u8>,
    definite_write: bool,
) -> InlineAsmByteAccess {
    let mut effect = InlineAsmByteAccess::default();
    match access {
        OpAccess::None | OpAccess::Read | OpAccess::CondRead | OpAccess::NoMemAccess => {
            effect.reads.insert(range);
        },
        OpAccess::Write => {
            effect.possible_writes.insert(range.clone());
            if definite_write {
                effect.definite_writes.insert(range);
            }
        },
        OpAccess::CondWrite => {
            effect.possible_writes.insert(range);
        },
        OpAccess::ReadWrite => {
            effect.reads.insert(range.clone());
            effect.possible_writes.insert(range.clone());
            if definite_write {
                effect.definite_writes.insert(range);
            }
        },
        OpAccess::ReadCondWrite => {
            effect.reads.insert(range.clone());
            effect.possible_writes.insert(range);
        },
    }
    effect
}

pub(super) fn access_for_role(role: InlineAsmOperandRole, width_bytes: u8) -> InlineAsmByteAccess {
    let full = InlineAsmByteRanges::prefix(width_bytes);
    let mut effect = InlineAsmByteAccess::default();
    if role.reads() {
        effect.reads = full.clone();
    }
    if role.writes() {
        effect.possible_writes = full.clone();
        effect.definite_writes = full;
    }
    effect
}

pub(super) fn role_from_access(access: OpAccess) -> InlineAsmOperandRole {
    match access {
        OpAccess::None | OpAccess::Read | OpAccess::CondRead | OpAccess::NoMemAccess => {
            InlineAsmOperandRole::Use
        },
        OpAccess::Write | OpAccess::CondWrite => InlineAsmOperandRole::Def,
        OpAccess::ReadWrite | OpAccess::ReadCondWrite => InlineAsmOperandRole::UseDef,
    }
}

pub(super) fn combine_roles(
    first: InlineAsmOperandRole,
    second: InlineAsmOperandRole,
) -> InlineAsmOperandRole {
    match (first, second) {
        (InlineAsmOperandRole::Use, InlineAsmOperandRole::Use) => InlineAsmOperandRole::Use,
        (InlineAsmOperandRole::Def, InlineAsmOperandRole::Def) => InlineAsmOperandRole::Def,
        _ => InlineAsmOperandRole::UseDef,
    }
}

impl InlineAsmBindingEffect {
    pub fn role(&self) -> InlineAsmOperandRole {
        self.access.role()
    }
}
