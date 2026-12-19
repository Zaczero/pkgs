use super::*;

pub fn select_inline_asm_plan(
    mnemonic: &str,
    operands: &[&str],
    bindings: &[InlineAsmPlanBinding],
) -> Result<InlineAsmInstructionPlan, InlineAsmPlanError> {
    select_inline_asm_plan_with_context(
        InlineAsmPlanContext::default(),
        mnemonic,
        operands,
        bindings,
    )
}

pub fn select_inline_asm_plan_with_context(
    context: InlineAsmPlanContext,
    mnemonic: &str,
    operands: &[&str],
    bindings: &[InlineAsmPlanBinding],
) -> Result<InlineAsmInstructionPlan, InlineAsmPlanError> {
    let vector_width = resolve_vector_width(context, mnemonic, operands, bindings)?;
    let mut constraints = bindings
        .iter()
        .filter_map(|binding| {
            binding
                .fixed_register
                .map(|fixed_register| InlineAsmBindingConstraint {
                    slot: binding.slot,
                    fixed_register,
                    operand_index: None,
                })
        })
        .collect::<Vec<_>>();
    if let Some((operand_index, binding)) = named_cl_count_operand(mnemonic, operands, bindings) {
        match binding.fixed_register {
            Some(register) if register != InlineAsmFixedRegister::C => {
                return Err(InlineAsmPlanError {
                    operand_index: Some(operand_index),
                    binding_slot: Some(binding.slot),
                    message: format!(
                        "inline-assembly `{}` count operand must use `cl`, but binding `{}` is pinned to `{register}`",
                        mnemonic.split(['.', '?']).next().unwrap_or(mnemonic),
                        binding.name
                    ),
                });
            },
            Some(_) => {},
            None => constraints.push(InlineAsmBindingConstraint {
                slot: binding.slot,
                fixed_register: InlineAsmFixedRegister::C,
                operand_index: Some(operand_index),
            }),
        }
    }
    let (binding_effects, register_effects) =
        fixed_operand_effects(mnemonic, operands, bindings, &constraints)?;
    let mut physical_registers = operands
        .iter()
        .flat_map(|operand| {
            operand
                .split(|character: char| !character.is_ascii_alphanumeric() && character != '_')
                .filter_map(inline_asm_register)
        })
        .collect::<Vec<_>>();
    physical_registers.sort_unstable();
    physical_registers.dedup();

    let mut binding_registers = Vec::new();
    let mut named_registers = Vec::new();
    for binding in bindings {
        if !operands
            .iter()
            .any(|operand| operand_mentions(operand, &binding.name))
        {
            continue;
        }
        let fixed_register = constraints
            .iter()
            .find(|constraint| constraint.slot == binding.slot)
            .map(|constraint| constraint.fixed_register);
        let placeholder = match fixed_register {
            Some(register) => Register::from(register),
            None => placeholder_register(binding.class, &physical_registers, &binding_registers)
                .map_err(|error| plan_error(None, Some(binding.slot), error))?,
        };
        if placeholder.class()
            != match binding.class {
                InlineAsmRegisterClass::Gpr => crate::RegisterClass::Gpr64,
                InlineAsmRegisterClass::Vec => crate::RegisterClass::Xmm128,
                InlineAsmRegisterClass::Str | InlineAsmRegisterClass::Mask => {
                    return Err(plan_error(
                        None,
                        Some(binding.slot),
                        EncodingError::InvalidOperandShape,
                    ));
                },
            }
        {
            return Err(InlineAsmPlanError {
                operand_index: operands
                    .iter()
                    .position(|operand| operand_mentions(operand, &binding.name)),
                binding_slot: Some(binding.slot),
                message: format!(
                    "inline-assembly binding `{}` has a register pin from the wrong class",
                    binding.name
                ),
            });
        }
        binding_registers.push(BindingRegister {
            slot: binding.slot,
            placeholder,
        });
        named_registers.push((binding.name.as_str(), placeholder));
    }

    let instruction = crate::encoding::inline_asm::select_inline_asm_statement_with_vector_width(
        mnemonic,
        operands,
        &named_registers,
        vector_width,
    )
    .map_err(|error| plan_error(None, None, error))?;
    if let Some((first, second)) = unique_register_conflict(instruction) {
        return Err(InlineAsmPlanError {
            operand_index: Some(second as usize),
            binding_slot: binding_registers
                .iter()
                .find(|binding| {
                    selected_vector_register(instruction, second).is_some_and(|register| {
                        iced_register(binding.placeholder)
                            .is_ok_and(|placeholder| same_register_bank(placeholder, register))
                    })
                })
                .map(|binding| binding.slot),
            message: distinct_register_message(mnemonic, first, second),
        });
    }
    encode_instruction(instruction).map_err(|error| plan_error(None, None, error))?;
    for binding in bindings {
        let Some(fixed_register) = binding.fixed_register else {
            continue;
        };
        if operands
            .iter()
            .any(|operand| operand_mentions(operand, &binding.name))
        {
            continue;
        }
        let placeholder = Register::from(fixed_register);
        let iced_placeholder = iced_register(placeholder)
            .map_err(|error| plan_error(None, Some(binding.slot), error))?;
        let fixed_effect =
            crate::inline_asm_fixed_instruction(mnemonic).is_some_and(|descriptor| {
                descriptor
                    .implicit_clobbers(operands.len())
                    .iter()
                    .any(|effect| {
                        matches!(
                            effect,
                            crate::InlineAsmImplicitClobber::Register(register)
                                if Register::from(*register) == placeholder
                        )
                    })
            });
        if fixed_effect || instruction_uses_implicit_register(instruction, iced_placeholder) {
            binding_registers.push(BindingRegister {
                slot: binding.slot,
                placeholder,
            });
        }
    }
    let mut effects = instruction_effects(instruction, &binding_registers);
    for effect in binding_effects {
        if let Some(existing) = effects
            .bindings
            .iter_mut()
            .find(|existing| existing.slot == effect.slot)
        {
            existing.access.merge(&effect.access);
            existing.width_bytes = existing.width_bytes.max(effect.width_bytes);
        } else {
            effects.bindings.push(effect);
        }
    }
    validate_typed_vector_binding_views(operands, bindings, &effects.bindings)?;
    for effect in register_effects {
        if let Some(existing) = effects
            .registers
            .iter_mut()
            .find(|existing| same_register_bank(existing.register, effect.register))
        {
            existing.role = combine_roles(existing.role, effect.role);
        } else {
            effects.registers.push(effect);
        }
    }
    effects.bindings.sort_by_key(|effect| effect.slot);
    Ok(InlineAsmInstructionPlan {
        instruction,
        operation: mnemonic
            .split(['.', '?'])
            .next()
            .unwrap_or(mnemonic)
            .to_ascii_lowercase(),
        bindings: binding_registers,
        constraints,
        effects,
    })
}

pub(super) fn validate_typed_vector_binding_views(
    operands: &[&str],
    bindings: &[InlineAsmPlanBinding],
    effects: &[InlineAsmBindingEffect],
) -> Result<(), InlineAsmPlanError> {
    for binding in bindings {
        if binding.class != InlineAsmRegisterClass::Vec
            || !operands
                .iter()
                .any(|operand| operand_mentions(operand, &binding.name))
        {
            continue;
        }
        let Some(value_extent) = binding.value_extent else {
            continue;
        };
        let Some(effect) = effects.iter().find(|effect| effect.slot == binding.slot) else {
            continue;
        };
        if effect.width_bytes <= value_extent.max(InlineAsmVectorWidth::Xmm128.bytes()) {
            continue;
        }
        let operand_index = operands
            .iter()
            .position(|operand| operand_mentions(operand, &binding.name));
        return Err(InlineAsmPlanError {
            operand_index,
            binding_slot: Some(binding.slot),
            message: format!(
                "inline-assembly YMM form requires at least 32 bytes, but binding `{}` has {value_extent} bytes",
                binding.name
            ),
        });
    }
    Ok(())
}

pub(super) fn plan_error(
    operand_index: Option<usize>,
    binding_slot: Option<u32>,
    error: EncodingError,
) -> InlineAsmPlanError {
    let (operand_index, message) = match error {
        EncodingError::InvalidImmediate {
            operand_index: immediate,
            message,
        } => (Some(immediate), message),
        EncodingError::InvalidRegisterConstraint {
            operand_index: constraint,
            message,
        } => (Some(constraint), message),
        EncodingError::InvalidOperandShape => {
            (operand_index, "invalid instruction operand shape".into())
        },
        EncodingError::UnsupportedRegister(register) => (
            operand_index,
            format!("unsupported register `{register:?}`"),
        ),
        EncodingError::UnsupportedMoveSize(size) => {
            (operand_index, format!("unsupported move size {size}"))
        },
        EncodingError::Encoder(message) => (operand_index, message),
    };
    InlineAsmPlanError {
        operand_index,
        binding_slot,
        message,
    }
}

pub(super) fn unique_register_operand_pairs(instruction: Instruction) -> Vec<(u32, u32)> {
    let op_code = instruction.code().op_code();
    let registers = (0..instruction.op_count())
        .filter_map(|operand| selected_vector_register(instruction, operand).map(|_| operand))
        .collect::<Vec<_>>();
    if op_code.requires_unique_reg_nums() {
        let mut pairs = Vec::new();
        for (index, first) in registers.iter().enumerate() {
            for second in registers.iter().skip(index + 1) {
                pairs.push((*first, *second));
            }
        }
        return pairs;
    }
    if op_code.requires_unique_dest_reg_num() && registers.contains(&0) {
        return registers
            .into_iter()
            .filter(|operand| *operand != 0)
            .map(|operand| (0, operand))
            .collect();
    }
    Vec::new()
}

pub(super) fn unique_register_conflict(instruction: Instruction) -> Option<(u32, u32)> {
    unique_register_operand_pairs(instruction)
        .into_iter()
        .find(|(first, second)| {
            selected_vector_register(instruction, *first)
                .zip(selected_vector_register(instruction, *second))
                .is_some_and(|(first, second)| {
                    first.full_register().number() == second.full_register().number()
                })
        })
}

pub(super) fn distinct_register_message(operation: &str, first: u32, second: u32) -> String {
    format!(
        "inline assembly `{}` operands {} and {} require distinct vector register numbers",
        operation.split(['.', '?']).next().unwrap_or(operation),
        first + 1,
        second + 1,
    )
}

pub(super) fn resolve_vector_width(
    context: InlineAsmPlanContext,
    mnemonic: &str,
    operands: &[&str],
    bindings: &[InlineAsmPlanBinding],
) -> Result<Option<InlineAsmVectorWidth>, InlineAsmPlanError> {
    let (base, suffix) = mnemonic.split_once('.').unwrap_or((mnemonic, ""));
    // Fixed forms check each physical view in the encoder. Binding extents
    // are checked against the selected instruction's actual operand effects.
    if crate::source::FixedVectorViews::parse(base).is_some() {
        return Ok(None);
    }
    // Only the destination selects a broadcast's width. The encoder still
    // sees both operands and supplies the source view for effect analysis.
    let operands = if operands.len() == 2 && crate::source::Broadcast::parse(base).is_some() {
        &operands[..1]
    } else {
        operands
    };
    let explicit = match suffix {
        "x" | "X" | "128" => Some(InlineAsmVectorWidth::Xmm128),
        "y" | "Y" | "256" => Some(InlineAsmVectorWidth::Ymm256),
        _ => None,
    };
    if let Some(explicit) = explicit {
        for (index, operand) in operands.iter().enumerate() {
            if let Some((view, _)) = explicit_vector_register(operand)
                && view != explicit
            {
                return Err(InlineAsmPlanError {
                    operand_index: Some(index),
                    binding_slot: None,
                    message: format!(
                        "inline-assembly operand register view conflicts with the explicit `.{}` width",
                        match explicit {
                            InlineAsmVectorWidth::Xmm128 => "x",
                            InlineAsmVectorWidth::Ymm256 => "y",
                        }
                    ),
                });
            }
        }
        return Ok(Some(explicit));
    }

    let mut evidence = None;
    let mut has_vector_binding = false;
    let mut scratch_only = true;
    for binding in bindings {
        if binding.class != InlineAsmRegisterClass::Vec {
            continue;
        }
        let Some(operand_index) = operands
            .iter()
            .position(|operand| operand_mentions(operand, &binding.name))
        else {
            continue;
        };
        has_vector_binding = true;
        let Some(extent) = binding.value_extent else {
            continue;
        };
        scratch_only = false;
        let width = match extent {
            16 => InlineAsmVectorWidth::Xmm128,
            32 => InlineAsmVectorWidth::Ymm256,
            _ => continue,
        };
        if let Some(previous) = evidence
            && previous != width
        {
            return Err(InlineAsmPlanError {
                operand_index: Some(operand_index),
                binding_slot: Some(binding.slot),
                message: format!(
                    "inline-assembly vector width conflicts with typed `{}` binding",
                    binding.name
                ),
            });
        }
        evidence = Some(width);
    }
    for (operand_index, operand) in operands.iter().enumerate() {
        let Some((width, _)) = explicit_vector_register(operand) else {
            continue;
        };
        if let Some(previous) = evidence
            && previous != width
        {
            return Err(InlineAsmPlanError {
                operand_index: Some(operand_index),
                binding_slot: None,
                message: "inline-assembly vector operands use conflicting register widths".into(),
            });
        }
        evidence = Some(width);
    }
    if let Some(width) = evidence {
        return Ok(Some(width));
    }
    if !has_vector_binding
        && !operands
            .iter()
            .any(|operand| operand_has_vector_register_spelling(operand))
    {
        return Ok(None);
    }
    if scratch_only && context.declared_vector_default == Some(InlineAsmVectorWidth::Ymm256) {
        // Declared AVX/AVX2 source context widens scratch only;
        // the compiling host never chooses the form.
        Ok(Some(InlineAsmVectorWidth::Ymm256))
    } else {
        Ok(Some(InlineAsmVectorWidth::Xmm128))
    }
}

pub(super) fn explicit_vector_register(operand: &str) -> Option<(InlineAsmVectorWidth, u8)> {
    // A physical XMM/YMM spelling supplies its view width without a
    // Jai value type or explicit instruction suffix.
    operand
        .split(|character: char| !character.is_ascii_alphanumeric() && character != '_')
        .find_map(|token| {
            let (prefix, number) = token.split_at_checked(3)?;
            let width = if prefix.eq_ignore_ascii_case("xmm") {
                InlineAsmVectorWidth::Xmm128
            } else if prefix.eq_ignore_ascii_case("ymm") {
                InlineAsmVectorWidth::Ymm256
            } else {
                return None;
            };
            let index = number.parse::<u8>().ok().filter(|index| *index < 16)?;
            Some((width, index))
        })
}

pub(super) fn operand_has_vector_register_spelling(operand: &str) -> bool {
    operand
        .split(|character: char| !character.is_ascii_alphanumeric() && character != '_')
        .any(|token| {
            token.get(..3).is_some_and(|prefix| {
                ["xmm", "ymm", "zmm"]
                    .iter()
                    .any(|name| prefix.eq_ignore_ascii_case(name))
            })
        })
}

pub(super) fn named_cl_count_operand<'a>(
    mnemonic: &str,
    operands: &[&str],
    bindings: &'a [InlineAsmPlanBinding],
) -> Option<(usize, &'a InlineAsmPlanBinding)> {
    let base = mnemonic
        .split(['.', '?'])
        .next()
        .unwrap_or(mnemonic)
        .to_ascii_lowercase();
    let index = match base.as_str() {
        "shl" | "sal" | "shr" | "sar" | "rol" | "ror" | "rcl" | "rcr" => 1,
        "shld" | "shrd" => 2,
        _ => return None,
    };
    let operand = operands.get(index)?.trim();
    bindings
        .iter()
        .find(|binding| operand.trim_end_matches(':') == binding.name)
        .map(|binding| (index, binding))
}

pub(super) fn operand_mentions(operand: &str, name: &str) -> bool {
    operand
        .split(|character: char| !character.is_ascii_alphanumeric() && character != '_')
        .any(|token| token == name)
}

pub(super) fn placeholder_register(
    class: InlineAsmRegisterClass,
    physical_registers: &[Register],
    bindings: &[BindingRegister],
) -> Result<Register, EncodingError> {
    let candidates: Vec<_> = match class {
        InlineAsmRegisterClass::Gpr => vec![
            Register::R8,
            Register::R9,
            Register::R10,
            Register::R11,
            Register::R12,
            Register::R13,
            Register::R14,
            Register::R15,
            Register::Rbx,
        ],
        InlineAsmRegisterClass::Vec => (1..16).map(Register::Xmm).collect(),
        InlineAsmRegisterClass::Str | InlineAsmRegisterClass::Mask => {
            return Err(EncodingError::InvalidOperandShape);
        },
    };
    candidates
        .into_iter()
        .find(|candidate| {
            !physical_registers.contains(candidate)
                && !bindings
                    .iter()
                    .any(|binding| binding.placeholder == *candidate)
        })
        .ok_or(EncodingError::InvalidOperandShape)
}
