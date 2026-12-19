use super::*;

pub(super) fn selected_vector_register(
    instruction: Instruction,
    operand: u32,
) -> Option<IcedRegister> {
    let register = match instruction.op_kind(operand) {
        OpKind::Register => instruction.op_register(operand),
        OpKind::Memory if instruction.is_vsib() => instruction.memory_index(),
        _ => return None,
    };
    register.is_vector_register().then_some(register)
}

pub(super) fn register_byte_range(register: IcedRegister) -> Option<Range<u8>> {
    let start: u8 = match register {
        IcedRegister::AH | IcedRegister::BH | IcedRegister::CH | IcedRegister::DH => 1,
        _ => 0,
    };
    let size = u8::try_from(register.size()).ok()?;
    let end = start.checked_add(size)?;
    (start < end).then_some(start..end)
}

pub(super) fn binding_view_width(instruction: Instruction, placeholder: Register) -> Option<u8> {
    let placeholder = iced_register(placeholder).ok()?;
    let mut width = None;
    let mut include_view = |register| {
        if same_register_bank(register, placeholder)
            && let Some(range) = register_byte_range(register)
        {
            let view_width = range.end - range.start;
            width = Some(width.map_or(view_width, |previous: u8| previous.max(view_width)));
        }
    };
    // One binding can appear in both narrow and wide operand views.
    for operand in 0..instruction.op_count() {
        match instruction.op_kind(operand) {
            OpKind::Register => include_view(instruction.op_register(operand)),
            OpKind::Memory => {
                include_view(instruction.memory_base());
                include_view(instruction.memory_index());
            },
            _ => {},
        }
    }
    width
}

pub(super) fn binding_view_range(
    instruction: Instruction,
    placeholder: Register,
) -> Option<Range<u8>> {
    let placeholder = iced_register(placeholder).ok()?;
    for operand in 0..instruction.op_count() {
        match instruction.op_kind(operand) {
            OpKind::Register
                if same_register_bank(instruction.op_register(operand), placeholder) =>
            {
                return register_byte_range(instruction.op_register(operand));
            },
            OpKind::Memory => {
                if same_register_bank(instruction.memory_base(), placeholder) {
                    return register_byte_range(instruction.memory_base());
                }
                if same_register_bank(instruction.memory_index(), placeholder) {
                    return register_byte_range(instruction.memory_index());
                }
            },
            _ => {},
        }
    }
    None
}

pub(super) fn register_matches_class(register: Register, class: crate::RegisterClass) -> bool {
    register.class() == class
}

pub(super) fn iced_register(register: Register) -> Result<IcedRegister, EncodingError> {
    match register {
        Register::Xmm(_) => crate::encoding::registers::iced_vector_register(register, false),
        _ => crate::encoding::registers::iced_register(register),
    }
}

pub(super) fn register_with_view(
    register: Register,
    original: IcedRegister,
) -> Result<IcedRegister, EncodingError> {
    if original.size() > 8 {
        return crate::encoding::registers::iced_vector_register(register, original.size() == 32);
    }
    match original.size() {
        1 => crate::encoding::registers::iced_byte_register(register),
        2 => crate::encoding::registers::iced_word_register(register),
        4 => crate::encoding::registers::iced_dword_register(register),
        8 => crate::encoding::registers::iced_register(register),
        _ => Err(EncodingError::InvalidOperandShape),
    }
}

pub(super) fn same_register_bank(first: IcedRegister, second: IcedRegister) -> bool {
    let first_full = first.full_register();
    let second_full = second.full_register();
    if first.size() > 8 || second.size() > 8 {
        first.size() > 8
            && second.size() > 8
            && first_full.number() == second_full.number()
            && first_full.size() > 8
            && second_full.size() > 8
    } else {
        first_full == second_full
            && matches!(
                first_full,
                IcedRegister::RAX
                    | IcedRegister::RCX
                    | IcedRegister::RDX
                    | IcedRegister::RBX
                    | IcedRegister::RSP
                    | IcedRegister::RBP
                    | IcedRegister::RSI
                    | IcedRegister::RDI
                    | IcedRegister::R8
                    | IcedRegister::R9
                    | IcedRegister::R10
                    | IcedRegister::R11
                    | IcedRegister::R12
                    | IcedRegister::R13
                    | IcedRegister::R14
                    | IcedRegister::R15
            )
    }
}
