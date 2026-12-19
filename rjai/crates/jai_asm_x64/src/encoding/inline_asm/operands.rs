//! Parsing of inline-assembly integers, register names and memory operands.

use super::*;

pub(super) fn resolve_inline_asm_register(
    operand: &str,
    bindings: &[(&str, Register)],
) -> Option<Register> {
    let name = operand.trim().trim_end_matches(':');
    bindings
        .iter()
        .find(|(binding, _)| *binding == name)
        .map(|(_, register)| *register)
        .or_else(|| parse_gpr_register(operand))
        .or_else(|| parse_xmm_register(operand))
}

pub(super) fn parse_asm_integer(text: &str) -> Option<i64> {
    let text = text.trim();
    let (radix, digits) =
        if let Some(value) = text.strip_prefix("0x").or_else(|| text.strip_prefix("0X")) {
            (16, value)
        } else if let Some(value) = text.strip_prefix("0b").or_else(|| text.strip_prefix("0B")) {
            (2, value)
        } else {
            (10, text)
        };
    i64::from_str_radix(digits, radix).ok()
}

pub fn parse_gpr_register(text: &str) -> Option<Register> {
    Some(
        match text
            .trim()
            .trim_end_matches(':')
            .to_ascii_lowercase()
            .as_str()
        {
            "a" => Register::Rax,
            "b" => Register::Rbx,
            "c" => Register::Rcx,
            "d" => Register::Rdx,
            "bp" => Register::Rbp,
            "rax" | "eax" | "ax" | "al" => Register::Rax,
            "rsp" | "esp" | "sp" => Register::Rsp,
            "rcx" | "ecx" | "cx" | "cl" => Register::Rcx,
            "rdx" | "edx" | "dx" | "dl" => Register::Rdx,
            "rbx" | "ebx" | "bx" | "bl" => Register::Rbx,
            "rsi" | "esi" | "si" | "sil" => Register::Rsi,
            "rdi" | "edi" | "di" | "dil" => Register::Rdi,
            "r8" | "r8d" | "r8w" | "r8b" => Register::R8,
            "_8" => Register::R8,
            "r9" | "r9d" | "r9w" | "r9b" => Register::R9,
            "_9" => Register::R9,
            "r10" | "r10d" | "r10w" | "r10b" => Register::R10,
            "_10" => Register::R10,
            "r11" | "r11d" | "r11w" | "r11b" => Register::R11,
            "_11" => Register::R11,
            "r12" | "r12d" | "r12w" | "r12b" => Register::R12,
            "_12" => Register::R12,
            "r13" | "r13d" | "r13w" | "r13b" => Register::R13,
            "_13" => Register::R13,
            "r14" | "r14d" | "r14w" | "r14b" => Register::R14,
            "_14" => Register::R14,
            "r15" | "r15d" | "r15w" | "r15b" => Register::R15,
            "_15" => Register::R15,
            _ => return None,
        },
    )
}

fn parse_xmm_register(text: &str) -> Option<Register> {
    let text = text.trim().trim_end_matches(':').to_ascii_lowercase();
    let index = text
        .strip_prefix("xmm")
        .or_else(|| text.strip_prefix("ymm"))?
        .parse::<u8>()
        .ok()?;
    (index < 16).then_some(Register::Xmm(index))
}

/// The index register bank is part of the instruction's addressing form.
/// An ordinary address allows an optional scalar index; VSIB requires a
/// vector index. Both forms take an optional scalar base.
#[derive(Clone, Copy)]
pub(super) enum AddressIndex {
    Gpr,
    Vsib { ymm: bool },
}

pub(super) fn parse_inline_asm_memory(
    text: &str,
    bindings: &[(&str, Register)],
    index_kind: AddressIndex,
) -> Option<MemoryOperand> {
    let mut expression = text.trim().strip_prefix('[')?.strip_suffix(']')?.trim();
    let mut base = IcedRegister::None;
    let mut index = IcedRegister::None;
    let mut scale = 1;
    let mut displacement = 0i64;
    let mut first = true;
    loop {
        let (subtract, rest) = if let Some(rest) = expression.strip_prefix('-') {
            (true, rest)
        } else if let Some(rest) = expression.strip_prefix('+') {
            (false, rest)
        } else if first {
            (false, expression)
        } else {
            return None;
        };
        first = false;
        let end = rest.find(['+', '-']).unwrap_or(rest.len());
        let term = rest[..end].trim();
        expression = &rest[end..];
        let (name, factor) = match term.split_once('*') {
            Some((name, factor)) => {
                let factor = u32::try_from(parse_asm_integer(factor)?).ok()?;
                if !matches!(factor, 1 | 2 | 4 | 8) {
                    return None;
                }
                (name.trim(), Some(factor))
            },
            None => (term, None),
        };
        if let Some(register) = resolve_inline_asm_register(name, bindings) {
            if subtract {
                return None;
            }
            match (index_kind, register, factor) {
                (AddressIndex::Vsib { ymm }, Register::Xmm(_), _)
                    if index == IcedRegister::None =>
                {
                    index = iced_vector_register(register, ymm).ok()?;
                    scale = factor.unwrap_or(1);
                },
                (_, Register::Xmm(_), _) => return None,
                (AddressIndex::Gpr, _, Some(factor)) if index == IcedRegister::None => {
                    if register == Register::Rsp {
                        return None;
                    }
                    index = iced_register(register).ok()?;
                    scale = factor;
                },
                (_, _, None) if base == IcedRegister::None => {
                    base = iced_register(register).ok()?;
                },
                (AddressIndex::Gpr, _, None) if index == IcedRegister::None => {
                    let register = iced_register(register).ok()?;
                    if register == IcedRegister::RSP {
                        // With two unscaled GPRs, either may be the base,
                        // but RSP cannot occupy the SIB index field.
                        if base == IcedRegister::RSP {
                            return None;
                        }
                        index = base;
                        base = register;
                    } else {
                        index = register;
                    }
                },
                _ => return None,
            }
        } else if factor.is_none() {
            let value = parse_asm_integer(term)?;
            displacement = if subtract {
                displacement.checked_sub(value)?
            } else {
                displacement.checked_add(value)?
            };
        } else {
            return None;
        }
        if expression.is_empty() {
            break;
        }
    }
    if matches!(index_kind, AddressIndex::Vsib { .. }) && index == IcedRegister::None {
        return None;
    }
    Some(MemoryOperand::new(
        base,
        index,
        scale,
        displacement,
        displacement_size(base, displacement),
        false,
        IcedRegister::None,
    ))
}
