//! Operand forms, register classes and pin spellings used in source assembly.
use crate::{ExtendedGpr, InlineAsmFixedRegister, InlineAsmRegisterClass};

/// The only position where a typed integer can be tried as an immediate.
/// The encoder still decides if the instruction admits it and the value fits.
/// Our supported forms put immediates last except for `out port, value`.
pub fn inline_asm_immediate_candidate(mnemonic: &str, index: usize, count: usize) -> bool {
    if count == 2
        && crate::inline_asm_fixed_instruction(mnemonic)
            .is_some_and(|op| op.kind == crate::InlineAsmFixedInstructionKind::Out)
    {
        index == 0
    } else {
        index + 1 == count
    }
}

/// VEX broadcasts have a variable-width vector destination and an XMM or
/// scalar-memory source, even when the destination is YMM.
pub(crate) enum Broadcast {
    Byte,
    Word,
    Doubleword,
    Single,
}

impl Broadcast {
    pub(crate) fn parse(base: &str) -> Option<Self> {
        if base.eq_ignore_ascii_case("pbroadcastb") {
            Some(Self::Byte)
        } else if base.eq_ignore_ascii_case("pbroadcastw") {
            Some(Self::Word)
        } else if base.eq_ignore_ascii_case("pbroadcastd") {
            Some(Self::Doubleword)
        } else if base.eq_ignore_ascii_case("broadcastss") {
            Some(Self::Single)
        } else {
            None
        }
    }
}

/// Vector data forms whose register views are dictated by the opcode, not
/// inferred from the extent of a binding or the declared AVX default.
#[derive(Clone, Copy)]
pub(crate) enum FixedVectorViews {
    Xmm,
    Ymm,
    ExtractLane,
}

impl FixedVectorViews {
    pub(crate) fn parse(base: &str) -> Option<Self> {
        if base.eq_ignore_ascii_case("extracti128") {
            Some(Self::ExtractLane)
        } else if base.eq_ignore_ascii_case("perm2i128") {
            Some(Self::Ymm)
        } else if ["pinsrb", "pextrd", "movq", "movd", "movss", "movsd"]
            .iter()
            .any(|name| base.eq_ignore_ascii_case(name))
        {
            Some(Self::Xmm)
        } else {
            None
        }
    }
}

/// Default allocation class for a bare scratch declaration in a register operand.
/// The mnemonic's width selects a view, not necessarily every operand's class.
pub fn inline_asm_implicit_binding_class(mnemonic: &str, operand: usize) -> InlineAsmRegisterClass {
    let (base, width) = mnemonic
        .split_once('.')
        .map_or((mnemonic, None), |(base, width)| (base, Some(width)));
    let base = base.to_ascii_lowercase();
    use InlineAsmRegisterClass::{Gpr, Vec};
    match (base.as_str(), operand) {
        ("pmovmskb" | "pextrd", 0) | ("pinsrb", 1) => return Gpr,
        ("pmovmskb" | "pextrd", 1) | ("pinsrb", 0) => return Vec,
        // MOVD/Q have multiple valid class pairs. The checker uses the
        // resolved source for a bare destination via the helper below.
        _ => {},
    }
    if matches!(
        width,
        Some("x" | "X" | "y" | "Y" | "z" | "Z" | "128" | "256" | "512")
    ) || Broadcast::parse(&base).is_some()
        || matches!(
            FixedVectorViews::parse(&base),
            Some(FixedVectorViews::Ymm | FixedVectorViews::ExtractLane)
        )
        || matches!(
            base.as_str(),
            "movss"
                | "movsd"
                | "movaps"
                | "movups"
                | "movdqu"
                | "movdqa"
                | "addps"
                | "subps"
                | "mulps"
                | "divps"
                | "addpd"
                | "subpd"
                | "mulpd"
                | "divpd"
                | "pxor"
                | "pand"
                | "pandn"
                | "por"
                | "paddb"
                | "paddw"
                | "paddd"
                | "psubb"
                | "psubw"
                | "psubd"
                | "pcmpeqb"
                | "pcmpeqw"
                | "pcmpeqd"
                | "pcmpgtb"
                | "pcmpgtw"
                | "pcmpgtd"
                | "gatherdps"
                | "cmpps"
                | "cmppd"
                | "sqrtps"
                | "sqrtpd"
                | "roundps"
                | "roundpd"
                | "cvtps2dq"
        )
    {
        InlineAsmRegisterClass::Vec
    } else {
        InlineAsmRegisterClass::Gpr
    }
}

/// Refine a bare scratch destination after resolving the source binding.
/// MOVD/Q from a GPR or memory requires XMM. From XMM keep the existing
/// GPR extraction default (use `:vec` to request XMM-to-XMM MOVQ).
pub fn inline_asm_transfer_destination(
    mnemonic: &str,
    source: &str,
    bindings: &[crate::InlineAsmPlanBinding],
) -> Option<InlineAsmRegisterClass> {
    if !mnemonic.eq_ignore_ascii_case("movq") && !mnemonic.eq_ignore_ascii_case("movd") {
        return None;
    }
    let source = source.trim();
    let vector = bindings.iter().find(|b| b.name == source).map_or_else(
        || {
            matches!(
                crate::inline_asm_register(source),
                Some(crate::Register::Xmm(_))
            )
        },
        |b| b.class == InlineAsmRegisterClass::Vec,
    );
    Some(if vector {
        InlineAsmRegisterClass::Gpr
    } else {
        InlineAsmRegisterClass::Vec
    })
}

/// A fixed-register spelling that is not supported by inline assembly.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("unsupported inline assembly fixed register `{spelling}`")]
pub struct InvalidFixedRegister {
    /// The rejected register spelling.
    pub spelling: String,
}

pub fn parse_inline_asm_fixed_register(
    text: &str,
) -> Result<InlineAsmFixedRegister, InvalidFixedRegister> {
    match text.trim().to_ascii_lowercase().as_str() {
        "a" | "rax" | "eax" | "ax" | "al" => Ok(InlineAsmFixedRegister::A),
        "b" | "rbx" | "ebx" | "bx" | "bl" => Ok(InlineAsmFixedRegister::B),
        "c" | "rcx" | "ecx" | "cx" | "cl" => Ok(InlineAsmFixedRegister::C),
        "d" | "rdx" | "edx" | "dx" | "dl" => Ok(InlineAsmFixedRegister::D),
        "bp" | "rbp" | "ebp" | "bpl" => Ok(InlineAsmFixedRegister::Bp),
        "si" | "rsi" | "esi" | "sil" => Ok(InlineAsmFixedRegister::Si),
        "di" | "rdi" | "edi" | "dil" => Ok(InlineAsmFixedRegister::Di),
        "sp" | "rsp" | "esp" | "spl" => Ok(InlineAsmFixedRegister::Sp),
        // Extended GPR spellings used as local names / free registers. Bare
        // digits stay Vec so `name === 8` on a gpr class still goes through
        // `inline_asm_fixed_register_for_class` (Vec(8) → Gpr(R8)).
        "r8" | "_8" => Ok(InlineAsmFixedRegister::Gpr(ExtendedGpr::R8)),
        "r9" | "_9" => Ok(InlineAsmFixedRegister::Gpr(ExtendedGpr::R9)),
        "r10" | "_10" => Ok(InlineAsmFixedRegister::Gpr(ExtendedGpr::R10)),
        "r11" | "_11" => Ok(InlineAsmFixedRegister::Gpr(ExtendedGpr::R11)),
        "r12" | "_12" => Ok(InlineAsmFixedRegister::Gpr(ExtendedGpr::R12)),
        "r13" | "_13" => Ok(InlineAsmFixedRegister::Gpr(ExtendedGpr::R13)),
        "r14" | "_14" => Ok(InlineAsmFixedRegister::Gpr(ExtendedGpr::R14)),
        "r15" | "_15" => Ok(InlineAsmFixedRegister::Gpr(ExtendedGpr::R15)),
        text if text.starts_with("xmm") || text.starts_with("ymm") || text.starts_with("zmm") => {
            let index = text
                .trim_start_matches(|c: char| c.is_ascii_alphabetic())
                .parse::<u8>()
                .map_err(|_| InvalidFixedRegister {
                    spelling: text.to_owned(),
                })?;
            if index < 16 {
                Ok(InlineAsmFixedRegister::Vec(index))
            } else {
                Err(InvalidFixedRegister {
                    spelling: text.to_owned(),
                })
            }
        },
        other => match other.parse::<u8>() {
            Ok(index) if index < 16 => Ok(InlineAsmFixedRegister::Vec(index)),
            _ => Err(InvalidFixedRegister {
                spelling: text.to_owned(),
            }),
        },
    }
}

pub fn inline_asm_fixed_register_for_class(
    register: InlineAsmFixedRegister,
    class: InlineAsmRegisterClass,
) -> InlineAsmFixedRegister {
    match (register, class) {
        (InlineAsmFixedRegister::Vec(index), InlineAsmRegisterClass::Gpr) => {
            ExtendedGpr::from_number(index).map_or(register, InlineAsmFixedRegister::Gpr)
        },
        _ => register,
    }
}

/// Auto-pin a stack local whose name is itself a hardwired register spelling
/// so the body's hardwired text and the binding's allocated register agree.
/// A spelling from the other register class remains an ordinary source name.
pub fn inline_asm_auto_pin_for_local_name(
    name: &str,
    class: InlineAsmRegisterClass,
) -> Option<InlineAsmFixedRegister> {
    let register = parse_inline_asm_fixed_register(name).ok()?;
    let register = inline_asm_fixed_register_for_class(register, class);
    match (class, register) {
        (
            InlineAsmRegisterClass::Gpr,
            InlineAsmFixedRegister::A
            | InlineAsmFixedRegister::B
            | InlineAsmFixedRegister::C
            | InlineAsmFixedRegister::D
            | InlineAsmFixedRegister::Bp
            | InlineAsmFixedRegister::Si
            | InlineAsmFixedRegister::Di
            | InlineAsmFixedRegister::Sp
            | InlineAsmFixedRegister::Gpr(_),
        ) => Some(register),
        (InlineAsmRegisterClass::Vec, InlineAsmFixedRegister::Vec(_)) => Some(register),
        _ => None,
    }
}
