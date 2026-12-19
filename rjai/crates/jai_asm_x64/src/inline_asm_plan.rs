//! Selected inline-assembly instructions and their register constraints.

use std::fmt::Write as _;
use std::ops::Range;

use iced_x86::{
    Code, CpuidFeature, Formatter, FormatterOutput, FormatterTextKind, Instruction,
    InstructionInfoFactory, IntelFormatter, OpAccess, OpKind, Register as IcedRegister, RflagsBits,
};

use crate::encoding::encode_instruction;
use crate::encoding::inline_asm::inline_asm_register;
use crate::{
    EncodingError, InlineAsmFixedRegister, InlineAsmOperandRole, InlineAsmRegisterClass, Register,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum InlineAsmFeature {
    Baseline,
    Adx,
    Aes,
    Avx,
    Avx2,
    Avx512F,
    Bmi1,
    Bmi2,
    Clflush,
    Clflushopt,
    Clwb,
    Cx16,
    Fma,
    Fsgsbase,
    Lzcnt,
    Mmx,
    Movbe,
    Pclmulqdq,
    Popcnt,
    Prefetchw,
    // Iced reports RDPMC without a CPUID bit; keep its native
    // requirement typed while compile-time execution rejects the host counter.
    Rdpmc,
    Rdrand,
    Rdseed,
    Rdtscp,
    Serialize,
    Sha,
    Xsave,
    Vpclmulqdq,
    Sse,
    Sse2,
    Sse3,
    Ssse3,
    Sse4_1,
    Sse4_2,
    Tsc,
    Unsupported(CpuidFeature),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InlineAsmVectorWidth {
    Xmm128,
    Ymm256,
}

impl InlineAsmVectorWidth {
    pub const fn bytes(self) -> u8 {
        match self {
            Self::Xmm128 => 16,
            Self::Ymm256 => 32,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct InlineAsmPlanContext {
    /// Used only when every typed vector binding in a widthless statement is
    /// scratch-only and the source declared AVX or AVX2.
    pub declared_vector_default: Option<InlineAsmVectorWidth>,
}

impl InlineAsmFeature {
    // A selected Code's canonical typed requirement name is also
    // accepted as an explicit `#asm` declaration.
    pub fn parse_source_name(name: &str) -> Option<Self> {
        match name.trim().to_ascii_uppercase().as_str() {
            "ADX" => Some(Self::Adx),
            "AES" => Some(Self::Aes),
            "AVX" => Some(Self::Avx),
            "AVX2" => Some(Self::Avx2),
            "AVX512F" => Some(Self::Avx512F),
            "BMI1" => Some(Self::Bmi1),
            "BMI2" => Some(Self::Bmi2),
            "CLFLUSH" | "CLFSH" => Some(Self::Clflush),
            "CLFLUSHOPT" => Some(Self::Clflushopt),
            "CLWB" => Some(Self::Clwb),
            "CX16" => Some(Self::Cx16),
            "FMA" => Some(Self::Fma),
            "FSGSBASE" => Some(Self::Fsgsbase),
            "LZCNT" => Some(Self::Lzcnt),
            "MMX" => Some(Self::Mmx),
            "MOVBE" => Some(Self::Movbe),
            "PCLMULQDQ" => Some(Self::Pclmulqdq),
            "POPCNT" => Some(Self::Popcnt),
            "PREFETCHW" => Some(Self::Prefetchw),
            "RDPMC" => Some(Self::Rdpmc),
            "RDRAND" => Some(Self::Rdrand),
            "RDSEED" => Some(Self::Rdseed),
            "RDTSCP" => Some(Self::Rdtscp),
            "SERIALIZE" => Some(Self::Serialize),
            "SHA" => Some(Self::Sha),
            "SSE" => Some(Self::Sse),
            "SSE2" => Some(Self::Sse2),
            "SSE3" => Some(Self::Sse3),
            "SSSE3" => Some(Self::Ssse3),
            "SSE4_1" => Some(Self::Sse4_1),
            "SSE4_2" => Some(Self::Sse4_2),
            // The paired Jai spelling names the same x64 baseline requirement
            // as iced's SYSCALL for both syscall and sysret, not an LLVM flag.
            "SYSCALL_SYSRET" => Some(Self::Baseline),
            "TSC" => Some(Self::Tsc),
            "VPCLMULQDQ" => Some(Self::Vpclmulqdq),
            "XSAVE" => Some(Self::Xsave),
            _ => None,
        }
    }

    pub const fn source_name(self) -> Option<&'static str> {
        match self {
            Self::Baseline | Self::Unsupported(_) => None,
            Self::Adx => Some("ADX"),
            Self::Aes => Some("AES"),
            Self::Avx => Some("AVX"),
            Self::Avx2 => Some("AVX2"),
            Self::Avx512F => Some("AVX512F"),
            Self::Bmi1 => Some("BMI1"),
            Self::Bmi2 => Some("BMI2"),
            Self::Clflush => Some("CLFLUSH"),
            Self::Clflushopt => Some("CLFLUSHOPT"),
            Self::Clwb => Some("CLWB"),
            Self::Cx16 => Some("CX16"),
            Self::Fma => Some("FMA"),
            Self::Fsgsbase => Some("FSGSBASE"),
            Self::Lzcnt => Some("LZCNT"),
            Self::Mmx => Some("MMX"),
            Self::Movbe => Some("MOVBE"),
            Self::Pclmulqdq => Some("PCLMULQDQ"),
            Self::Popcnt => Some("POPCNT"),
            Self::Prefetchw => Some("PREFETCHW"),
            Self::Rdpmc => Some("RDPMC"),
            Self::Rdrand => Some("RDRAND"),
            Self::Rdseed => Some("RDSEED"),
            Self::Rdtscp => Some("RDTSCP"),
            Self::Serialize => Some("SERIALIZE"),
            Self::Sha => Some("SHA"),
            Self::Sse => Some("SSE"),
            Self::Sse2 => Some("SSE2"),
            Self::Sse3 => Some("SSE3"),
            Self::Ssse3 => Some("SSSE3"),
            Self::Sse4_1 => Some("SSE4_1"),
            Self::Sse4_2 => Some("SSE4_2"),
            Self::Tsc => Some("TSC"),
            Self::Vpclmulqdq => Some("VPCLMULQDQ"),
            Self::Xsave => Some("XSAVE"),
        }
    }

    pub const fn target_name(self) -> Option<&'static str> {
        self.source_name()
    }

    fn from_cpuid(feature: CpuidFeature) -> Self {
        match feature {
            CpuidFeature::INTEL8086
            | CpuidFeature::INTEL186
            | CpuidFeature::INTEL286
            | CpuidFeature::INTEL386
            | CpuidFeature::INTEL486
            | CpuidFeature::CPUID
            | CpuidFeature::SYSCALL
            | CpuidFeature::X64
            | CpuidFeature::CMOV
            | CpuidFeature::FXSR
            // PAUSE (F3 90) decodes as REP NOP on CPUs without the hint.
            | CpuidFeature::PAUSE => Self::Baseline,
            CpuidFeature::ADX => Self::Adx,
            CpuidFeature::AES => Self::Aes,
            CpuidFeature::AVX => Self::Avx,
            CpuidFeature::AVX2 => Self::Avx2,
            CpuidFeature::AVX512F => Self::Avx512F,
            CpuidFeature::BMI1 => Self::Bmi1,
            CpuidFeature::BMI2 => Self::Bmi2,
            CpuidFeature::CLFSH => Self::Clflush,
            CpuidFeature::CLFLUSHOPT => Self::Clflushopt,
            CpuidFeature::CLWB => Self::Clwb,
            CpuidFeature::CMPXCHG16B => Self::Cx16,
            CpuidFeature::FMA => Self::Fma,
            CpuidFeature::FSGSBASE => Self::Fsgsbase,
            CpuidFeature::LZCNT => Self::Lzcnt,
            CpuidFeature::MMX => Self::Mmx,
            CpuidFeature::MOVBE => Self::Movbe,
            CpuidFeature::PCLMULQDQ => Self::Pclmulqdq,
            CpuidFeature::POPCNT => Self::Popcnt,
            CpuidFeature::PREFETCHW => Self::Prefetchw,
            CpuidFeature::RDPMC => Self::Rdpmc,
            CpuidFeature::RDRAND => Self::Rdrand,
            CpuidFeature::RDSEED => Self::Rdseed,
            CpuidFeature::RDTSCP => Self::Rdtscp,
            CpuidFeature::SERIALIZE => Self::Serialize,
            CpuidFeature::SHA => Self::Sha,
            CpuidFeature::SSE => Self::Sse,
            CpuidFeature::SSE2 => Self::Sse2,
            CpuidFeature::SSE3 => Self::Sse3,
            CpuidFeature::SSSE3 => Self::Ssse3,
            CpuidFeature::SSE4_1 => Self::Sse4_1,
            CpuidFeature::SSE4_2 => Self::Sse4_2,
            CpuidFeature::TSC => Self::Tsc,
            CpuidFeature::VPCLMULQDQ => Self::Vpclmulqdq,
            CpuidFeature::XSAVE => Self::Xsave,
            other => Self::Unsupported(other),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InlineAsmPlanError {
    pub operand_index: Option<usize>,
    pub binding_slot: Option<u32>,
    pub message: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InlineAsmPlanBinding {
    pub slot: u32,
    pub name: String,
    pub class: InlineAsmRegisterClass,
    pub fixed_register: Option<InlineAsmFixedRegister>,
    /// Storage size of a typed source binding. `None` means scratch-only.
    pub value_extent: Option<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct BindingRegister {
    slot: u32,
    placeholder: Register,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InlineAsmBindingConstraint {
    pub slot: u32,
    pub fixed_register: InlineAsmFixedRegister,
    pub operand_index: Option<usize>,
}

/// One instruction after source-form selection. `instruction` retains the
/// exact iced form and its immediates; register placeholders are replaced only
/// after allocation.
#[derive(Clone, Debug)]
pub struct InlineAsmInstructionPlan {
    instruction: Instruction,
    operation: String,
    bindings: Vec<BindingRegister>,
    constraints: Vec<InlineAsmBindingConstraint>,
    effects: InlineAsmInstructionEffects,
}

impl InlineAsmInstructionPlan {
    pub fn code(&self) -> Code {
        self.instruction.code()
    }

    /// Format the selected instruction as an LLVM Intel-dialect template.
    /// Logical bindings become LLVM operand references; physical registers and
    /// immediates remain part of the selected instruction.
    pub fn llvm_intel_template(&self) -> String {
        let mut output = LlvmTemplate {
            text: String::new(),
            bindings: &self.bindings,
        };
        IntelFormatter::new().format(&self.instruction, &mut output);
        output.text
    }

    pub fn operation(&self) -> &str {
        &self.operation
    }

    pub fn effects(&self) -> &InlineAsmInstructionEffects {
        &self.effects
    }

    /// Whether the selected instruction modifies any flags, including making them undefined.
    pub fn clobbers_flags(&self) -> bool {
        self.instruction.rflags_modified() != RflagsBits::NONE
    }

    pub fn llvm_clobbers(&self) -> Vec<String> {
        let mut formatter = IntelFormatter::new();
        let mut clobbers = self
            .effects
            .registers
            .iter()
            .filter(|effect| effect.role.writes())
            .map(|effect| formatter.format_register(effect.register).to_owned())
            .collect::<Vec<_>>();
        if self.clobbers_flags() {
            clobbers.push("flags".into());
        }
        clobbers.sort();
        clobbers.dedup();
        clobbers
    }

    pub fn binding_constraints(&self) -> &[InlineAsmBindingConstraint] {
        &self.constraints
    }

    pub fn uses_binding(&self, slot: u32) -> bool {
        self.bindings.iter().any(|binding| binding.slot == slot)
    }

    pub fn binding_slots(&self) -> impl Iterator<Item = u32> + '_ {
        self.bindings.iter().map(|binding| binding.slot)
    }

    /// Logical bindings that must occupy distinct physical vector banks under
    /// the selected Code's register-number constraints.
    pub fn unique_binding_pairs(&self) -> Vec<(u32, u32)> {
        let mut pairs = unique_register_operand_pairs(self.instruction)
            .into_iter()
            .filter_map(|(first, second)| {
                let first = self.binding_slot_for_register_operand(first)?;
                let second = self.binding_slot_for_register_operand(second)?;
                (first != second).then_some(if first < second {
                    (first, second)
                } else {
                    (second, first)
                })
            })
            .collect::<Vec<_>>();
        pairs.sort_unstable();
        pairs.dedup();
        pairs
    }

    pub fn encode(&self, assigned_registers: &[Register]) -> Result<Vec<u8>, EncodingError> {
        let original = self.instruction;
        let mut instruction = original;
        for binding in &self.bindings {
            let assigned = *assigned_registers
                .get(binding.slot as usize)
                .ok_or(EncodingError::InvalidOperandShape)?;
            if !register_matches_class(assigned, binding.placeholder.class()) {
                return Err(EncodingError::InvalidOperandShape);
            }
            let placeholder = iced_register(binding.placeholder)?;
            for operand in 0..instruction.op_count() {
                if original.op_kind(operand) == OpKind::Register
                    && same_register_bank(original.op_register(operand), placeholder)
                {
                    let replacement = register_with_view(assigned, original.op_register(operand))?;
                    instruction.set_op_register(operand, replacement);
                }
            }
            if same_register_bank(original.memory_base(), placeholder) {
                instruction.set_memory_base(register_with_view(assigned, original.memory_base())?);
            }
            if same_register_bank(original.memory_index(), placeholder) {
                instruction
                    .set_memory_index(register_with_view(assigned, original.memory_index())?);
            }
        }
        if let Some((first, second)) = unique_register_conflict(instruction) {
            return Err(EncodingError::InvalidRegisterConstraint {
                operand_index: second as usize,
                message: distinct_register_message(&self.operation, first, second),
            });
        }
        encode_instruction(instruction)
    }

    fn binding_slot_for_register_operand(&self, operand: u32) -> Option<u32> {
        let register = selected_vector_register(self.instruction, operand)?;
        self.bindings.iter().find_map(|binding| {
            iced_register(binding.placeholder)
                .ok()
                .filter(|placeholder| same_register_bank(*placeholder, register))
                .map(|_| binding.slot)
        })
    }
}

struct LlvmTemplate<'a> {
    text: String,
    bindings: &'a [BindingRegister],
}

impl FormatterOutput for LlvmTemplate<'_> {
    fn write(&mut self, text: &str, _kind: FormatterTextKind) {
        self.text.push_str(text);
    }

    fn write_register(
        &mut self,
        instruction: &Instruction,
        _operand: u32,
        instruction_operand: Option<u32>,
        text: &str,
        register: IcedRegister,
    ) {
        // Only rewrite fields that encode() can reassign, not registers
        // introduced by the formatter or used implicitly by the instruction.
        let explicit =
            instruction_operand.is_some_and(|operand| match instruction.op_kind(operand) {
                OpKind::Register => register == instruction.op_register(operand),
                OpKind::Memory => {
                    register == instruction.memory_base() || register == instruction.memory_index()
                },
                _ => false,
            });
        if explicit
            && let Some(binding) = self.bindings.iter().find(|binding| {
                iced_register(binding.placeholder)
                    .is_ok_and(|placeholder| same_register_bank(register, placeholder))
            })
        {
            let modifier = match register {
                IcedRegister::AH | IcedRegister::BH | IcedRegister::CH | IcedRegister::DH => ":h",
                _ => match register.size() {
                    1 => ":b",
                    2 => ":w",
                    4 => ":k",
                    8 => ":q",
                    16 => ":x",
                    32 => ":t",
                    64 => ":g",
                    _ => "",
                },
            };
            write!(self.text, "${{{}{modifier}}}", binding.slot)
                .expect("writing to a String cannot fail");
            return;
        }
        self.text.push_str(text);
    }
}

impl PartialEq for InlineAsmInstructionPlan {
    fn eq(&self, other: &Self) -> bool {
        self.instruction.code() == other.instruction.code()
            && self.operation == other.operation
            && self.bindings == other.bindings
            && self.constraints == other.constraints
            && self.effects == other.effects
            && encode_instruction(self.instruction).ok()
                == encode_instruction(other.instruction).ok()
    }
}

impl Eq for InlineAsmInstructionPlan {}

pub(super) mod register_views;
pub(super) mod selection;
#[cfg(test)]
mod tests;
use register_views::{
    binding_view_range, binding_view_width, iced_register, register_byte_range,
    register_matches_class, register_with_view, same_register_bank, selected_vector_register,
};
use selection::{
    distinct_register_message, unique_register_conflict, unique_register_operand_pairs,
};
pub use selection::{select_inline_asm_plan, select_inline_asm_plan_with_context};
pub(super) mod effects;
pub(super) mod footprints;
pub use effects::{InlineAsmBindingEffect, InlineAsmInstructionEffects, InlineAsmRegisterEffect};
use effects::{
    combine_roles, fixed_operand_effects, instruction_effects, instruction_uses_implicit_register,
};
pub use footprints::{InlineAsmByteAccess, InlineAsmByteRanges};
