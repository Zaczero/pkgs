//! Inline-assembly statement encoding, register names and privilege classification.

mod operands;
mod scalar;
mod statement;

pub use operands::parse_gpr_register;
use operands::{
    AddressIndex, parse_asm_integer, parse_inline_asm_memory, resolve_inline_asm_register,
};
use scalar::{ScalarAsmWidth, ScalarMoveImmediate, ShiftAsmCode};
pub use statement::encode_inline_asm_statement;
pub(crate) use statement::select_inline_asm_statement_with_vector_width;

use super::*;

/// The register `name` spells, either a binding's or the processor's own.
pub fn inline_asm_register(name: &str) -> Option<Register> {
    resolve_inline_asm_register(name, &[])
}

/// Whether encoded code holds an instruction a user-mode process cannot run:
/// a ring-0 instruction, or port I/O and interrupt masking, which need I/O
/// privilege.
pub fn requires_kernel_privilege(code: &[u8]) -> bool {
    iced_x86::Decoder::new(64, code, iced_x86::DecoderOptions::NONE)
        .into_iter()
        .any(|instruction| instruction.is_privileged())
}

#[cfg(test)]
mod tests;
