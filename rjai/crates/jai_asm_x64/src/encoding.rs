//! Shared x86-64 instruction encoding primitives and inline-assembly syntax.

use iced_x86::{Code, Encoder, Instruction, MemoryOperand, Register as IcedRegister};

use super::*;

pub mod inline_asm;
pub mod registers;

use registers::{
    iced_byte_register, iced_dword_register, iced_register, iced_vector_register,
    iced_word_register,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EncodingError {
    /// The operands do not have the shape the operation encodes. The caller's
    /// context (instruction, entry parameter, inline-asm statement) names
    /// which operation it was.
    InvalidOperandShape,
    /// The source-language literal cannot be represented by the selected
    /// immediate operand.
    InvalidImmediate {
        operand_index: usize,
        message: String,
    },
    InvalidRegisterConstraint {
        operand_index: usize,
        message: String,
    },
    UnsupportedRegister(Register),
    UnsupportedMoveSize(u64),
    Encoder(String),
}

/// The displacement size requested for a memory operand: none when it is
/// zero, except over RBP and R13, which have no zero-displacement form; one
/// byte when it fits; otherwise the full width.
pub fn displacement_size(base: IcedRegister, displacement: i64) -> u32 {
    if displacement == 0 && !matches!(base, IcedRegister::RBP | IcedRegister::R13) {
        0
    } else if i8::try_from(displacement).is_ok() {
        1
    } else {
        8
    }
}

pub fn encode_instruction(instruction: Instruction) -> Result<Vec<u8>, EncodingError> {
    encode_at(instruction, 0)
}

/// Encode one instruction as if it sat at `instruction_pointer`, which only
/// relative branches and calls depend on.
pub fn encode_at(
    instruction: Instruction,
    instruction_pointer: u64,
) -> Result<Vec<u8>, EncodingError> {
    let mut encoder = Encoder::new(64);
    encoder
        .encode(&instruction, instruction_pointer)
        .map_err(|error| EncodingError::Encoder(error.to_string()))?;
    Ok(encoder.take_buffer())
}
