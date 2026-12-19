//! Bit manipulation: shifts and rotates, double shifts, bit tests, bit scans
//! and counts, the BMI1/BMI2 forms, byte swaps, CRC32, and the entropy
//! sources.

use ScalarAsmWidth::{Byte, Dword, Qword, Word};

use super::*;

/// The codes of a shift or rotate at each width, by how it takes its count:
/// implicitly one, as an 8-bit immediate, or in CL.
struct ShiftCodes {
    one: [Code; 4],
    immediate: [Code; 4],
    cl: [Code; 4],
}

pub(super) fn encode(statement: &Statement) -> Option<Encoded> {
    let count = statement.count();
    let width = statement.operand_width();
    let locked = statement.base.starts_with("lock_");
    Some(match statement.base.as_str() {
        "shl"
            if (count == 1 || count == 2)
                && let Some(width) = width =>
        {
            shift(statement, width, &SHL)
        },
        "shr"
            if (count == 1 || count == 2)
                && let Some(width) = width =>
        {
            shift(statement, width, &SHR)
        },
        "sar"
            if (count == 1 || count == 2)
                && let Some(width) = width =>
        {
            shift(statement, width, &SAR)
        },
        "rol"
            if (count == 1 || count == 2)
                && let Some(width) = width =>
        {
            shift(statement, width, &ROL)
        },
        "ror"
            if (count == 1 || count == 2)
                && let Some(width) = width =>
        {
            shift(statement, width, &ROR)
        },
        "rcl"
            if (count == 1 || count == 2)
                && let Some(width) = width =>
        {
            shift(statement, width, &RCL)
        },
        "rcr"
            if (count == 1 || count == 2)
                && let Some(width) = width =>
        {
            shift(statement, width, &RCR)
        },
        "shld"
            if count == 3
                && let Some(width) = width =>
        {
            double_shift(
                statement,
                width,
                [
                    Code::Shld_rm16_r16_imm8,
                    Code::Shld_rm32_r32_imm8,
                    Code::Shld_rm64_r64_imm8,
                ],
                [
                    Code::Shld_rm16_r16_CL,
                    Code::Shld_rm32_r32_CL,
                    Code::Shld_rm64_r64_CL,
                ],
            )
        },
        "shrd"
            if count == 3
                && let Some(width) = width =>
        {
            double_shift(
                statement,
                width,
                [
                    Code::Shrd_rm16_r16_imm8,
                    Code::Shrd_rm32_r32_imm8,
                    Code::Shrd_rm64_r64_imm8,
                ],
                [
                    Code::Shrd_rm16_r16_CL,
                    Code::Shrd_rm32_r32_CL,
                    Code::Shrd_rm64_r64_CL,
                ],
            )
        },
        "bsf"
            if count == 2
                && let Some(width) = width =>
        {
            bit_count(statement, width, [
                Code::Bsf_r16_rm16,
                Code::Bsf_r32_rm32,
                Code::Bsf_r64_rm64,
            ])
        },
        "bsr"
            if count == 2
                && let Some(width) = width =>
        {
            bit_count(statement, width, [
                Code::Bsr_r16_rm16,
                Code::Bsr_r32_rm32,
                Code::Bsr_r64_rm64,
            ])
        },
        "tzcnt"
            if count == 2
                && let Some(width) = width =>
        {
            bit_count(statement, width, [
                Code::Tzcnt_r16_rm16,
                Code::Tzcnt_r32_rm32,
                Code::Tzcnt_r64_rm64,
            ])
        },
        "lzcnt"
            if count == 2
                && let Some(width) = width =>
        {
            bit_count(statement, width, [
                Code::Lzcnt_r16_rm16,
                Code::Lzcnt_r32_rm32,
                Code::Lzcnt_r64_rm64,
            ])
        },
        "popcnt"
            if count == 2
                && let Some(width) = width =>
        {
            bit_count(statement, width, [
                Code::Popcnt_r16_rm16,
                Code::Popcnt_r32_rm32,
                Code::Popcnt_r64_rm64,
            ])
        },
        "blsi"
            if count == 2
                && let Some(width) = width =>
        {
            lowest_set_bit(statement, width, [
                Code::VEX_Blsi_r32_rm32,
                Code::VEX_Blsi_r64_rm64,
            ])
        },
        "blsmsk"
            if count == 2
                && let Some(width) = width =>
        {
            lowest_set_bit(statement, width, [
                Code::VEX_Blsmsk_r32_rm32,
                Code::VEX_Blsmsk_r64_rm64,
            ])
        },
        "blsr"
            if count == 2
                && let Some(width) = width =>
        {
            lowest_set_bit(statement, width, [
                Code::VEX_Blsr_r32_rm32,
                Code::VEX_Blsr_r64_rm64,
            ])
        },
        "andn"
            if count == 3
                && let Some(width) = width =>
        {
            and_not(statement, width)
        },
        "bextr"
            if count == 3
                && let Some(width) = width =>
        {
            controlled_extract(statement, width, [
                Code::VEX_Bextr_r32_rm32_r32,
                Code::VEX_Bextr_r64_rm64_r64,
            ])
        },
        "bzhi"
            if count == 3
                && let Some(width) = width =>
        {
            controlled_extract(statement, width, [
                Code::VEX_Bzhi_r32_rm32_r32,
                Code::VEX_Bzhi_r64_rm64_r64,
            ])
        },
        "pext"
            if count == 3
                && let Some(width) = width =>
        {
            parallel_extract(statement, width)
        },
        "bswap"
            if count == 1
                && let Some(width) = width =>
        {
            byte_swap(statement, width)
        },
        "rdrand"
            if count == 1
                && let Some(width) = width =>
        {
            random(statement, width, [
                Code::Rdrand_r16,
                Code::Rdrand_r32,
                Code::Rdrand_r64,
            ])
        },
        "rdseed"
            if count == 1
                && let Some(width) = width =>
        {
            random(statement, width, [
                Code::Rdseed_r16,
                Code::Rdseed_r32,
                Code::Rdseed_r64,
            ])
        },
        "bt" if count == 2
            && let Some(width) = statement.explicit_width() =>
        {
            bit_test(
                statement,
                width,
                [Code::Bt_rm16_r16, Code::Bt_rm32_r32, Code::Bt_rm64_r64],
                [Code::Bt_rm16_imm8, Code::Bt_rm32_imm8, Code::Bt_rm64_imm8],
                false,
            )
        },
        "bts" | "lock_bts"
            if count == 2
                && let Some(width) = statement.explicit_width() =>
        {
            bit_test(
                statement,
                width,
                [Code::Bts_rm16_r16, Code::Bts_rm32_r32, Code::Bts_rm64_r64],
                [
                    Code::Bts_rm16_imm8,
                    Code::Bts_rm32_imm8,
                    Code::Bts_rm64_imm8,
                ],
                locked,
            )
        },
        "btr" | "lock_btr"
            if count == 2
                && let Some(width) = statement.explicit_width() =>
        {
            bit_test(
                statement,
                width,
                [Code::Btr_rm16_r16, Code::Btr_rm32_r32, Code::Btr_rm64_r64],
                [
                    Code::Btr_rm16_imm8,
                    Code::Btr_rm32_imm8,
                    Code::Btr_rm64_imm8,
                ],
                locked,
            )
        },
        "btc" | "lock_btc"
            if count == 2
                && let Some(width) = statement.explicit_width() =>
        {
            bit_test(
                statement,
                width,
                [Code::Btc_rm16_r16, Code::Btc_rm32_r32, Code::Btc_rm64_r64],
                [
                    Code::Btc_rm16_imm8,
                    Code::Btc_rm32_imm8,
                    Code::Btc_rm64_imm8,
                ],
                locked,
            )
        },
        "movbe" if count == 2 => byte_swapping_move(statement),
        "crc32" if count == 2 => crc32(statement),
        _ => return None,
    })
}

/// A shift or rotate by one, by an immediate, or by CL. No other count
/// register exists, so a count that is neither is rejected rather than
/// dropped.
fn shift(statement: &Statement, width: ScalarAsmWidth, codes: &ShiftCodes) -> Encoded {
    let code = match statement.operands.get(1) {
        None => ShiftAsmCode::One(width.select(codes.one)),
        Some(_) if statement.integer(1).is_some() => {
            ShiftAsmCode::Immediate(width.select(codes.immediate))
        },
        Some(_) if statement.is_cl_count(1) => ShiftAsmCode::Cl(width.select(codes.cl)),
        Some(_) => return Err(EncodingError::InvalidOperandShape),
    };
    let immediate = || {
        statement
            .integer(1)
            .and_then(|value| i32::try_from(value).ok())
            .ok_or(EncodingError::InvalidOperandShape)
    };
    emit(if statement.is_memory(0) {
        let destination = statement.memory(0)?;
        match code {
            ShiftAsmCode::One(code) => Instruction::with2(code, destination, 1i32),
            ShiftAsmCode::Immediate(code) => Instruction::with2(code, destination, immediate()?),
            ShiftAsmCode::Cl(code) => Instruction::with2(code, destination, IcedRegister::CL),
        }
    } else {
        let destination = width.iced_register(statement.required_register(0)?)?;
        match code {
            ShiftAsmCode::One(code) => Instruction::with2(code, destination, 1i32),
            ShiftAsmCode::Immediate(code) => Instruction::with2(code, destination, immediate()?),
            ShiftAsmCode::Cl(code) => Instruction::with2(code, destination, IcedRegister::CL),
        }
    })
}

/// shld and shrd, whose count is an 8-bit immediate or CL.
fn double_shift(
    statement: &Statement,
    width: ScalarAsmWidth,
    immediate_codes: [Code; 3],
    cl_codes: [Code; 3],
) -> Encoded {
    let destination_is_memory = statement.is_memory(0);
    let source = width.iced_register(statement.required_register(1)?)?;
    let destination = if destination_is_memory {
        None
    } else {
        Some(width.iced_register(statement.required_register(0)?)?)
    };
    let immediate = if statement.is_cl_count(2) {
        None
    } else {
        let count = statement
            .integer(2)
            .ok_or(EncodingError::InvalidOperandShape)?;
        Some(i32::from(
            u8::try_from(count).map_err(|_| EncodingError::InvalidOperandShape)?,
        ))
    };
    let code = width
        .select_from_word(if immediate.is_some() {
            immediate_codes
        } else {
            cl_codes
        })
        .ok_or(EncodingError::InvalidOperandShape)?;
    emit(match (destination, immediate) {
        (None, Some(immediate)) => {
            Instruction::with3(code, statement.memory(0)?, source, immediate)
        },
        (None, None) => Instruction::with3(code, statement.memory(0)?, source, IcedRegister::CL),
        (Some(destination), Some(immediate)) => {
            Instruction::with3(code, destination, source, immediate)
        },
        (Some(destination), None) => {
            Instruction::with3(code, destination, source, IcedRegister::CL)
        },
    })
}

/// bsf, bsr, tzcnt, lzcnt and popcnt: a register result from a register or
/// memory source. None has a byte form.
fn bit_count(statement: &Statement, width: ScalarAsmWidth, codes: [Code; 3]) -> Encoded {
    let Some(code) = width.select_from_word(codes) else {
        return Err(EncodingError::InvalidOperandShape);
    };
    let destination = width.iced_register(statement.required_register(0)?)?;
    emit(if statement.is_memory(1) {
        Instruction::with2(code, destination, statement.memory(1)?)
    } else {
        let source = width.iced_register(statement.required_register(1)?)?;
        Instruction::with2(code, destination, source)
    })
}

/// blsi, blsmsk and blsr, which exist only at 32 and 64 bits.
fn lowest_set_bit(statement: &Statement, width: ScalarAsmWidth, codes: [Code; 2]) -> Encoded {
    let destination = statement.required_register(0)?;
    let code = width
        .select_from_dword(codes)
        .ok_or(EncodingError::InvalidOperandShape)?;
    emit(if statement.is_memory(1) {
        let memory = statement.memory(1)?;
        Instruction::with2(code, width.iced_register(destination)?, memory)
    } else {
        let source = statement.required_register(1)?;
        Instruction::with2(
            code,
            width.iced_register(destination)?,
            width.iced_register(source)?,
        )
    })
}

/// `andn destination, first, second`, where only the second may be memory.
fn and_not(statement: &Statement, width: ScalarAsmWidth) -> Encoded {
    let destination = width.iced_register(statement.required_register(0)?)?;
    let code = width
        .select_from_dword([Code::VEX_Andn_r32_r32_rm32, Code::VEX_Andn_r64_r64_rm64])
        .ok_or(EncodingError::InvalidOperandShape)?;
    let first = width.iced_register(statement.required_register(1)?)?;
    emit(if statement.is_memory(2) {
        Instruction::with3(code, destination, first, statement.memory(2)?)
    } else {
        let second = width.iced_register(statement.required_register(2)?)?;
        Instruction::with3(code, destination, first, second)
    })
}

/// bextr and bzhi: `destination, source, control`, where only the source may
/// be memory.
fn controlled_extract(statement: &Statement, width: ScalarAsmWidth, codes: [Code; 2]) -> Encoded {
    let destination = width.iced_register(statement.required_register(0)?)?;
    let code = width
        .select_from_dword(codes)
        .ok_or(EncodingError::InvalidOperandShape)?;
    let control = width.iced_register(statement.required_register(2)?)?;
    emit(if statement.is_memory(1) {
        Instruction::with3(code, destination, statement.memory(1)?, control)
    } else {
        let source = width.iced_register(statement.required_register(1)?)?;
        Instruction::with3(code, destination, source, control)
    })
}

/// `pext destination, source, mask`, where only the mask may be memory.
fn parallel_extract(statement: &Statement, width: ScalarAsmWidth) -> Encoded {
    let destination = statement.required_register(0)?;
    let source = statement.required_register(1)?;
    let code = width
        .select_from_dword([Code::VEX_Pext_r32_r32_rm32, Code::VEX_Pext_r64_r64_rm64])
        .ok_or(EncodingError::InvalidOperandShape)?;
    emit(if statement.is_memory(2) {
        let mask = statement.memory(2)?;
        Instruction::with3(
            code,
            width.iced_register(destination)?,
            width.iced_register(source)?,
            mask,
        )
    } else {
        let mask = statement.required_register(2)?;
        Instruction::with3(
            code,
            width.iced_register(destination)?,
            width.iced_register(source)?,
            width.iced_register(mask)?,
        )
    })
}

fn byte_swap(statement: &Statement, width: ScalarAsmWidth) -> Encoded {
    let destination = statement.required_register(0)?;
    // x86 has no architectural BSWAP r16 encoding. Rotate the word by eight
    // bits instead; unlike a byte-register exchange this also works for every
    // allocated GPR without requiring a high-byte register.
    emit(match width {
        Word => Instruction::with2(Code::Ror_rm16_imm8, width.iced_register(destination)?, 8i32),
        Byte => return Err(EncodingError::InvalidOperandShape),
        Dword => Instruction::with1(Code::Bswap_r32, width.iced_register(destination)?),
        Qword => Instruction::with1(Code::Bswap_r64, width.iced_register(destination)?),
    })
}

/// rdrand and rdseed, which have no byte form.
fn random(statement: &Statement, width: ScalarAsmWidth, codes: [Code; 3]) -> Encoded {
    let destination = statement.required_register(0)?;
    let code = width
        .select_from_word(codes)
        .ok_or(EncodingError::InvalidOperandShape)?;
    emit(Instruction::with1(code, width.iced_register(destination)?))
}

/// movbe loads or stores with the bytes reversed: exactly one operand is
/// memory.
fn byte_swapping_move(statement: &Statement) -> Encoded {
    let memory_destination = statement.is_memory(0);
    if memory_destination == statement.is_memory(1) {
        return Err(EncodingError::InvalidOperandShape);
    }
    let (width, (load, store)) = statement
        .explicit_width()
        .and_then(|width| {
            let codes = width.select_from_word([
                (Code::Movbe_r16_m16, Code::Movbe_m16_r16),
                (Code::Movbe_r32_m32, Code::Movbe_m32_r32),
                (Code::Movbe_r64_m64, Code::Movbe_m64_r64),
            ])?;
            Some((width, codes))
        })
        .ok_or(EncodingError::InvalidOperandShape)?;
    let (register, memory) = if memory_destination { (1, 0) } else { (0, 1) };
    let register = width.iced_register(statement.required_register(register)?)?;
    let address = statement.memory(memory)?;
    emit(if memory_destination {
        Instruction::with2(store, address, register)
    } else {
        Instruction::with2(load, register, address)
    })
}

/// crc32 accumulates into a 32-bit register, or a 64-bit one for a qword
/// source.
fn crc32(statement: &Statement) -> Encoded {
    let destination = statement.required_register(0)?;
    let width = statement
        .explicit_width()
        .ok_or(EncodingError::InvalidOperandShape)?;
    let code = width.select([
        Code::Crc32_r32_rm8,
        Code::Crc32_r32_rm16,
        Code::Crc32_r32_rm32,
        Code::Crc32_r64_rm64,
    ]);
    let destination = match width {
        Qword => iced_register(destination)?,
        Byte | Word | Dword => iced_dword_register(destination)?,
    };
    emit(if statement.is_memory(1) {
        Instruction::with2(code, destination, statement.memory(1)?)
    } else {
        let source = width.iced_register(statement.required_register(1)?)?;
        Instruction::with2(code, destination, source)
    })
}

/// bt, bts, btr and btc on a register or memory, with a register or 8-bit
/// immediate bit index. None has a byte form.
fn bit_test(
    statement: &Statement,
    width: ScalarAsmWidth,
    register_codes: [Code; 3],
    immediate_codes: [Code; 3],
    locked: bool,
) -> Encoded {
    let (Some(register_code), Some(immediate_code)) = (
        width.select_from_word(register_codes),
        width.select_from_word(immediate_codes),
    ) else {
        return Err(EncodingError::InvalidOperandShape);
    };
    let bit = |immediate: i64| {
        u8::try_from(immediate)
            .map(i32::from)
            .map_err(|_| EncodingError::InvalidOperandShape)
    };
    let index = || width.iced_register(statement.required_register(1)?);
    let instruction = if statement.is_memory(0) {
        let destination = statement.memory(0)?;
        match statement.integer(1) {
            Some(immediate) => Instruction::with2(immediate_code, destination, bit(immediate)?),
            None => Instruction::with2(register_code, destination, index()?),
        }
    } else {
        let destination = width.iced_register(statement.required_register(0)?)?;
        match statement.integer(1) {
            Some(immediate) => Instruction::with2(immediate_code, destination, bit(immediate)?),
            None => Instruction::with2(register_code, destination, index()?),
        }
    };
    emit_locked(instruction, locked)
}

const SHL: ShiftCodes = ShiftCodes {
    one: [
        Code::Shl_rm8_1,
        Code::Shl_rm16_1,
        Code::Shl_rm32_1,
        Code::Shl_rm64_1,
    ],
    immediate: [
        Code::Shl_rm8_imm8,
        Code::Shl_rm16_imm8,
        Code::Shl_rm32_imm8,
        Code::Shl_rm64_imm8,
    ],
    cl: [
        Code::Shl_rm8_CL,
        Code::Shl_rm16_CL,
        Code::Shl_rm32_CL,
        Code::Shl_rm64_CL,
    ],
};

const SHR: ShiftCodes = ShiftCodes {
    one: [
        Code::Shr_rm8_1,
        Code::Shr_rm16_1,
        Code::Shr_rm32_1,
        Code::Shr_rm64_1,
    ],
    immediate: [
        Code::Shr_rm8_imm8,
        Code::Shr_rm16_imm8,
        Code::Shr_rm32_imm8,
        Code::Shr_rm64_imm8,
    ],
    cl: [
        Code::Shr_rm8_CL,
        Code::Shr_rm16_CL,
        Code::Shr_rm32_CL,
        Code::Shr_rm64_CL,
    ],
};

const SAR: ShiftCodes = ShiftCodes {
    one: [
        Code::Sar_rm8_1,
        Code::Sar_rm16_1,
        Code::Sar_rm32_1,
        Code::Sar_rm64_1,
    ],
    immediate: [
        Code::Sar_rm8_imm8,
        Code::Sar_rm16_imm8,
        Code::Sar_rm32_imm8,
        Code::Sar_rm64_imm8,
    ],
    cl: [
        Code::Sar_rm8_CL,
        Code::Sar_rm16_CL,
        Code::Sar_rm32_CL,
        Code::Sar_rm64_CL,
    ],
};

const ROL: ShiftCodes = ShiftCodes {
    one: [
        Code::Rol_rm8_1,
        Code::Rol_rm16_1,
        Code::Rol_rm32_1,
        Code::Rol_rm64_1,
    ],
    immediate: [
        Code::Rol_rm8_imm8,
        Code::Rol_rm16_imm8,
        Code::Rol_rm32_imm8,
        Code::Rol_rm64_imm8,
    ],
    cl: [
        Code::Rol_rm8_CL,
        Code::Rol_rm16_CL,
        Code::Rol_rm32_CL,
        Code::Rol_rm64_CL,
    ],
};

const ROR: ShiftCodes = ShiftCodes {
    one: [
        Code::Ror_rm8_1,
        Code::Ror_rm16_1,
        Code::Ror_rm32_1,
        Code::Ror_rm64_1,
    ],
    immediate: [
        Code::Ror_rm8_imm8,
        Code::Ror_rm16_imm8,
        Code::Ror_rm32_imm8,
        Code::Ror_rm64_imm8,
    ],
    cl: [
        Code::Ror_rm8_CL,
        Code::Ror_rm16_CL,
        Code::Ror_rm32_CL,
        Code::Ror_rm64_CL,
    ],
};

const RCL: ShiftCodes = ShiftCodes {
    one: [
        Code::Rcl_rm8_1,
        Code::Rcl_rm16_1,
        Code::Rcl_rm32_1,
        Code::Rcl_rm64_1,
    ],
    immediate: [
        Code::Rcl_rm8_imm8,
        Code::Rcl_rm16_imm8,
        Code::Rcl_rm32_imm8,
        Code::Rcl_rm64_imm8,
    ],
    cl: [
        Code::Rcl_rm8_CL,
        Code::Rcl_rm16_CL,
        Code::Rcl_rm32_CL,
        Code::Rcl_rm64_CL,
    ],
};

const RCR: ShiftCodes = ShiftCodes {
    one: [
        Code::Rcr_rm8_1,
        Code::Rcr_rm16_1,
        Code::Rcr_rm32_1,
        Code::Rcr_rm64_1,
    ],
    immediate: [
        Code::Rcr_rm8_imm8,
        Code::Rcr_rm16_imm8,
        Code::Rcr_rm32_imm8,
        Code::Rcr_rm64_imm8,
    ],
    cl: [
        Code::Rcr_rm8_CL,
        Code::Rcr_rm16_CL,
        Code::Rcr_rm32_CL,
        Code::Rcr_rm64_CL,
    ],
};
