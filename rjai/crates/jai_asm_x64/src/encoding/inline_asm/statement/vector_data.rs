//! Vector data movement: whole-register and scalar moves, transfers between
//! general-purpose and vector registers, lane inserts, extracts and
//! permutes, broadcasts, gathers, and byte-mask extraction.

use super::*;
use crate::source::{Broadcast, FixedVectorViews};

pub(super) fn encode(statement: &Statement) -> Option<Encoded> {
    let count = statement.count();
    let bare = statement.width().is_none();
    let vector = statement.is_vector();
    let ymm = statement.ymm();
    if let Some(views) = FixedVectorViews::parse(&statement.base) {
        // The suffix describes the instruction, not every operand: extraction
        // is a YMM instruction with a fixed XMM (or memory) output.
        let wide = !matches!(views, FixedVectorViews::Xmm);
        if (!bare && (!vector || ymm != wide))
            || (0..count).any(|i| {
                let narrow_output = i == 0 && matches!(views, FixedVectorViews::ExtractLane);
                statement.conflicts_with_view(i, wide && !narrow_output)
            })
        {
            return Some(Err(EncodingError::InvalidOperandShape));
        }
    }
    Some(match statement.base.as_str() {
        "movaps" if vector && count == 2 => vector_move(
            statement,
            if ymm {
                [Code::VEX_Vmovaps_ymm_ymmm256, Code::VEX_Vmovaps_ymmm256_ymm]
            } else {
                [Code::Movaps_xmm_xmmm128, Code::Movaps_xmmm128_xmm]
            },
        ),
        "movups" if vector && count == 2 => vector_move(
            statement,
            if ymm {
                [Code::VEX_Vmovups_ymm_ymmm256, Code::VEX_Vmovups_ymmm256_ymm]
            } else {
                [Code::Movups_xmm_xmmm128, Code::Movups_xmmm128_xmm]
            },
        ),
        "movdqa" if vector && count == 2 => vector_move(
            statement,
            if ymm {
                [Code::VEX_Vmovdqa_ymm_ymmm256, Code::VEX_Vmovdqa_ymmm256_ymm]
            } else {
                [Code::Movdqa_xmm_xmmm128, Code::Movdqa_xmmm128_xmm]
            },
        ),
        "movdqu" if vector && count == 2 => vector_move(
            statement,
            if ymm {
                [Code::VEX_Vmovdqu_ymm_ymmm256, Code::VEX_Vmovdqu_ymmm256_ymm]
            } else {
                [Code::Movdqu_xmm_xmmm128, Code::Movdqu_xmmm128_xmm]
            },
        ),
        "movss" if bare && count == 2 => {
            vector_move(statement, [Code::Movss_xmm_xmmm32, Code::Movss_xmmm32_xmm])
        },
        "movsd" if bare && count == 2 => {
            vector_move(statement, [Code::Movsd_xmm_xmmm64, Code::Movsd_xmmm64_xmm])
        },
        "movd" if count == 2 => move_doubleword(statement),
        "movq" if count == 2 => move_quadword(statement),
        "pinsrb" if count == 3 => insert_byte(statement),
        "pextrd" if count == 3 => extract_doubleword(statement),
        "extracti128" if count == 3 => extract_lane(statement),
        "perm2i128" if count == 4 => permute_lanes(statement),
        "gatherdps" if vector && count == 3 => gather(statement),
        "pmovmskb" if vector && count == 2 => byte_mask(statement),
        base if (bare || vector) && count == 2 => broadcast(statement, Broadcast::parse(base)?),
        _ => return None,
    })
}

/// A move between vector registers, or between one and memory, given its
/// load and store codes.
fn vector_move(statement: &Statement, [load, store]: [Code; 2]) -> Encoded {
    let ymm = statement.ymm();
    let register = |index| iced_vector_register(statement.xmm(index)?, ymm);
    emit(match (statement.is_memory(0), statement.is_memory(1)) {
        (false, true) => Instruction::with2(load, register(0)?, statement.memory(1)?),
        (true, false) => {
            let memory = statement.memory(0)?;
            Instruction::with2(store, memory, register(1)?)
        },
        (false, false) => Instruction::with2(load, register(0)?, register(1)?),
        (true, true) => return Err(EncodingError::InvalidOperandShape),
    })
}

/// movd between a vector register and a 32-bit register or memory.
fn move_doubleword(statement: &Statement) -> Encoded {
    let destination = statement.register(0);
    let source = statement.register(1);
    emit(match (destination, source) {
        (Some(destination), Some(source)) => match (destination.class(), source.class()) {
            (RegisterClass::Xmm128, RegisterClass::Gpr64) => Instruction::with2(
                Code::Movd_xmm_rm32,
                iced_vector_register(destination, false)?,
                iced_dword_register(source)?,
            ),
            (RegisterClass::Gpr64, RegisterClass::Xmm128) => Instruction::with2(
                Code::Movd_rm32_xmm,
                iced_dword_register(destination)?,
                iced_vector_register(source, false)?,
            ),
            _ => return Err(EncodingError::InvalidOperandShape),
        },
        (None, _) if statement.is_memory(0) => {
            let source = statement.xmm(1)?;
            Instruction::with2(
                Code::Movd_rm32_xmm,
                statement.memory(0)?,
                iced_vector_register(source, false)?,
            )
        },
        (_, None) if statement.is_memory(1) => {
            let destination = statement.xmm(0)?;
            Instruction::with2(
                Code::Movd_xmm_rm32,
                iced_vector_register(destination, false)?,
                statement.memory(1)?,
            )
        },
        _ => return Err(EncodingError::InvalidOperandShape),
    })
}

/// movq between vector registers, a vector register and a 64-bit register,
/// or a vector register and memory.
fn move_quadword(statement: &Statement) -> Encoded {
    emit(if statement.is_memory(0) {
        let source = statement.xmm(1)?;
        Instruction::with2(
            Code::Movq_xmmm64_xmm,
            statement.memory(0)?,
            iced_vector_register(source, false)?,
        )
    } else if statement.is_memory(1) {
        let destination = statement.xmm(0)?;
        Instruction::with2(
            Code::Movq_xmm_xmmm64,
            iced_vector_register(destination, false)?,
            statement.memory(1)?,
        )
    } else {
        let destination = statement.required_register(0)?;
        let source = statement.required_register(1)?;
        match (destination.class(), source.class()) {
            (RegisterClass::Xmm128, RegisterClass::Gpr64) => Instruction::with2(
                Code::Movq_xmm_rm64,
                iced_vector_register(destination, false)?,
                iced_register(source)?,
            ),
            (RegisterClass::Gpr64, RegisterClass::Xmm128) => Instruction::with2(
                Code::Movq_rm64_xmm,
                iced_register(destination)?,
                iced_vector_register(source, false)?,
            ),
            (RegisterClass::Xmm128, RegisterClass::Xmm128) => Instruction::with2(
                Code::Movq_xmm_xmmm64,
                iced_vector_register(destination, false)?,
                iced_vector_register(source, false)?,
            ),
            _ => return Err(EncodingError::InvalidOperandShape),
        }
    })
}

/// pinsrb from a general-purpose register or memory into a vector lane.
fn insert_byte(statement: &Statement) -> Encoded {
    let destination = iced_vector_register(statement.xmm(0)?, false)?;
    let lane = i32::from(statement.byte_immediate(2)?);
    emit(if statement.is_memory(1) {
        Instruction::with3(
            Code::Pinsrb_xmm_r64m8_imm8,
            destination,
            statement.memory(1)?,
            lane,
        )
    } else {
        let source = statement.required_register(1)?;
        require_gpr(source)?;
        Instruction::with3(
            Code::Pinsrb_xmm_r64m8_imm8,
            destination,
            iced_register(source)?,
            lane,
        )
    })
}

/// pextrd from a vector lane into a 32-bit register or memory.
fn extract_doubleword(statement: &Statement) -> Encoded {
    let source = statement.xmm(1)?;
    let lane = i32::from(statement.byte_immediate(2)?);
    let source = iced_vector_register(source, false)?;
    emit(if statement.is_memory(0) {
        Instruction::with3(
            Code::Pextrd_rm32_xmm_imm8,
            statement.memory(0)?,
            source,
            lane,
        )
    } else {
        let destination = statement.required_register(0)?;
        require_gpr(destination)?;
        Instruction::with3(
            Code::Pextrd_rm32_xmm_imm8,
            iced_dword_register(destination)?,
            source,
            lane,
        )
    })
}

/// vextracti128 of one 128-bit lane of a 256-bit register.
fn extract_lane(statement: &Statement) -> Encoded {
    let source = statement.xmm(1)?;
    let lane = i32::from(statement.byte_immediate(2)?);
    let source = iced_vector_register(source, true)?;
    let code = Code::VEX_Vextracti128_xmmm128_ymm_imm8;
    emit(if statement.is_memory(0) {
        Instruction::with3(code, statement.memory(0)?, source, lane)
    } else {
        let destination = iced_vector_register(statement.xmm(0)?, false)?;
        Instruction::with3(code, destination, source, lane)
    })
}

/// vperm2i128 of two 256-bit registers.
fn permute_lanes(statement: &Statement) -> Encoded {
    let destination = statement.required_register(0)?;
    let lhs = statement.required_register(1)?;
    let rhs = statement.required_register(2)?;
    let selector = i32::from(statement.byte_immediate(3)?);
    for register in [destination, lhs, rhs] {
        require_xmm(register)?;
    }
    emit(Instruction::with4(
        Code::VEX_Vperm2i128_ymm_ymm_ymmm256_imm8,
        iced_vector_register(destination, true)?,
        iced_vector_register(lhs, true)?,
        iced_vector_register(rhs, true)?,
        selector,
    ))
}

fn broadcast(statement: &Statement, element: Broadcast) -> Encoded {
    if statement.conflicts_with_view(1, false) {
        return Err(EncodingError::InvalidOperandShape);
    }
    let ymm = statement.ymm();
    let destination = iced_vector_register(statement.xmm(0)?, ymm)?;
    let memory = statement.is_memory(1);
    let code = match (element, ymm, memory) {
        (Broadcast::Byte, false, _) => Code::VEX_Vpbroadcastb_xmm_xmmm8,
        (Broadcast::Byte, true, _) => Code::VEX_Vpbroadcastb_ymm_xmmm8,
        (Broadcast::Word, false, _) => Code::VEX_Vpbroadcastw_xmm_xmmm16,
        (Broadcast::Word, true, _) => Code::VEX_Vpbroadcastw_ymm_xmmm16,
        (Broadcast::Doubleword, false, _) => Code::VEX_Vpbroadcastd_xmm_xmmm32,
        (Broadcast::Doubleword, true, _) => Code::VEX_Vpbroadcastd_ymm_xmmm32,
        (Broadcast::Single, false, false) => Code::VEX_Vbroadcastss_xmm_xmm,
        (Broadcast::Single, true, false) => Code::VEX_Vbroadcastss_ymm_xmm,
        (Broadcast::Single, false, true) => Code::VEX_Vbroadcastss_xmm_m32,
        (Broadcast::Single, true, true) => Code::VEX_Vbroadcastss_ymm_m32,
    };
    emit(if memory {
        Instruction::with2(code, destination, statement.memory(1)?)
    } else {
        let source = iced_vector_register(statement.xmm(1)?, false)?;
        Instruction::with2(code, destination, source)
    })
}

/// vgatherdps `destination, [base + index*scale], mask`, whose index is a
/// vector of the gather's own width.
fn gather(statement: &Statement) -> Encoded {
    let destination = statement.xmm(0)?;
    let mask = statement.xmm(2)?;
    let ymm = statement.ymm();
    let memory = statement.memory_with_index(1, AddressIndex::Vsib { ymm })?;
    let code = if ymm {
        Code::VEX_Vgatherdps_ymm_vm32y_ymm
    } else {
        Code::VEX_Vgatherdps_xmm_vm32x_xmm
    };
    emit(Instruction::with3(
        code,
        iced_vector_register(destination, ymm)?,
        memory,
        iced_vector_register(mask, ymm)?,
    ))
}

/// pmovmskb of a vector register's byte signs into a general-purpose one.
fn byte_mask(statement: &Statement) -> Encoded {
    let destination = statement.required_register(0)?;
    let source = statement.required_register(1)?;
    require_gpr(destination)?;
    require_xmm(source)?;
    let (code, source) = if statement.ymm() {
        (
            Code::VEX_Vpmovmskb_r32_ymm,
            iced_vector_register(source, true)?,
        )
    } else {
        (Code::Pmovmskb_r32_xmm, iced_vector_register(source, false)?)
    };
    emit(Instruction::with2(
        code,
        iced_dword_register(destination)?,
        source,
    ))
}
