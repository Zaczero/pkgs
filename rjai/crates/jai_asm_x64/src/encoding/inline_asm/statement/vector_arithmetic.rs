//! Vector arithmetic: packed integer and floating-point operations and
//! shuffles, compares, rounding, conversion and blends, the scalar SSE
//! arithmetic, and the AES, SHA and carry-less multiply extensions.

use super::*;

pub(super) fn encode(statement: &Statement) -> Option<Encoded> {
    let count = statement.count();
    let bare = statement.width().is_none();
    let vector = statement.is_vector();
    if vector && let Some((sse, xmm, ymm)) = packed_codes(&statement.base) {
        return Some(packed(statement, sse, xmm, ymm));
    }
    let ymm = statement.ymm();
    Some(match statement.base.as_str() {
        "pshufb" if vector => match (count, ymm) {
            (2, false) => two_operand(statement, Code::Pshufb_xmm_xmmm128, false),
            (3, false) => three_operand(statement, Code::VEX_Vpshufb_xmm_xmm_xmmm128),
            (3, true) => three_operand(statement, Code::VEX_Vpshufb_ymm_ymm_ymmm256),
            _ => Err(EncodingError::InvalidOperandShape),
        },
        "pshufd" if count == 3 => {
            two_operand_immediate(statement, Code::Pshufd_xmm_xmmm128_imm8, false)
        },
        "psraw" if vector && (count == 2 || count == 3) => packed_shift(
            statement,
            Code::Psraw_xmm_imm8,
            Code::VEX_Vpsraw_xmm_xmm_imm8,
            Code::VEX_Vpsraw_ymm_ymm_imm8,
        ),
        "pslldq" if vector && (count == 2 || count == 3) => packed_shift(
            statement,
            Code::Pslldq_xmm_imm8,
            Code::VEX_Vpslldq_xmm_xmm_imm8,
            Code::VEX_Vpslldq_ymm_ymm_imm8,
        ),
        "pclmulqdq" | "vpclmulqdq" if vector && (count == 3 || count == 4) => {
            carry_less_multiply(statement)
        },
        "cmpps" if vector && count == 4 => packed_compare(
            statement,
            if ymm {
                Code::VEX_Vcmpps_ymm_ymm_ymmm256_imm8
            } else {
                Code::VEX_Vcmpps_xmm_xmm_xmmm128_imm8
            },
        ),
        "cmppd" if vector && count == 4 => packed_compare(
            statement,
            if ymm {
                Code::VEX_Vcmppd_ymm_ymm_ymmm256_imm8
            } else {
                Code::VEX_Vcmppd_xmm_xmm_xmmm128_imm8
            },
        ),
        "sqrtps" if vector && count == 2 => two_operand(
            statement,
            if ymm {
                Code::VEX_Vsqrtps_ymm_ymmm256
            } else {
                Code::Sqrtps_xmm_xmmm128
            },
            ymm,
        ),
        "sqrtpd" if vector && count == 2 => two_operand(
            statement,
            if ymm {
                Code::VEX_Vsqrtpd_ymm_ymmm256
            } else {
                Code::Sqrtpd_xmm_xmmm128
            },
            ymm,
        ),
        "cvtps2dq" if vector && count == 2 => two_operand(
            statement,
            if ymm {
                Code::VEX_Vcvtps2dq_ymm_ymmm256
            } else {
                Code::Cvtps2dq_xmm_xmmm128
            },
            ymm,
        ),
        "roundps" if vector && count == 3 => two_operand_immediate(
            statement,
            if ymm {
                Code::VEX_Vroundps_ymm_ymmm256_imm8
            } else {
                Code::Roundps_xmm_xmmm128_imm8
            },
            ymm,
        ),
        "blendvps" if vector && count == 4 => blend(
            statement,
            if ymm {
                Code::VEX_Vblendvps_ymm_ymm_ymmm256_ymm
            } else {
                Code::VEX_Vblendvps_xmm_xmm_xmmm128_xmm
            },
        ),
        "addss" if bare && count == 2 => two_operand(statement, Code::Addss_xmm_xmmm32, false),
        "subss" if bare && count == 2 => two_operand(statement, Code::Subss_xmm_xmmm32, false),
        "mulss" if bare && count == 2 => two_operand(statement, Code::Mulss_xmm_xmmm32, false),
        "divss" if bare && count == 2 => two_operand(statement, Code::Divss_xmm_xmmm32, false),
        "addsd" if bare && count == 2 => two_operand(statement, Code::Addsd_xmm_xmmm64, false),
        "subsd" if bare && count == 2 => two_operand(statement, Code::Subsd_xmm_xmmm64, false),
        "mulsd" if bare && count == 2 => two_operand(statement, Code::Mulsd_xmm_xmmm64, false),
        "divsd" if bare && count == 2 => two_operand(statement, Code::Divsd_xmm_xmmm64, false),
        "sqrtss" if bare && count == 2 => two_operand(statement, Code::Sqrtss_xmm_xmmm32, false),
        "sqrtsd" if bare && count == 2 => two_operand(statement, Code::Sqrtsd_xmm_xmmm64, false),
        "roundss" if bare && count == 3 => {
            two_operand_immediate(statement, Code::Roundss_xmm_xmmm32_imm8, false)
        },
        "roundsd" if bare && count == 3 => {
            two_operand_immediate(statement, Code::Roundsd_xmm_xmmm64_imm8, false)
        },
        "cmpss" if bare && count == 3 => scalar_compare(statement, Code::Cmpss_xmm_xmmm32_imm8),
        "cmpsd" if bare && count == 3 => scalar_compare(statement, Code::Cmpsd_xmm_xmmm64_imm8),
        "aesimc" if bare && count == 2 => two_operand(statement, Code::Aesimc_xmm_xmmm128, false),
        "aesenc" if bare && count == 2 => two_operand(statement, Code::Aesenc_xmm_xmmm128, false),
        "aesenclast" if bare && count == 2 => {
            two_operand(statement, Code::Aesenclast_xmm_xmmm128, false)
        },
        "aesdec" if bare && count == 2 => two_operand(statement, Code::Aesdec_xmm_xmmm128, false),
        "aesdeclast" if bare && count == 2 => {
            two_operand(statement, Code::Aesdeclast_xmm_xmmm128, false)
        },
        "aeskeygenassist" if bare && count == 3 => key_generation_assist(statement),
        "sha1msg1" if bare && count == 2 => {
            two_operand(statement, Code::Sha1msg1_xmm_xmmm128, false)
        },
        "sha1msg2" if bare && count == 2 => {
            two_operand(statement, Code::Sha1msg2_xmm_xmmm128, false)
        },
        "sha1nexte" if bare && count == 2 => {
            two_operand(statement, Code::Sha1nexte_xmm_xmmm128, false)
        },
        "sha256msg1" if bare && count == 2 => {
            two_operand(statement, Code::Sha256msg1_xmm_xmmm128, false)
        },
        "sha256msg2" if bare && count == 2 => {
            two_operand(statement, Code::Sha256msg2_xmm_xmmm128, false)
        },
        "sha256rnds2" if bare && count == 2 => {
            two_operand(statement, Code::Sha256rnds2_xmm_xmmm128, false)
        },
        "sha1rnds4" if bare && count == 3 => {
            two_operand_immediate(statement, Code::Sha1rnds4_xmm_xmmm128_imm8, false)
        },
        _ => return None,
    })
}

/// Regular packed forms, in legacy SSE, VEX.128 and VEX.256 order.
fn packed_codes(mnemonic: &str) -> Option<(Option<Code>, Code, Code)> {
    macro_rules! forms {
        ($($name:literal => $sse:tt, $xmm:ident, $ymm:ident;)*) => {
            match mnemonic {
                $($name => Some((forms!(@sse $sse), Code::$xmm, Code::$ymm)),)*
                _ => None,
            }
        };
        (@sse -) => { None };
        (@sse $sse:ident) => { Some(Code::$sse) };
    }
    forms! {
        "addps" => Addps_xmm_xmmm128, VEX_Vaddps_xmm_xmm_xmmm128, VEX_Vaddps_ymm_ymm_ymmm256;
        "subps" => Subps_xmm_xmmm128, VEX_Vsubps_xmm_xmm_xmmm128, VEX_Vsubps_ymm_ymm_ymmm256;
        "mulps" => Mulps_xmm_xmmm128, VEX_Vmulps_xmm_xmm_xmmm128, VEX_Vmulps_ymm_ymm_ymmm256;
        "divps" => Divps_xmm_xmmm128, VEX_Vdivps_xmm_xmm_xmmm128, VEX_Vdivps_ymm_ymm_ymmm256;
        "addpd" => Addpd_xmm_xmmm128, VEX_Vaddpd_xmm_xmm_xmmm128, VEX_Vaddpd_ymm_ymm_ymmm256;
        "subpd" => Subpd_xmm_xmmm128, VEX_Vsubpd_xmm_xmm_xmmm128, VEX_Vsubpd_ymm_ymm_ymmm256;
        "mulpd" => Mulpd_xmm_xmmm128, VEX_Vmulpd_xmm_xmm_xmmm128, VEX_Vmulpd_ymm_ymm_ymmm256;
        "divpd" => Divpd_xmm_xmmm128, VEX_Vdivpd_xmm_xmm_xmmm128, VEX_Vdivpd_ymm_ymm_ymmm256;
        "minps" => Minps_xmm_xmmm128, VEX_Vminps_xmm_xmm_xmmm128, VEX_Vminps_ymm_ymm_ymmm256;
        "maxps" => Maxps_xmm_xmmm128, VEX_Vmaxps_xmm_xmm_xmmm128, VEX_Vmaxps_ymm_ymm_ymmm256;
        "minpd" => Minpd_xmm_xmmm128, VEX_Vminpd_xmm_xmm_xmmm128, VEX_Vminpd_ymm_ymm_ymmm256;
        "maxpd" => Maxpd_xmm_xmmm128, VEX_Vmaxpd_xmm_xmm_xmmm128, VEX_Vmaxpd_ymm_ymm_ymmm256;
        "andps" => Andps_xmm_xmmm128, VEX_Vandps_xmm_xmm_xmmm128, VEX_Vandps_ymm_ymm_ymmm256;
        "orps" => Orps_xmm_xmmm128, VEX_Vorps_xmm_xmm_xmmm128, VEX_Vorps_ymm_ymm_ymmm256;
        "xorps" => Xorps_xmm_xmmm128, VEX_Vxorps_xmm_xmm_xmmm128, VEX_Vxorps_ymm_ymm_ymmm256;
        "pand" => Pand_xmm_xmmm128, VEX_Vpand_xmm_xmm_xmmm128, VEX_Vpand_ymm_ymm_ymmm256;
        "pandn" => Pandn_xmm_xmmm128, VEX_Vpandn_xmm_xmm_xmmm128, VEX_Vpandn_ymm_ymm_ymmm256;
        "por" => Por_xmm_xmmm128, VEX_Vpor_xmm_xmm_xmmm128, VEX_Vpor_ymm_ymm_ymmm256;
        "pxor" => Pxor_xmm_xmmm128, VEX_Vpxor_xmm_xmm_xmmm128, VEX_Vpxor_ymm_ymm_ymmm256;
        "paddb" => Paddb_xmm_xmmm128, VEX_Vpaddb_xmm_xmm_xmmm128, VEX_Vpaddb_ymm_ymm_ymmm256;
        "paddw" => Paddw_xmm_xmmm128, VEX_Vpaddw_xmm_xmm_xmmm128, VEX_Vpaddw_ymm_ymm_ymmm256;
        "paddd" => Paddd_xmm_xmmm128, VEX_Vpaddd_xmm_xmm_xmmm128, VEX_Vpaddd_ymm_ymm_ymmm256;
        "psubw" => Psubw_xmm_xmmm128, VEX_Vpsubw_xmm_xmm_xmmm128, VEX_Vpsubw_ymm_ymm_ymmm256;
        "pcmpeqb" => Pcmpeqb_xmm_xmmm128, VEX_Vpcmpeqb_xmm_xmm_xmmm128, VEX_Vpcmpeqb_ymm_ymm_ymmm256;
        "pcmpeqd" => Pcmpeqd_xmm_xmmm128, VEX_Vpcmpeqd_xmm_xmm_xmmm128, VEX_Vpcmpeqd_ymm_ymm_ymmm256;
        "pcmpgtb" => Pcmpgtb_xmm_xmmm128, VEX_Vpcmpgtb_xmm_xmm_xmmm128, VEX_Vpcmpgtb_ymm_ymm_ymmm256;
        "pcmpgtw" => Pcmpgtw_xmm_xmmm128, VEX_Vpcmpgtw_xmm_xmm_xmmm128, VEX_Vpcmpgtw_ymm_ymm_ymmm256;
        "pmaxsw" => Pmaxsw_xmm_xmmm128, VEX_Vpmaxsw_xmm_xmm_xmmm128, VEX_Vpmaxsw_ymm_ymm_ymmm256;
        "pmaddubsw" => Pmaddubsw_xmm_xmmm128, VEX_Vpmaddubsw_xmm_xmm_xmmm128, VEX_Vpmaddubsw_ymm_ymm_ymmm256;
        "pmaddwd" => Pmaddwd_xmm_xmmm128, VEX_Vpmaddwd_xmm_xmm_xmmm128, VEX_Vpmaddwd_ymm_ymm_ymmm256;
        "packsswb" => Packsswb_xmm_xmmm128, VEX_Vpacksswb_xmm_xmm_xmmm128, VEX_Vpacksswb_ymm_ymm_ymmm256;
        "packssdw" => Packssdw_xmm_xmmm128, VEX_Vpackssdw_xmm_xmm_xmmm128, VEX_Vpackssdw_ymm_ymm_ymmm256;
        "punpcklbw" => Punpcklbw_xmm_xmmm128, VEX_Vpunpcklbw_xmm_xmm_xmmm128, VEX_Vpunpcklbw_ymm_ymm_ymmm256;
        "punpckhbw" => Punpckhbw_xmm_xmmm128, VEX_Vpunpckhbw_xmm_xmm_xmmm128, VEX_Vpunpckhbw_ymm_ymm_ymmm256;
        "punpcklwd" => Punpcklwd_xmm_xmmm128, VEX_Vpunpcklwd_xmm_xmm_xmmm128, VEX_Vpunpcklwd_ymm_ymm_ymmm256;
        "punpckhwd" => Punpckhwd_xmm_xmmm128, VEX_Vpunpckhwd_xmm_xmm_xmmm128, VEX_Vpunpckhwd_ymm_ymm_ymmm256;
        "fmadd231ps" => -, VEX_Vfmadd231ps_xmm_xmm_xmmm128, VEX_Vfmadd231ps_ymm_ymm_ymmm256;
        "fnmadd231ps" => -, VEX_Vfnmadd231ps_xmm_xmm_xmmm128, VEX_Vfnmadd231ps_ymm_ymm_ymmm256;
    }
}

/// A packed operation: `op destination, lhs, rhs` is the VEX form at either
/// width, and `op destination, source` is the SSE form at 128 bits and the
/// VEX form with the destination repeated as its first source at 256.
fn packed(statement: &Statement, sse: Option<Code>, xmm: Code, ymm: Code) -> Encoded {
    let vex = if statement.ymm() { ymm } else { xmm };
    match (statement.count(), sse) {
        (3, _) => three_operand(statement, vex),
        (2, Some(sse)) if !statement.ymm() => two_operand(statement, sse, false),
        (2, Some(_)) => {
            let destination = iced_vector_register(statement.xmm(0)?, true)?;
            emit(if statement.is_memory(1) {
                Instruction::with3(vex, destination, destination, statement.memory(1)?)
            } else {
                let source = iced_vector_register(statement.xmm(1)?, true)?;
                Instruction::with3(vex, destination, destination, source)
            })
        },
        _ => Err(EncodingError::InvalidOperandShape),
    }
}

/// `destination, source`, where the source is a vector register or memory.
fn two_operand(statement: &Statement, code: Code, ymm: bool) -> Encoded {
    let destination = iced_vector_register(statement.xmm(0)?, ymm)?;
    emit(if statement.is_memory(1) {
        Instruction::with2(code, destination, statement.memory(1)?)
    } else {
        let source = iced_vector_register(statement.xmm(1)?, ymm)?;
        Instruction::with2(code, destination, source)
    })
}

/// `destination, source, immediate`, where the source is a vector register
/// or memory.
fn two_operand_immediate(statement: &Statement, code: Code, ymm: bool) -> Encoded {
    let destination = statement.xmm(0)?;
    let immediate = statement.byte_immediate(2)?;
    source_with_immediate(statement, code, destination, i32::from(immediate), ymm)
}

fn source_with_immediate(
    statement: &Statement,
    code: Code,
    destination: Register,
    immediate: i32,
    ymm: bool,
) -> Encoded {
    let destination = iced_vector_register(destination, ymm)?;
    emit(if statement.is_memory(1) {
        Instruction::with3(code, destination, statement.memory(1)?, immediate)
    } else {
        let source = iced_vector_register(statement.xmm(1)?, ymm)?;
        Instruction::with3(code, destination, source, immediate)
    })
}

/// The VEX `destination, lhs, rhs`, where the rhs is a vector register or
/// memory.
fn three_operand(statement: &Statement, code: Code) -> Encoded {
    let ymm = statement.ymm();
    let destination = iced_vector_register(statement.xmm(0)?, ymm)?;
    let lhs = iced_vector_register(statement.xmm(1)?, ymm)?;
    emit(if statement.is_memory(2) {
        Instruction::with3(code, destination, lhs, statement.memory(2)?)
    } else {
        let rhs = iced_vector_register(statement.xmm(2)?, ymm)?;
        Instruction::with3(code, destination, lhs, rhs)
    })
}

/// The VEX `destination, lhs, rhs, immediate`, where the rhs is a vector
/// register or memory.
fn three_operand_immediate(statement: &Statement, code: Code, immediate: u8) -> Encoded {
    let ymm = statement.ymm();
    let destination = iced_vector_register(statement.xmm(0)?, ymm)?;
    let lhs = iced_vector_register(statement.xmm(1)?, ymm)?;
    let immediate = i32::from(immediate);
    emit(if statement.is_memory(2) {
        Instruction::with4(code, destination, lhs, statement.memory(2)?, immediate)
    } else {
        let rhs = iced_vector_register(statement.xmm(2)?, ymm)?;
        Instruction::with4(code, destination, lhs, rhs, immediate)
    })
}

/// A shift of a vector register by an immediate count, in place.
fn packed_shift(statement: &Statement, xmm: Code, vex_xmm: Code, ymm: Code) -> Encoded {
    let destination = statement.required_register(0)?;
    require_xmm(destination)?;
    let immediate_index = statement.count() - 1;
    let count = i32::from(statement.byte_immediate(immediate_index)?);
    match (statement.count(), statement.ymm()) {
        (2, false) => emit(Instruction::with2(
            xmm,
            iced_vector_register(destination, false)?,
            count,
        )),
        (2, true) => {
            let destination = iced_vector_register(destination, true)?;
            emit(Instruction::with3(ymm, destination, destination, count))
        },
        (3, false) => {
            let source = iced_vector_register(statement.xmm(1)?, false)?;
            emit(Instruction::with3(
                vex_xmm,
                iced_vector_register(destination, false)?,
                source,
                count,
            ))
        },
        (3, true) => {
            let source = iced_vector_register(statement.xmm(1)?, true)?;
            emit(Instruction::with3(
                ymm,
                iced_vector_register(destination, true)?,
                source,
                count,
            ))
        },
        _ => Err(EncodingError::InvalidOperandShape),
    }
}

/// pclmulqdq: the SSE `destination, source, immediate` at 128 bits, or the
/// VEX `destination, lhs, rhs, immediate` at either width.
fn carry_less_multiply(statement: &Statement) -> Encoded {
    let destination = statement.xmm(0)?;
    let immediate = statement.byte_immediate(statement.count() - 1)?;
    let ymm = statement.ymm();
    if statement.count() == 3 {
        if ymm {
            return Err(EncodingError::InvalidOperandShape);
        }
        return source_with_immediate(
            statement,
            Code::Pclmulqdq_xmm_xmmm128_imm8,
            destination,
            i32::from(immediate),
            false,
        );
    }
    let code = if ymm {
        Code::VEX_Vpclmulqdq_ymm_ymm_ymmm256_imm8
    } else {
        Code::VEX_Vpclmulqdq_xmm_xmm_xmmm128_imm8
    };
    three_operand_immediate(statement, code, immediate)
}

/// cmpps and cmppd, whose predicate is one of the 32 VEX comparisons.
fn packed_compare(statement: &Statement, code: Code) -> Encoded {
    let predicate = statement
        .byte_immediate(3)
        .ok()
        .filter(|predicate| *predicate <= 31)
        .ok_or(EncodingError::InvalidOperandShape)?;
    three_operand_immediate(statement, code, predicate)
}

/// cmpss and cmpsd, whose predicate is one of the 8 SSE comparisons.
fn scalar_compare(statement: &Statement, code: Code) -> Encoded {
    let destination = statement.xmm(0)?;
    let predicate = statement
        .byte_immediate(2)
        .ok()
        .filter(|predicate| *predicate <= 7)
        .ok_or(EncodingError::InvalidOperandShape)?;
    source_with_immediate(statement, code, destination, i32::from(predicate), false)
}

/// blendvps: `destination, lhs, rhs, mask`, all vector registers.
fn blend(statement: &Statement, code: Code) -> Encoded {
    let ymm = statement.ymm();
    let register = |index| iced_vector_register(statement.xmm(index)?, ymm);
    emit(Instruction::with4(
        code,
        register(0)?,
        register(1)?,
        register(2)?,
        register(3)?,
    ))
}

/// aeskeygenassist takes its source in a register only.
fn key_generation_assist(statement: &Statement) -> Encoded {
    let destination = statement.required_register(0)?;
    let source = statement.required_register(1)?;
    let round = statement.byte_immediate(2)?;
    require_xmm(destination)?;
    require_xmm(source)?;
    emit(Instruction::with3(
        Code::Aeskeygenassist_xmm_xmmm128_imm8,
        iced_vector_register(destination, false)?,
        iced_vector_register(source, false)?,
        i32::from(round),
    ))
}
