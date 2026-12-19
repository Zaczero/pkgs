//! Integer forms: moves and binary arithmetic, tests and compares,
//! multiplication and division, unary operations, sign and zero extension,
//! and atomic exchanges.

use ScalarAsmWidth::{Byte, Dword, Qword, Word};

use super::*;

pub(super) fn encode(statement: &Statement) -> Option<Encoded> {
    if let Some(encoded) = encode_fixed_instruction(statement) {
        return Some(encoded);
    }
    let count = statement.count();
    let width = statement.operand_width();
    let locked = statement.base.starts_with("lock_");
    Some(match statement.base.as_str() {
        "mov"
            if count == 2
                && let Some(width) = width =>
        {
            scalar_move(statement, width)
        },
        "add" | "lock_add"
            if count == 2
                && let Some(width) = width =>
        {
            arithmetic(statement, width, &ADD, locked)
        },
        "sub" | "lock_sub"
            if count == 2
                && let Some(width) = width =>
        {
            arithmetic(statement, width, &SUB, locked)
        },
        "adc" | "lock_adc"
            if count == 2
                && let Some(width) = width =>
        {
            arithmetic(statement, width, &ADC, locked)
        },
        "sbb" | "lock_sbb"
            if count == 2
                && let Some(width) = width =>
        {
            arithmetic(statement, width, &SBB, locked)
        },
        "and" | "lock_and"
            if count == 2
                && let Some(width) = width =>
        {
            arithmetic(statement, width, &AND, locked)
        },
        "or" | "lock_or"
            if count == 2
                && let Some(width) = width =>
        {
            arithmetic(statement, width, &OR, locked)
        },
        "xor" | "lock_xor"
            if count == 2
                && let Some(width) = width =>
        {
            arithmetic(statement, width, &XOR, locked)
        },
        "cmp"
            if count == 2
                && let Some(width) = width =>
        {
            arithmetic(statement, width, &CMP, false)
        },
        "test"
            if count == 2
                && let Some(width) = width =>
        {
            test(statement, width)
        },
        "lea" if count == 2 => lea(statement),
        "movsxbw" if count == 2 => extend(statement, Code::Movsx_r16_rm8, Word, Byte),
        "movsxbd" if count == 2 => extend(statement, Code::Movsx_r32_rm8, Dword, Byte),
        "movsxbq" if count == 2 => extend(statement, Code::Movsx_r64_rm8, Qword, Byte),
        "movsxwd" if count == 2 => extend(statement, Code::Movsx_r32_rm16, Dword, Word),
        "movsxwq" if count == 2 => extend(statement, Code::Movsx_r64_rm16, Qword, Word),
        "movsxd" | "movsxdq" if count == 2 => {
            extend(statement, Code::Movsxd_r64_rm32, Qword, Dword)
        },
        "movzxbw" if count == 2 => extend(statement, Code::Movzx_r16_rm8, Word, Byte),
        "movzxbd" if count == 2 => extend(statement, Code::Movzx_r32_rm8, Dword, Byte),
        "movzxbq" if count == 2 => extend(statement, Code::Movzx_r64_rm8, Qword, Byte),
        "movzxwd" if count == 2 => extend(statement, Code::Movzx_r32_rm16, Dword, Word),
        "movzxwq" if count == 2 => extend(statement, Code::Movzx_r64_rm16, Qword, Word),
        "imul"
            if (count == 2 || count == 3)
                && let Some(width) = width =>
        {
            signed_multiply(statement, width)
        },
        "not"
            if count == 1
                && let Some(width) = width =>
        {
            unary(statement, width, [
                Code::Not_rm8,
                Code::Not_rm16,
                Code::Not_rm32,
                Code::Not_rm64,
            ])
        },
        "neg"
            if count == 1
                && let Some(width) = width =>
        {
            unary(statement, width, [
                Code::Neg_rm8,
                Code::Neg_rm16,
                Code::Neg_rm32,
                Code::Neg_rm64,
            ])
        },
        "inc"
            if count == 1
                && let Some(width) = width =>
        {
            unary(statement, width, [
                Code::Inc_rm8,
                Code::Inc_rm16,
                Code::Inc_rm32,
                Code::Inc_rm64,
            ])
        },
        "dec"
            if count == 1
                && let Some(width) = width =>
        {
            unary(statement, width, [
                Code::Dec_rm8,
                Code::Dec_rm16,
                Code::Dec_rm32,
                Code::Dec_rm64,
            ])
        },
        "lock_not"
            if count == 1
                && statement.is_memory(0)
                && let Some(width) = width =>
        {
            locked_unary(statement, width, [
                Code::Not_rm8,
                Code::Not_rm16,
                Code::Not_rm32,
                Code::Not_rm64,
            ])
        },
        "lock_neg"
            if count == 1
                && statement.is_memory(0)
                && let Some(width) = width =>
        {
            locked_unary(statement, width, [
                Code::Neg_rm8,
                Code::Neg_rm16,
                Code::Neg_rm32,
                Code::Neg_rm64,
            ])
        },
        "lock_inc"
            if count == 1
                && statement.is_memory(0)
                && let Some(width) = width =>
        {
            locked_unary(statement, width, [
                Code::Inc_rm8,
                Code::Inc_rm16,
                Code::Inc_rm32,
                Code::Inc_rm64,
            ])
        },
        "lock_dec"
            if count == 1
                && statement.is_memory(0)
                && let Some(width) = width =>
        {
            locked_unary(statement, width, [
                Code::Dec_rm8,
                Code::Dec_rm16,
                Code::Dec_rm32,
                Code::Dec_rm64,
            ])
        },
        "adcx" if count == 2 => {
            carry_chain_add(statement, [Code::Adcx_r32_rm32, Code::Adcx_r64_rm64])
        },
        "adox" if count == 2 => {
            carry_chain_add(statement, [Code::Adox_r32_rm32, Code::Adox_r64_rm64])
        },
        // The register operand comes first for xchg and last for xadd and
        // cmpxchg; memory is the destination in all three.
        "xchg" | "lock_xchg" if count == 2 => exchange(
            statement,
            0,
            [
                Code::Xchg_rm8_r8,
                Code::Xchg_rm16_r16,
                Code::Xchg_rm32_r32,
                Code::Xchg_rm64_r64,
            ],
            locked,
        ),
        "xadd" | "lock_xadd" if count == 2 => exchange(
            statement,
            1,
            [
                Code::Xadd_rm8_r8,
                Code::Xadd_rm16_r16,
                Code::Xadd_rm32_r32,
                Code::Xadd_rm64_r64,
            ],
            locked,
        ),
        _ => return None,
    })
}

fn encode_fixed_instruction(statement: &Statement) -> Option<Encoded> {
    use crate::InlineAsmFixedInstructionKind as Fixed;
    let instruction = statement.fixed_instruction?;
    Some(match instruction.kind {
        Fixed::Cbw | Fixed::Cwde | Fixed::Cdqe | Fixed::Cwd | Fixed::Cdq | Fixed::Cqo => {
            if statement.width().is_some() {
                Err(EncodingError::InvalidOperandShape)
            } else {
                let code = match instruction.kind {
                    Fixed::Cbw => Code::Cbw,
                    Fixed::Cwde => Code::Cwde,
                    Fixed::Cdqe => Code::Cdqe,
                    Fixed::Cwd => Code::Cwd,
                    Fixed::Cdq => Code::Cdq,
                    Fixed::Cqo => Code::Cqo,
                    _ => unreachable!(),
                };
                fixed(statement, code)
            }
        },
        Fixed::Mul => accumulator_multiply_divide(statement, [
            Code::Mul_rm8,
            Code::Mul_rm16,
            Code::Mul_rm32,
            Code::Mul_rm64,
        ]),
        Fixed::Div => accumulator_multiply_divide(statement, [
            Code::Div_rm8,
            Code::Div_rm16,
            Code::Div_rm32,
            Code::Div_rm64,
        ]),
        Fixed::Idiv => accumulator_multiply_divide(statement, [
            Code::Idiv_rm8,
            Code::Idiv_rm16,
            Code::Idiv_rm32,
            Code::Idiv_rm64,
        ]),
        Fixed::Cmpxchg | Fixed::LockCmpxchg => statement.validate_fixed_operands().and_then(|()| {
            exchange(
                statement,
                1,
                [
                    Code::Cmpxchg_rm8_r8,
                    Code::Cmpxchg_rm16_r16,
                    Code::Cmpxchg_rm32_r32,
                    Code::Cmpxchg_rm64_r64,
                ],
                instruction.kind == Fixed::LockCmpxchg,
            )
        }),
        Fixed::Cmpxchg8b | Fixed::LockCmpxchg8b => {
            statement.validate_fixed_operands().and_then(|()| {
                compare_exchange_memory(
                    statement,
                    Code::Cmpxchg8b_m64,
                    instruction.kind == Fixed::LockCmpxchg8b,
                )
            })
        },
        Fixed::Cmpxchg16b | Fixed::LockCmpxchg16b => {
            statement.validate_fixed_operands().and_then(|()| {
                compare_exchange_memory(
                    statement,
                    Code::Cmpxchg16b_m128,
                    instruction.kind == Fixed::LockCmpxchg16b,
                )
            })
        },
        _ => return None,
    })
}

/// Register-from-r/m and r/m-from-register codes at each width.
struct Transfer {
    load: [Code; 4],
    store: [Code; 4],
}

/// A binary operation's transfer codes and its r/m-with-immediate codes.
struct Arithmetic {
    transfer: Transfer,
    immediate: [Code; 4],
}

const MOV: Transfer = Transfer {
    load: [
        Code::Mov_r8_rm8,
        Code::Mov_r16_rm16,
        Code::Mov_r32_rm32,
        Code::Mov_r64_rm64,
    ],
    store: [
        Code::Mov_rm8_r8,
        Code::Mov_rm16_r16,
        Code::Mov_rm32_r32,
        Code::Mov_rm64_r64,
    ],
};

const ADD: Arithmetic = Arithmetic {
    transfer: Transfer {
        load: [
            Code::Add_r8_rm8,
            Code::Add_r16_rm16,
            Code::Add_r32_rm32,
            Code::Add_r64_rm64,
        ],
        store: [
            Code::Add_rm8_r8,
            Code::Add_rm16_r16,
            Code::Add_rm32_r32,
            Code::Add_rm64_r64,
        ],
    },
    immediate: [
        Code::Add_rm8_imm8,
        Code::Add_rm16_imm16,
        Code::Add_rm32_imm32,
        Code::Add_rm64_imm32,
    ],
};

const SUB: Arithmetic = Arithmetic {
    transfer: Transfer {
        load: [
            Code::Sub_r8_rm8,
            Code::Sub_r16_rm16,
            Code::Sub_r32_rm32,
            Code::Sub_r64_rm64,
        ],
        store: [
            Code::Sub_rm8_r8,
            Code::Sub_rm16_r16,
            Code::Sub_rm32_r32,
            Code::Sub_rm64_r64,
        ],
    },
    immediate: [
        Code::Sub_rm8_imm8,
        Code::Sub_rm16_imm16,
        Code::Sub_rm32_imm32,
        Code::Sub_rm64_imm32,
    ],
};

const ADC: Arithmetic = Arithmetic {
    transfer: Transfer {
        load: [
            Code::Adc_r8_rm8,
            Code::Adc_r16_rm16,
            Code::Adc_r32_rm32,
            Code::Adc_r64_rm64,
        ],
        store: [
            Code::Adc_rm8_r8,
            Code::Adc_rm16_r16,
            Code::Adc_rm32_r32,
            Code::Adc_rm64_r64,
        ],
    },
    immediate: [
        Code::Adc_rm8_imm8,
        Code::Adc_rm16_imm16,
        Code::Adc_rm32_imm32,
        Code::Adc_rm64_imm32,
    ],
};

const SBB: Arithmetic = Arithmetic {
    transfer: Transfer {
        load: [
            Code::Sbb_r8_rm8,
            Code::Sbb_r16_rm16,
            Code::Sbb_r32_rm32,
            Code::Sbb_r64_rm64,
        ],
        store: [
            Code::Sbb_rm8_r8,
            Code::Sbb_rm16_r16,
            Code::Sbb_rm32_r32,
            Code::Sbb_rm64_r64,
        ],
    },
    immediate: [
        Code::Sbb_rm8_imm8,
        Code::Sbb_rm16_imm16,
        Code::Sbb_rm32_imm32,
        Code::Sbb_rm64_imm32,
    ],
};

const AND: Arithmetic = Arithmetic {
    transfer: Transfer {
        load: [
            Code::And_r8_rm8,
            Code::And_r16_rm16,
            Code::And_r32_rm32,
            Code::And_r64_rm64,
        ],
        store: [
            Code::And_rm8_r8,
            Code::And_rm16_r16,
            Code::And_rm32_r32,
            Code::And_rm64_r64,
        ],
    },
    immediate: [
        Code::And_rm8_imm8,
        Code::And_rm16_imm16,
        Code::And_rm32_imm32,
        Code::And_rm64_imm32,
    ],
};

const OR: Arithmetic = Arithmetic {
    transfer: Transfer {
        load: [
            Code::Or_r8_rm8,
            Code::Or_r16_rm16,
            Code::Or_r32_rm32,
            Code::Or_r64_rm64,
        ],
        store: [
            Code::Or_rm8_r8,
            Code::Or_rm16_r16,
            Code::Or_rm32_r32,
            Code::Or_rm64_r64,
        ],
    },
    immediate: [
        Code::Or_rm8_imm8,
        Code::Or_rm16_imm16,
        Code::Or_rm32_imm32,
        Code::Or_rm64_imm32,
    ],
};

const XOR: Arithmetic = Arithmetic {
    transfer: Transfer {
        load: [
            Code::Xor_r8_rm8,
            Code::Xor_r16_rm16,
            Code::Xor_r32_rm32,
            Code::Xor_r64_rm64,
        ],
        store: [
            Code::Xor_rm8_r8,
            Code::Xor_rm16_r16,
            Code::Xor_rm32_r32,
            Code::Xor_rm64_r64,
        ],
    },
    immediate: [
        Code::Xor_rm8_imm8,
        Code::Xor_rm16_imm16,
        Code::Xor_rm32_imm32,
        Code::Xor_rm64_imm32,
    ],
};

const CMP: Arithmetic = Arithmetic {
    transfer: Transfer {
        load: [
            Code::Cmp_r8_rm8,
            Code::Cmp_r16_rm16,
            Code::Cmp_r32_rm32,
            Code::Cmp_r64_rm64,
        ],
        store: [
            Code::Cmp_rm8_r8,
            Code::Cmp_rm16_r16,
            Code::Cmp_rm32_r32,
            Code::Cmp_rm64_r64,
        ],
    },
    immediate: [
        Code::Cmp_rm8_imm8,
        Code::Cmp_rm16_imm16,
        Code::Cmp_rm32_imm32,
        Code::Cmp_rm64_imm32,
    ],
};

/// `mov` between registers and memory, or of an integer or float immediate
/// into a register.
fn scalar_move(statement: &Statement, width: ScalarAsmWidth) -> Encoded {
    let text = statement.operands[1];
    let code = width.move_code();
    let Some(immediate) = width.immediate(text)? else {
        return transfer(statement, width, &MOV);
    };
    let destination = width.iced_register(statement.required_register(0)?)?;
    emit(match (code, immediate) {
        (Code::Mov_r8_imm8, ScalarMoveImmediate::Integer(value))
        | (Code::Mov_r16_imm16, ScalarMoveImmediate::Integer(value)) => Instruction::with2(
            code,
            destination,
            i32::try_from(value).map_err(|_| EncodingError::InvalidOperandShape)?,
        ),
        (Code::Mov_r32_imm32, ScalarMoveImmediate::Integer(value)) => Instruction::with2(
            code,
            destination,
            u32::try_from(value)
                .ok()
                .or_else(|| i32::try_from(value).ok().map(|value| value as u32))
                .ok_or(EncodingError::InvalidOperandShape)?,
        ),
        (Code::Mov_r32_imm32, ScalarMoveImmediate::Float32(bits)) => {
            Instruction::with2(code, destination, bits)
        },
        (Code::Mov_r64_imm64, ScalarMoveImmediate::Integer(value)) => {
            Instruction::with2(code, destination, value)
        },
        (Code::Mov_r64_imm64, ScalarMoveImmediate::Float64(bits)) => {
            Instruction::with2(code, destination, bits as i64)
        },
        _ => return Err(EncodingError::InvalidOperandShape),
    })
}

/// A binary operation with an immediate, register or memory source. Only a
/// memory destination takes a lock prefix.
fn arithmetic(
    statement: &Statement,
    width: ScalarAsmWidth,
    codes: &Arithmetic,
    locked: bool,
) -> Encoded {
    let memory_destination = statement.is_memory(0);
    if locked && !memory_destination {
        return Err(EncodingError::InvalidOperandShape);
    }
    let mut instruction = if let Some(immediate) = statement.integer(1) {
        let code = width.select(codes.immediate);
        let narrow = || i32::try_from(immediate).map_err(|_| EncodingError::InvalidOperandShape);
        if memory_destination {
            Instruction::with2(code, statement.memory(0)?, narrow()?)
        } else {
            let destination = width.iced_register(statement.required_register(0)?)?;
            Instruction::with2(code, destination, narrow()?)
        }
        .map_err(|error| EncodingError::Encoder(error.to_string()))?
    } else {
        transfer(statement, width, &codes.transfer)?
    };
    instruction.set_has_lock_prefix(locked);
    Ok(instruction)
}

/// A two-operand form whose operands are two registers, or a register and
/// memory in either order.
fn transfer(
    statement: &Statement,
    width: ScalarAsmWidth,
    codes: &Transfer,
) -> Result<Instruction, EncodingError> {
    let register = |index| width.iced_register(statement.required_register(index)?);
    if statement.is_memory(0) {
        Instruction::with2(
            width.select(codes.store),
            statement.memory(0)?,
            register(1)?,
        )
    } else if statement.is_memory(1) {
        let memory = statement.memory(1)?;
        Instruction::with2(width.select(codes.load), register(0)?, memory)
    } else {
        Instruction::with2(width.select(codes.load), register(0)?, register(1)?)
    }
    .map_err(|error| EncodingError::Encoder(error.to_string()))
}

fn test(statement: &Statement, width: ScalarAsmWidth) -> Encoded {
    let memory_destination = statement.is_memory(0);
    emit(if let Some(immediate) = statement.integer(1) {
        let code = width.select([
            Code::Test_rm8_imm8,
            Code::Test_rm16_imm16,
            Code::Test_rm32_imm32,
            Code::Test_rm64_imm32,
        ]);
        let narrow = || i32::try_from(immediate).map_err(|_| EncodingError::InvalidOperandShape);
        if memory_destination {
            Instruction::with2(code, statement.memory(0)?, narrow()?)
        } else {
            let destination = width.iced_register(statement.required_register(0)?)?;
            Instruction::with2(code, destination, narrow()?)
        }
    } else {
        let source = statement.required_register(1)?;
        let code = width.select([
            Code::Test_rm8_r8,
            Code::Test_rm16_r16,
            Code::Test_rm32_r32,
            Code::Test_rm64_r64,
        ]);
        if memory_destination {
            Instruction::with2(code, statement.memory(0)?, width.iced_register(source)?)
        } else {
            let destination = width.iced_register(statement.required_register(0)?)?;
            Instruction::with2(code, destination, width.iced_register(source)?)
        }
    })
}

fn lea(statement: &Statement) -> Encoded {
    let destination = statement.required_register(0)?;
    let memory = statement.memory(1)?;
    let (width, code) = statement
        .explicit_width()
        .and_then(|width| {
            let code =
                width.select_from_word([Code::Lea_r16_m, Code::Lea_r32_m, Code::Lea_r64_m])?;
            Some((width, code))
        })
        .ok_or(EncodingError::InvalidOperandShape)?;
    emit(Instruction::with2(
        code,
        width.iced_register(destination)?,
        memory,
    ))
}

/// Sign or zero extension of a narrower register or memory source.
fn extend(
    statement: &Statement,
    code: Code,
    destination: ScalarAsmWidth,
    source: ScalarAsmWidth,
) -> Encoded {
    let destination_register = statement.required_register(0)?;
    let destination = destination.iced_register(destination_register)?;
    emit(if statement.is_memory(1) {
        Instruction::with2(code, destination, statement.memory(1)?)
    } else {
        let source = source.iced_register(statement.required_register(1)?)?;
        Instruction::with2(code, destination, source)
    })
}

/// `imul destination, source` and `imul destination, source, immediate`.
fn signed_multiply(statement: &Statement, width: ScalarAsmWidth) -> Encoded {
    let destination = width.iced_register(statement.required_register(0)?)?;
    let source_is_memory = statement.is_memory(1);
    let source = || width.iced_register(statement.required_register(1)?);
    let (register_code, byte_immediate_code, immediate_code) = width
        .select_from_word([
            (
                Code::Imul_r16_rm16,
                Code::Imul_r16_rm16_imm8,
                Code::Imul_r16_rm16_imm16,
            ),
            (
                Code::Imul_r32_rm32,
                Code::Imul_r32_rm32_imm8,
                Code::Imul_r32_rm32_imm32,
            ),
            (
                Code::Imul_r64_rm64,
                Code::Imul_r64_rm64_imm8,
                Code::Imul_r64_rm64_imm32,
            ),
        ])
        .ok_or(EncodingError::InvalidOperandShape)?;
    if statement.count() == 2 {
        return emit(if source_is_memory {
            Instruction::with2(register_code, destination, statement.memory(1)?)
        } else {
            Instruction::with2(register_code, destination, source()?)
        });
    }
    let immediate = statement
        .integer(2)
        .ok_or(EncodingError::InvalidOperandShape)?;
    let code = if i8::try_from(immediate).is_ok() {
        byte_immediate_code
    } else {
        immediate_code
    };
    let immediate = i32::try_from(immediate).map_err(|_| EncodingError::InvalidOperandShape)?;
    emit(if source_is_memory {
        Instruction::with3(code, destination, statement.memory(1)?, immediate)
    } else {
        Instruction::with3(code, destination, source()?, immediate)
    })
}

/// mul, div and idiv name their implicit accumulator: `rax, source` or
/// `rdx, rax, source`.
fn accumulator_multiply_divide(statement: &Statement, codes: [Code; 4]) -> Encoded {
    let width = statement
        .operand_width()
        .ok_or(EncodingError::InvalidOperandShape)?;
    let operand = if statement.count() == 2 { 1 } else { 2 };
    statement.validate_fixed_operands()?;
    let code = width.select(codes);
    emit(if statement.is_memory(operand) {
        Instruction::with1(code, statement.memory(operand)?)
    } else {
        Instruction::with1(
            code,
            width.iced_register(statement.required_register(operand)?)?,
        )
    })
}

fn unary(statement: &Statement, width: ScalarAsmWidth, codes: [Code; 4]) -> Encoded {
    let code = width.select(codes);
    emit(if statement.is_memory(0) {
        Instruction::with1(code, statement.memory(0)?)
    } else {
        Instruction::with1(code, width.iced_register(statement.required_register(0)?)?)
    })
}

fn locked_unary(statement: &Statement, width: ScalarAsmWidth, codes: [Code; 4]) -> Encoded {
    emit_locked(
        Instruction::with1(width.select(codes), statement.memory(0)?),
        true,
    )
}

/// adcx and adox, which exist only at 32 and 64 bits.
fn carry_chain_add(statement: &Statement, codes: [Code; 2]) -> Encoded {
    let destination = statement.required_register(0)?;
    let (width, code) = statement
        .explicit_width()
        .and_then(|width| Some((width, width.select_from_dword(codes)?)))
        .ok_or(EncodingError::InvalidOperandShape)?;
    let destination = width.iced_register(destination)?;
    emit(if statement.is_memory(1) {
        Instruction::with2(code, destination, statement.memory(1)?)
    } else {
        let source = width.iced_register(statement.required_register(1)?)?;
        Instruction::with2(code, destination, source)
    })
}

/// An exchange of a register with memory, which is the destination.
fn exchange(statement: &Statement, register: usize, codes: [Code; 4], locked: bool) -> Encoded {
    let source = statement.required_register(register)?;
    let memory = statement.memory(1 - register)?;
    let width = statement
        .explicit_width()
        .ok_or(EncodingError::InvalidOperandShape)?;
    emit_locked(
        Instruction::with2(width.select(codes), memory, width.iced_register(source)?),
        locked,
    )
}

/// cmpxchg8b and cmpxchg16b, whose only operand is the memory compared.
fn compare_exchange_memory(statement: &Statement, code: Code, locked: bool) -> Encoded {
    emit_locked(Instruction::with1(code, statement.memory(0)?), locked)
}
