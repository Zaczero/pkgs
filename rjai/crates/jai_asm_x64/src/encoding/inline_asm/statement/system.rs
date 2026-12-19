//! System instructions: operand-free forms, privileged state, port I/O,
//! repeated string operations, and instructions whose operands only name the
//! registers the instruction fixes.

use super::*;

type StringForm = fn(u32) -> Result<Instruction, iced_x86::IcedError>;

pub(super) fn encode(statement: &Statement) -> Option<Encoded> {
    if let Some(instruction) = statement.fixed_instruction {
        use crate::InlineAsmFixedInstructionKind as Fixed;
        match instruction.kind {
            Fixed::Syscall => return Some(fixed_bare(statement, Code::Syscall)),
            Fixed::Lahf => return Some(fixed_bare(statement, Code::Lahf)),
            Fixed::Sahf => return Some(fixed_bare(statement, Code::Sahf)),
            Fixed::Rdmsr => return Some(fixed_bare(statement, Code::Rdmsr)),
            Fixed::Wrmsr => return Some(fixed_bare(statement, Code::Wrmsr)),
            Fixed::Rdtsc => return Some(fixed_bare(statement, Code::Rdtsc)),
            Fixed::Rdtscp => return Some(fixed_bare(statement, Code::Rdtscp)),
            Fixed::Rdpmc => return Some(fixed_bare(statement, Code::Rdpmc)),
            Fixed::Xgetbv => return Some(fixed_bare(statement, Code::Xgetbv)),
            Fixed::Xsetbv => return Some(fixed_bare(statement, Code::Xsetbv)),
            Fixed::Cpuid => return Some(fixed_bare(statement, Code::Cpuid)),
            Fixed::In | Fixed::Out => return Some(port_io(statement)),
            Fixed::RepMovs => {
                return Some(repeated_string(statement, [
                    Instruction::with_rep_movsb,
                    Instruction::with_rep_movsw,
                    Instruction::with_rep_movsd,
                    Instruction::with_rep_movsq,
                ]));
            },
            Fixed::RepStos => {
                return Some(repeated_string(statement, [
                    Instruction::with_rep_stosb,
                    Instruction::with_rep_stosw,
                    Instruction::with_rep_stosd,
                    Instruction::with_rep_stosq,
                ]));
            },
            Fixed::RepeCmps => {
                return Some(repeated_string(statement, [
                    Instruction::with_repe_cmpsb,
                    Instruction::with_repe_cmpsw,
                    Instruction::with_repe_cmpsd,
                    Instruction::with_repe_cmpsq,
                ]));
            },
            Fixed::RepneCmps => {
                return Some(repeated_string(statement, [
                    Instruction::with_repne_cmpsb,
                    Instruction::with_repne_cmpsw,
                    Instruction::with_repne_cmpsd,
                    Instruction::with_repne_cmpsq,
                ]));
            },
            _ => {},
        }
    }
    let bare = statement.width().is_none();
    let count = statement.count();
    Some(match statement.base.as_str() {
        "nop" if bare && count == 0 => Ok(Instruction::with(Code::Nopd)),
        "pause" if bare && count == 0 => Ok(Instruction::with(Code::Pause)),
        "int3" if bare && count == 0 => Ok(Instruction::with(Code::Int3)),
        "lfence" if bare && count == 0 => Ok(Instruction::with(Code::Lfence)),
        "sfence" if bare && count == 0 => Ok(Instruction::with(Code::Sfence)),
        "mfence" if bare && count == 0 => Ok(Instruction::with(Code::Mfence)),
        "cli" if bare && count == 0 => Ok(Instruction::with(Code::Cli)),
        "sti" if bare && count == 0 => Ok(Instruction::with(Code::Sti)),
        "hlt" if bare && count == 0 => Ok(Instruction::with(Code::Hlt)),
        "clc" if bare && count == 0 => Ok(Instruction::with(Code::Clc)),
        "stc" if bare && count == 0 => Ok(Instruction::with(Code::Stc)),
        "cmc" if bare && count == 0 => Ok(Instruction::with(Code::Cmc)),
        "cld" if bare && count == 0 => Ok(Instruction::with(Code::Cld)),
        "std" if bare && count == 0 => Ok(Instruction::with(Code::Std)),
        "serialize" if bare && count == 0 => Ok(Instruction::with(Code::Serialize)),
        "sysret" if bare && count == 0 => Ok(Instruction::with(Code::Sysretq)),
        "prefetchnta" if bare && count == 1 => memory_only(statement, Code::Prefetchnta_m8),
        "prefetcht0" if bare && count == 1 => memory_only(statement, Code::Prefetcht0_m8),
        "prefetcht1" if bare && count == 1 => memory_only(statement, Code::Prefetcht1_m8),
        "prefetcht2" if bare && count == 1 => memory_only(statement, Code::Prefetcht2_m8),
        "prefetchw" if bare && count == 1 => memory_only(statement, Code::Prefetchw_m8),
        "lgdt" if bare && count == 1 => memory_only(statement, Code::Lgdt_m1664),
        "lidt" if bare && count == 1 => memory_only(statement, Code::Lidt_m1664),
        "invlpg" if bare && count == 1 => memory_only(statement, Code::Invlpg_m),
        "ldmxcsr" if bare && count == 1 => memory_only(statement, Code::Ldmxcsr_m32),
        "stmxcsr" if bare && count == 1 => memory_only(statement, Code::Stmxcsr_m32),
        "clflush" if bare && count == 1 => memory_only(statement, Code::Clflush_m8),
        "clflushopt" if bare && count == 1 => memory_only(statement, Code::Clflushopt_m8),
        "clwb" if bare && count == 1 => memory_only(statement, Code::Clwb_m8),
        // The FS and GS forms share one FSGSBASE operand contract.
        "rdfsbase" if bare && count == 1 => segment_base(statement, Code::Rdfsbase_r64),
        "wrfsbase" if bare && count == 1 => segment_base(statement, Code::Wrfsbase_r64),
        "rdgsbase" if bare && count == 1 => segment_base(statement, Code::Rdgsbase_r64),
        "wrgsbase" if bare && count == 1 => segment_base(statement, Code::Wrgsbase_r64),
        "get_cr0" if bare && count == 1 => {
            read_control(statement, Code::Mov_r64_cr, IcedRegister::CR0)
        },
        "get_cr2" if bare && count == 1 => {
            read_control(statement, Code::Mov_r64_cr, IcedRegister::CR2)
        },
        "get_cr3" if bare && count == 1 => {
            read_control(statement, Code::Mov_r64_cr, IcedRegister::CR3)
        },
        "get_cr4" if bare && count == 1 => {
            read_control(statement, Code::Mov_r64_cr, IcedRegister::CR4)
        },
        "get_dr6" if bare && count == 1 => {
            read_control(statement, Code::Mov_r64_dr, IcedRegister::DR6)
        },
        "set_cr0" if bare && count == 1 => write_control(statement, IcedRegister::CR0),
        "set_cr3" if bare && count == 1 => write_control(statement, IcedRegister::CR3),
        "set_cr4" if bare && count == 1 => write_control(statement, IcedRegister::CR4),
        "int" if count == 1 => interrupt(statement),
        _ => return None,
    })
}

fn fixed_bare(statement: &Statement, code: Code) -> Encoded {
    if statement.width().is_some() {
        return Err(EncodingError::InvalidOperandShape);
    }
    fixed(statement, code)
}

fn memory_only(statement: &Statement, code: Code) -> Encoded {
    emit(Instruction::with1(code, statement.memory(0)?))
}

fn interrupt(statement: &Statement) -> Encoded {
    let vector = statement.byte_immediate(0)?;
    emit(Instruction::with1(Code::Int_imm8, i32::from(vector)))
}

fn segment_base(statement: &Statement, code: Code) -> Encoded {
    let register = statement.required_register(0)?;
    emit(Instruction::with1(code, iced_register(register)?))
}

fn read_control(statement: &Statement, code: Code, control: IcedRegister) -> Encoded {
    let register = statement.required_register(0)?;
    emit(Instruction::with2(code, iced_register(register)?, control))
}

fn write_control(statement: &Statement, control: IcedRegister) -> Encoded {
    let register = statement.required_register(0)?;
    emit(Instruction::with2(
        Code::Mov_cr_r64,
        control,
        iced_register(register)?,
    ))
}

/// `in destination, port` and `out port, value`, where the port is an 8-bit
/// immediate or DX.
fn port_io(statement: &Statement) -> Encoded {
    use ScalarAsmWidth::{Byte, Dword, Qword, Word};
    let out = statement.base == "out";
    let (data, port) = if out { (1, 0) } else { (0, 1) };
    let width = statement
        .explicit_width()
        .filter(|width| !matches!(width, Qword))
        .ok_or(EncodingError::InvalidOperandShape)?;
    statement.validate_fixed_operands()?;
    let register = width.iced_register(statement.required_register(data)?)?;
    let (immediate_code, dx_code) = match (out, width) {
        (true, Byte) => (Code::Out_imm8_AL, Code::Out_DX_AL),
        (true, Word) => (Code::Out_imm8_AX, Code::Out_DX_AX),
        (true, _) => (Code::Out_imm8_EAX, Code::Out_DX_EAX),
        (false, Byte) => (Code::In_AL_imm8, Code::In_AL_DX),
        (false, Word) => (Code::In_AX_imm8, Code::In_AX_DX),
        (false, Dword | Qword) => (Code::In_EAX_imm8, Code::In_EAX_DX),
    };
    let instruction = if let Some(number) = statement.integer(port) {
        let number =
            i32::from(u8::try_from(number).map_err(|_| EncodingError::InvalidOperandShape)?);
        if out {
            Instruction::with2(immediate_code, number, register)
        } else {
            Instruction::with2(immediate_code, register, number)
        }
    } else if statement.register(port) == Some(Register::Rdx) {
        if out {
            Instruction::with2(dx_code, IcedRegister::DX, register)
        } else {
            Instruction::with2(dx_code, register, IcedRegister::DX)
        }
    } else {
        return Err(EncodingError::InvalidOperandShape);
    };
    emit(instruction)
}

fn repeated_string(statement: &Statement, [byte, word, dword, qword]: [StringForm; 4]) -> Encoded {
    let form = match statement.explicit_width() {
        Some(ScalarAsmWidth::Byte) => byte,
        Some(ScalarAsmWidth::Word) => word,
        Some(ScalarAsmWidth::Dword) => dword,
        Some(ScalarAsmWidth::Qword) => qword,
        None => return Err(EncodingError::InvalidOperandShape),
    };
    statement.validate_fixed_operands()?;
    emit(form(64))
}
