//! Encoding of one inline-assembly statement: splitting it into base
//! mnemonic, width suffix and operands, and handing it to the family of
//! instructions that owns the mnemonic.

mod bits;
mod condition;
mod integer;
mod system;
mod vector_arithmetic;
mod vector_data;

use super::*;

type Encoded = Result<Instruction, EncodingError>;

/// Assemble one inline-assembly statement, resolving binding names to the
/// registers they were given.
pub fn encode_inline_asm_statement(
    mnemonic: &str,
    operands: &str,
    bindings: &[(&str, Register)],
) -> Result<Vec<u8>, EncodingError> {
    let operands = operands
        .split(',')
        .map(str::trim)
        .filter(|operand| !operand.is_empty())
        .collect::<Vec<_>>();
    select_inline_asm_statement_with_vector_width(mnemonic, &operands, bindings, None)
        .and_then(crate::encoding::encode_instruction)
}

/// Select and validate one instruction form without encoding it.
pub(crate) fn select_inline_asm_statement_with_vector_width(
    mnemonic: &str,
    operands: &[&str],
    bindings: &[(&str, Register)],
    vector_width_default: Option<crate::InlineAsmVectorWidth>,
) -> Encoded {
    let statement = Statement::parse(mnemonic, operands, bindings, vector_width_default);
    // No two families claim the same base mnemonic, so the order they are
    // asked in is free. Where one mnemonic has several forms, the family
    // that owns it orders them.
    system::encode(&statement)
        .or_else(|| integer::encode(&statement))
        .or_else(|| bits::encode(&statement))
        .or_else(|| condition::encode(&statement))
        .or_else(|| vector_arithmetic::encode(&statement))
        .or_else(|| vector_data::encode(&statement))
        .unwrap_or_else(|| {
            if statement.count() == 0 {
                Err(EncodingError::Encoder(format!(
                    "unsupported operand-free inline-assembly mnemonic `{}`",
                    statement.mnemonic
                )))
            } else {
                Err(EncodingError::InvalidOperandShape)
            }
        })
}

/// One statement, split into the parts every form reads.
struct Statement<'a> {
    mnemonic: &'a str,
    /// The mnemonic before its width suffix, lowercased.
    base: String,
    /// The width suffix, lowercased.
    width: Option<String>,
    operands: &'a [&'a str],
    fixed_instruction: Option<&'static crate::InlineAsmFixedInstruction>,
    bindings: &'a [(&'a str, Register)],
    vector_width_default: Option<crate::InlineAsmVectorWidth>,
}

impl<'a> Statement<'a> {
    fn parse(
        mnemonic: &'a str,
        operands: &'a [&'a str],
        bindings: &'a [(&'a str, Register)],
        vector_width_default: Option<crate::InlineAsmVectorWidth>,
    ) -> Self {
        let (base, width) = mnemonic
            .split_once('.')
            .map_or((mnemonic, None), |(base, width)| (base, Some(width)));
        let base = base.to_ascii_lowercase();
        Self {
            mnemonic,
            fixed_instruction: crate::inline_asm_fixed_instruction(&base),
            base,
            width: width.map(str::to_ascii_lowercase),
            operands,
            bindings,
            vector_width_default,
        }
    }

    fn width(&self) -> Option<&str> {
        self.width.as_deref()
    }

    /// The width of an integer form. Without a suffix it works on the whole
    /// register; the bound value keeps its own width when it is stored back.
    fn operand_width(&self) -> Option<ScalarAsmWidth> {
        self.width()
            .map_or(Some(ScalarAsmWidth::Qword), ScalarAsmWidth::parse)
    }

    /// The width a form without a whole-register default must spell out.
    fn explicit_width(&self) -> Option<ScalarAsmWidth> {
        self.width().and_then(ScalarAsmWidth::parse)
    }

    /// Whether the suffix names a 128- or 256-bit vector width.
    fn is_vector(&self) -> bool {
        matches!(self.width(), Some("x" | "128" | "y" | "256"))
            || (self.width().is_none() && self.vector_width_default.is_some())
    }

    fn ymm(&self) -> bool {
        matches!(self.width(), Some("y" | "256"))
            || (self.width().is_none()
                && self.vector_width_default == Some(crate::InlineAsmVectorWidth::Ymm256))
    }

    fn count(&self) -> usize {
        self.operands.len()
    }

    /// Bindings name a register bank; only physical spellings pin the view.
    fn conflicts_with_view(&self, index: usize, ymm: bool) -> bool {
        let opposite = if ymm { "xmm" } else { "ymm" };
        self.operands[index]
            .trim_start()
            .get(..3)
            .is_some_and(|s| s.eq_ignore_ascii_case(opposite))
            && !self.is_binding(index)
    }

    fn register(&self, index: usize) -> Option<Register> {
        resolve_inline_asm_register(self.operands[index], self.bindings)
    }

    fn required_register(&self, index: usize) -> Result<Register, EncodingError> {
        self.register(index)
            .ok_or(EncodingError::InvalidOperandShape)
    }

    fn is_binding(&self, index: usize) -> bool {
        let name = self.operands[index].trim().trim_end_matches(':');
        self.bindings.iter().any(|(binding, _)| *binding == name)
    }

    fn is_cl_count(&self, index: usize) -> bool {
        self.operands[index].trim().eq_ignore_ascii_case("cl")
            || (self.is_binding(index) && self.register(index) == Some(Register::Rcx))
    }

    /// The vector register operand `index` names.
    fn xmm(&self, index: usize) -> Result<Register, EncodingError> {
        let register = self.required_register(index)?;
        require_xmm(register)?;
        Ok(register)
    }

    fn is_memory(&self, index: usize) -> bool {
        self.operands[index].trim_start().starts_with('[')
    }

    fn memory(&self, index: usize) -> Result<MemoryOperand, EncodingError> {
        self.memory_with_index(index, AddressIndex::Gpr)
    }

    fn memory_with_index(
        &self,
        index: usize,
        index_kind: AddressIndex,
    ) -> Result<MemoryOperand, EncodingError> {
        parse_inline_asm_memory(self.operands[index], self.bindings, index_kind)
            .ok_or(EncodingError::InvalidOperandShape)
    }

    fn integer(&self, index: usize) -> Option<i64> {
        parse_asm_integer(self.operands[index])
    }

    fn byte_immediate(&self, index: usize) -> Result<u8, EncodingError> {
        self.integer(index)
            .and_then(|value| u8::try_from(value).ok())
            .ok_or(EncodingError::InvalidOperandShape)
    }

    fn validate_fixed_operands(&self) -> Result<(), EncodingError> {
        let instruction = self
            .fixed_instruction
            .ok_or(EncodingError::InvalidOperandShape)?;
        let Some(form) = instruction.form(self.count()) else {
            let expected = instruction
                .forms
                .iter()
                .map(|form| {
                    if form.operand_count == 0 {
                        return "no operands".to_owned();
                    }
                    let registers = form
                        .operands
                        .iter()
                        .map(|operand| {
                            format!("operand {} `{}`", operand.index + 1, operand.register)
                        })
                        .collect::<Vec<_>>()
                        .join(", ");
                    if instruction.kind == crate::InlineAsmFixedInstructionKind::Syscall {
                        format!("{registers} followed by optional pinned GPRs")
                    } else if registers.is_empty() {
                        format!("{} operands", form.operand_count)
                    } else {
                        format!("{} operands ({registers})", form.operand_count)
                    }
                })
                .collect::<Vec<_>>()
                .join(" or ");
            return Err(EncodingError::Encoder(format!(
                "inline-assembly `{}` expects {expected}",
                instruction.mnemonic
            )));
        };
        for operand in form.operands {
            let is_register = self.register(operand.index).is_some();
            let Some(operand) = form.operand(operand.index, is_register) else {
                continue;
            };
            if self.register(operand.index) != Some(Register::from(operand.register)) {
                return Err(EncodingError::Encoder(format!(
                    "inline-assembly `{}` operand {} must use `{}`",
                    instruction.mnemonic,
                    operand.index + 1,
                    operand.register
                )));
            }
        }
        for index in form.operand_count..self.count() {
            let reg = self.required_register(index)?;
            if matches!(reg, Register::Xmm(_) | Register::Rsp | Register::Rbp)
                || (0..index).any(|prior| self.register(prior) == Some(reg))
            {
                return Err(EncodingError::InvalidRegisterConstraint {
                    operand_index: index,
                    message: "syscall ABI operands must use distinct allocatable GPRs".into(),
                });
            }
        }
        Ok(())
    }
}

fn require_xmm(register: Register) -> Result<(), EncodingError> {
    if register.class() != RegisterClass::Xmm128 {
        return Err(EncodingError::InvalidOperandShape);
    }
    Ok(())
}

fn require_gpr(register: Register) -> Result<(), EncodingError> {
    if register.class() != RegisterClass::Gpr64 {
        return Err(EncodingError::InvalidOperandShape);
    }
    Ok(())
}

/// Encode an instruction iced assembled, or report why it could not.
fn emit(instruction: Result<Instruction, iced_x86::IcedError>) -> Encoded {
    instruction.map_err(|error| EncodingError::Encoder(error.to_string()))
}

fn emit_locked(instruction: Result<Instruction, iced_x86::IcedError>, locked: bool) -> Encoded {
    emit(instruction.map(|mut instruction| {
        instruction.set_has_lock_prefix(locked);
        instruction
    }))
}

/// An instruction whose operands only name the registers it fixes.
fn fixed(statement: &Statement, code: Code) -> Encoded {
    statement.validate_fixed_operands()?;
    Ok(Instruction::with(code))
}
