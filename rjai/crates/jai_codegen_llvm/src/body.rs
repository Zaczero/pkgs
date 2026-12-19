use jai_jir::Instruction;

use super::*;
pub(crate) enum LlvmEmissionFunction<'f> {
    Standalone(jai_jir::ValidatedJirFunction<'f>),
    Certified(jai_jir::CertifiedJirFunction<'f>),
}

impl<'f> LlvmEmissionFunction<'f> {
    pub(crate) fn function(&self) -> &'f Function {
        match self {
            Self::Standalone(view) => view.function(),
            Self::Certified(view) => view.function(),
        }
    }

    pub(crate) fn is_module_local(&self) -> bool {
        matches!(self, Self::Certified(view) if view.is_module_local())
    }

    pub(crate) fn validate_owner(
        &self,
        expected: Option<&jai_jir::CertifiedJirProgram>,
    ) -> Result<(), CodegenError> {
        match (self, expected) {
            (Self::Standalone(_), None) => Ok(()),
            (Self::Certified(view), Some(program)) if std::ptr::eq(view.program(), program) => {
                Ok(())
            },
            _ => Err(CodegenError::InvalidFunction(
                "emitted function does not belong to this module's certified program".into(),
            )),
        }
    }
}

/// The instruction that defines `value`, unless a block parameter does.
pub(crate) fn defining_instruction(function: &Function, value: ValueId) -> Option<&Instruction> {
    let jai_jir::ValueDefinition::Instruction { instruction, .. } =
        function.values.get(value.0 as usize)?.definition
    else {
        return None;
    };
    function.instructions.get(instruction.0 as usize)
}
impl<'a> LlvmModuleEmitter<'a> {
    /// The constant `value` holds, when a Constant instruction defines it.
    pub(crate) fn defining_constant(
        &self,
        function: &Function,
        value: ValueId,
    ) -> Option<&ConstantValue> {
        match defining_instruction(function, value)?.kind {
            InstructionKind::Constant { constant } => self.constants.get(constant),
            _ => None,
        }
    }
}
