//! Scalar opcode selection shared by numeric conversions.

use super::*;

impl<'a> LlvmModuleEmitter<'a> {
    pub(crate) fn is_pointer_shaped(&self, ty: TypeId) -> bool {
        match self.types.get(ty) {
            Some(
                Type::Null
                | Type::RecursiveAlias { .. }
                | Type::Pointer { .. }
                | Type::Procedure { .. }
                | Type::Primitive(
                    PrimitiveType::Type | PrimitiveType::Code | PrimitiveType::CodeNode,
                ),
            ) => true,
            Some(Type::Distinct { underlying, .. }) => self.is_pointer_shaped(*underlying),
            _ => false,
        }
    }

    pub(crate) fn cast_op(
        &self,
        from: TypeId,
        to: TypeId,
        kind: CastKind,
    ) -> Result<&'static str, CodegenError> {
        if self.is_pointer_shaped(from) && self.is_pointer_shaped(to) {
            return Ok("bitcast");
        }
        // Pointer-to-integer casts use ptrtoint. Integer-to-pointer casts need
        // explicit target-width conversion and are emitted by `emit_cast`.
        if self.is_pointer_shaped(from) && self.integer_bits(to).is_some() {
            return Ok("ptrtoint");
        }
        // Same-width float→float must not emit fpext/fptrunc: the LLVM IR parser rejects
        // `fpext float %x to float`. Choose by bit width, not by source kind alone
        // (UntypedFloat lowers as float/32-bit and used to fall into fptrunc).
        if let (Some(from_bits), Some(to_bits)) = (self.float_bits(from), self.float_bits(to)) {
            return Ok(if from_bits == to_bits {
                "bitcast"
            } else if from_bits < to_bits {
                "fpext"
            } else {
                "fptrunc"
            });
        }
        if !self.is_float(from) && self.is_float(to) {
            return Ok(if self.is_signed_integer(from) {
                "sitofp"
            } else {
                "uitofp"
            });
        }
        let _ = kind;
        let from_bits = self
            .integer_bits(from)
            .ok_or_else(|| CodegenError::UnsupportedType {
                ty: from,
                message: "cast source is not scalar integer or float".into(),
            })?;
        let to_bits = self
            .integer_bits(to)
            .ok_or_else(|| CodegenError::UnsupportedType {
                ty: to,
                message: "cast target is not scalar integer or float".into(),
            })?;
        Ok(if from_bits == to_bits {
            "bitcast"
        } else if from_bits < to_bits {
            if self.is_signed_integer(from) {
                "sext"
            } else {
                "zext"
            }
        } else {
            "trunc"
        })
    }
}
