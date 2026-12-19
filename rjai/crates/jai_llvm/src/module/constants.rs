//! Constants borrow the module into which they can be referenced. A constant
//! expression may hold a module-local symbol even if LLVM interns the node.

use super::types::{collect_raw, count, with_operands};
use super::*;

impl<'ctx> Module<'ctx> {
    // All callers pass a nullable value returned by an operation on this
    // module or its context. Checking null before LLVMTypeOf is mandatory.
    pub(super) fn wrap_value(
        &self,
        raw: bindings::LLVMValueRef,
    ) -> Result<Value<'_, 'ctx>, LlvmError> {
        if raw.is_null() {
            return Err(LlvmError::new("LLVM returned a null value"));
        }
        // SAFETY: the checked value was returned by LLVM and is live in this module/context.
        let ty = self
            .context
            .wrap_type(unsafe { self.context.llvm.api().LLVMTypeOf(raw) })?;
        Ok(Value {
            module: self,
            generation: self.generation.get(),
            raw,
            ty,
        })
    }

    pub(super) fn check_constant(&self, value: &Value<'_, '_>) -> Result<(), LlvmError> {
        self.check_handle(value.module, value.generation)?;
        // SAFETY: the owner and generation checks ensure a live LLVM value.
        if unsafe { self.context.llvm.api().LLVMIsConstant(value.raw) } == 0 {
            return Err(LlvmError::new("operation requires an LLVM constant"));
        }
        Ok(())
    }

    pub fn const_int(
        &self,
        ty: Type<'ctx>,
        value: u64,
        sign_extend: bool,
    ) -> Result<Value<'_, 'ctx>, LlvmError> {
        self.constant_int(ty, value, sign_extend)
    }

    /// Little-endian limbs, least-significant first; exactly ceil(width/64)
    /// limbs. Excess high bits in the last limb are truncated to the type.
    pub fn const_int_arbitrary_precision(
        &self,
        ty: Type<'ctx>,
        words: &[u64],
    ) -> Result<Value<'_, 'ctx>, LlvmError> {
        self.context.check_type(ty)?;
        if ty
            .integer_width()
            .is_none_or(|width| width.div_ceil(64) as usize != words.len())
        {
            return Err(LlvmError::new(
                "LLVM integer limb count does not match its type",
            ));
        }
        let len = count(words.len())?;
        // SAFETY: the limb buffer has the exact width required by this live integer type.
        self.wrap_value(unsafe {
            self.context
                .llvm
                .api()
                .LLVMConstIntOfArbitraryPrecision(ty.raw, len, words.as_ptr())
        })
    }

    pub fn const_real(&self, ty: Type<'ctx>, value: f64) -> Result<Value<'_, 'ctx>, LlvmError> {
        self.context.check_type(ty)?;
        if !ty.kind.is_float() {
            return Err(LlvmError::new(
                "LLVM real constant requires a scalar float type",
            ));
        }
        // SAFETY: the checked type is a scalar floating-point type.
        self.wrap_value(unsafe { self.context.llvm.api().LLVMConstReal(ty.raw, value) })
    }

    pub fn const_null(&self, ty: Type<'ctx>) -> Result<Value<'_, 'ctx>, LlvmError> {
        self.context.check_type(ty)?;
        if !ty.kind.is_first_class() || !ty.is_sized() {
            return Err(LlvmError::new("invalid LLVM null constant type"));
        }
        // SAFETY: this is a sized first-class type of this context.
        self.wrap_value(unsafe { self.context.llvm.api().LLVMConstNull(ty.raw) })
    }

    /// Match the exact LLVM null constant of this type, including aggregate
    /// zero. Floating-point equality would incorrectly include negative zero.
    pub fn is_null_constant(&self, value: &Value<'_, 'ctx>) -> Result<bool, LlvmError> {
        self.check_constant(value)?;
        Ok(value.raw == self.const_null(value.ty)?.raw)
    }

    pub fn get_poison(&self, ty: Type<'ctx>) -> Result<Value<'_, 'ctx>, LlvmError> {
        self.context.check_type(ty)?;
        if !ty.kind.is_first_class() || !ty.is_sized() {
            return Err(LlvmError::new("invalid LLVM poison type"));
        }
        // SAFETY: this is a sized first-class type of this context.
        self.wrap_value(unsafe { self.context.llvm.api().LLVMGetPoison(ty.raw) })
    }

    pub fn const_array2(
        &self,
        element: Type<'ctx>,
        values: &[&Value<'_, 'ctx>],
    ) -> Result<Value<'_, 'ctx>, LlvmError> {
        self.context.check_type(element)?;
        if !element.kind.is_first_class()
            || !element.is_sized()
            || element.kind == TypeKind::ScalableVector
        {
            return Err(LlvmError::new("invalid LLVM array element type"));
        }
        for value in values {
            self.check_constant(value)?;
            if value.ty != element {
                return Err(LlvmError::new("LLVM array constant element type mismatch"));
            }
        }
        let mut raw = collect_raw(values.iter().map(|value| value.raw));
        self.wrap_value(with_operands(&mut raw, |raw, len| {
            // SAFETY: each live constant has the selected element type and the buffer contains all values.
            unsafe {
                self.context
                    .llvm
                    .api()
                    .LLVMConstArray2(element.raw, raw, len)
            }
        })?)
    }

    pub fn const_vector(&self, lanes: &[&Value<'_, 'ctx>]) -> Result<Value<'_, 'ctx>, LlvmError> {
        let Some(first) = lanes.first() else {
            return Err(LlvmError::new("LLVM vector requires at least one lane"));
        };
        let element = first.ty;
        if !(element.kind.is_float()
            || matches!(element.kind, TypeKind::Integer | TypeKind::Pointer))
        {
            return Err(LlvmError::new("invalid LLVM vector element type"));
        }
        for lane in lanes {
            self.check_constant(lane)?;
            if lane.ty != element {
                return Err(LlvmError::new("LLVM vector constant lane type mismatch"));
            }
        }
        let mut raw = collect_raw(lanes.iter().map(|lane| lane.raw));
        self.wrap_value(with_operands(&mut raw, |raw, len| {
            // SAFETY: the nonempty buffer contains constants of one admissible scalar type.
            unsafe { self.context.llvm.api().LLVMConstVector(raw, len) }
        })?)
    }

    pub fn const_struct_in_context(
        &self,
        values: &[&Value<'_, 'ctx>],
        packed: bool,
    ) -> Result<Value<'_, 'ctx>, LlvmError> {
        for value in values {
            self.check_constant(value)?;
        }
        let mut raw = collect_raw(values.iter().map(|value| value.raw));
        self.wrap_value(with_operands(&mut raw, |raw, len| {
            // SAFETY: the entries are live constants of this context and the exact buffer extent is passed.
            unsafe {
                self.context.llvm.api().LLVMConstStructInContext(
                    self.context.raw,
                    raw,
                    len,
                    i32::from(packed),
                )
            }
        })?)
    }

    pub fn const_named_struct(
        &self,
        ty: Type<'ctx>,
        values: &[&Value<'_, 'ctx>],
    ) -> Result<Value<'_, 'ctx>, LlvmError> {
        self.context.check_type(ty)?;
        if ty.kind != TypeKind::Struct || !ty.is_sized() {
            return Err(LlvmError::new(
                "LLVM struct constant requires a defined struct type",
            ));
        }
        let api = self.context.llvm.api();
        // SAFETY: ty is a live defined struct in this context.
        if unsafe { api.LLVMCountStructElementTypes(ty.raw) } as usize != values.len() {
            return Err(LlvmError::new("LLVM struct constant field count mismatch"));
        }
        for (index, value) in values.iter().enumerate() {
            self.check_constant(value)?;
            if ty.aggregate_field(index as u32) != Some(value.ty) {
                return Err(LlvmError::new("LLVM struct constant field type mismatch"));
            }
        }
        let mut raw = collect_raw(values.iter().map(|value| value.raw));
        self.wrap_value(with_operands(&mut raw, |raw, len| {
            // SAFETY: the live operands match the full type and exact field count.
            unsafe { api.LLVMConstNamedStruct(ty.raw, raw, len) }
        })?)
    }

    /// Construct a byte array without interpreting UTF-8 or embedded NULs.
    pub fn const_string_in_context2(
        &self,
        bytes: &[u8],
        terminate: bool,
    ) -> Result<Value<'_, 'ctx>, LlvmError> {
        // SAFETY: the context is live and LLVM copies the byte slice during the call.
        self.wrap_value(unsafe {
            self.context.llvm.api().LLVMConstStringInContext2(
                self.context.raw,
                bytes.as_ptr().cast::<c_char>(),
                bytes.len(),
                i32::from(!terminate),
            )
        })
    }

    pub(super) fn check_gep_types(
        &self,
        element: Type<'ctx>,
        pointer: &Value<'_, 'ctx>,
        indices: &[&Value<'_, 'ctx>],
    ) -> Result<(), LlvmError> {
        self.context.check_type(element)?;
        if !element.is_sized() || pointer.ty.kind != TypeKind::Pointer {
            return Err(LlvmError::new("invalid LLVM GEP base type"));
        }
        let mut indexed = element;
        for (position, value) in indices.iter().enumerate() {
            self.check_handle(value.module, value.generation)?;
            if value.ty.kind != TypeKind::Integer {
                return Err(LlvmError::new("LLVM GEP index must be an integer"));
            }
            if position == 0 {
                continue;
            }
            indexed = if indexed.kind == TypeKind::Struct {
                let api = self.context.llvm.api();
                // SAFETY: this is a live value; LLVMIsAConstantInt is a checked downcast.
                let constant = unsafe { api.LLVMIsAConstantInt(value.raw) };
                if value.ty.integer_width() != Some(32) || constant.is_null() {
                    return Err(LlvmError::new(
                        "LLVM struct GEP index must be a constant i32",
                    ));
                }
                // SAFETY: this is a constant i32 and therefore fits the returned u64.
                let field = unsafe { api.LLVMConstIntGetZExtValue(value.raw) } as u32;
                indexed.aggregate_field(field)
            } else {
                indexed.element()
            }
            .ok_or_else(|| LlvmError::new("LLVM GEP index does not select an aggregate element"))?;
        }
        Ok(())
    }

    pub fn const_gep2(
        &self,
        element: Type<'ctx>,
        pointer: &Value<'_, 'ctx>,
        indices: &[&Value<'_, 'ctx>],
    ) -> Result<Value<'_, 'ctx>, LlvmError> {
        self.const_gep(element, pointer, indices, false)
    }

    /// As `const_gep2`, plus LLVM's inbounds promise about the allocation.
    pub fn const_inbounds_gep2(
        &self,
        element: Type<'ctx>,
        pointer: &Value<'_, 'ctx>,
        indices: &[&Value<'_, 'ctx>],
    ) -> Result<Value<'_, 'ctx>, LlvmError> {
        self.const_gep(element, pointer, indices, true)
    }

    fn const_gep(
        &self,
        element: Type<'ctx>,
        pointer: &Value<'_, 'ctx>,
        indices: &[&Value<'_, 'ctx>],
        inbounds: bool,
    ) -> Result<Value<'_, 'ctx>, LlvmError> {
        self.check_constant(pointer)?;
        for value in indices {
            self.check_constant(value)?;
        }
        self.check_gep_types(element, pointer, indices)?;
        let mut values = collect_raw(indices.iter().map(|value| value.raw));
        let api = self.context.llvm.api();
        self.wrap_value(with_operands(&mut values, |values, len| {
            // SAFETY: the owner, types, constant operands, index path and buffer length were checked.
            unsafe {
                if inbounds {
                    api.LLVMConstInBoundsGEP2(element.raw, pointer.raw, values, len)
                } else {
                    api.LLVMConstGEP2(element.raw, pointer.raw, values, len)
                }
            }
        })?)
    }

    pub fn const_ptr_to_int(
        &self,
        value: &Value<'_, 'ctx>,
        ty: Type<'ctx>,
    ) -> Result<Value<'_, 'ctx>, LlvmError> {
        self.const_cast(value, ty, CastOperation::PointerToInteger)
    }
    pub fn const_int_to_ptr(
        &self,
        value: &Value<'_, 'ctx>,
        ty: Type<'ctx>,
    ) -> Result<Value<'_, 'ctx>, LlvmError> {
        self.const_cast(value, ty, CastOperation::IntegerToPointer)
    }
    pub fn const_bitcast(
        &self,
        value: &Value<'_, 'ctx>,
        ty: Type<'ctx>,
    ) -> Result<Value<'_, 'ctx>, LlvmError> {
        self.const_cast(value, ty, CastOperation::Bitcast)
    }

    fn const_cast(
        &self,
        value: &Value<'_, 'ctx>,
        ty: Type<'ctx>,
        op: CastOperation,
    ) -> Result<Value<'_, 'ctx>, LlvmError> {
        self.check_constant(value)?;
        self.context.check_type(ty)?;
        op.check(value.ty, ty)?;
        let api = self.context.llvm.api();
        // SAFETY: the cast and its live constant operand were checked.
        self.wrap_value(unsafe {
            match op {
                CastOperation::PointerToInteger => api.LLVMConstPtrToInt(value.raw, ty.raw),
                CastOperation::IntegerToPointer => api.LLVMConstIntToPtr(value.raw, ty.raw),
                CastOperation::Bitcast => api.LLVMConstBitCast(value.raw, ty.raw),
                _ => unreachable!("only constant-expression cast opcodes enter this method"),
            }
        })
    }

    pub fn const_sub(
        &self,
        lhs: &Value<'_, 'ctx>,
        rhs: &Value<'_, 'ctx>,
    ) -> Result<Value<'_, 'ctx>, LlvmError> {
        self.check_constant(lhs)?;
        self.check_constant(rhs)?;
        if lhs.ty != rhs.ty || lhs.ty.kind != TypeKind::Integer {
            return Err(LlvmError::new(
                "LLVM const_sub requires equal integer types",
            ));
        }
        // SAFETY: both operands are live constants of the same integer type.
        self.wrap_value(unsafe { self.context.llvm.api().LLVMConstSub(lhs.raw, rhs.raw) })
    }
}
