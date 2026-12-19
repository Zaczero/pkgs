//! Checked native instruction construction. All operands belong to the active
//! module generation; no LLVM handles are exposed to callers.

use super::globals::llvm_enum;
use super::types::{collect_raw, count, with_operands};
use super::*;

llvm_enum!(
    BinaryOperation,
    LLVMOpcode,
    Add = LLVMAdd,
    Sub = LLVMSub,
    Mul = LLVMMul,
    UDiv = LLVMUDiv,
    SDiv = LLVMSDiv,
    URem = LLVMURem,
    SRem = LLVMSRem,
    Shl = LLVMShl,
    LShr = LLVMLShr,
    AShr = LLVMAShr,
    And = LLVMAnd,
    Or = LLVMOr,
    Xor = LLVMXor,
    FAdd = LLVMFAdd,
    FSub = LLVMFSub,
    FMul = LLVMFMul,
    FDiv = LLVMFDiv,
    FRem = LLVMFRem
);
llvm_enum!(
    CastOperation,
    LLVMOpcode,
    Trunc = LLVMTrunc,
    ZExt = LLVMZExt,
    SExt = LLVMSExt,
    FloatToUnsigned = LLVMFPToUI,
    FloatToSigned = LLVMFPToSI,
    UnsignedToFloat = LLVMUIToFP,
    SignedToFloat = LLVMSIToFP,
    FloatTrunc = LLVMFPTrunc,
    FloatExt = LLVMFPExt,
    PointerToInteger = LLVMPtrToInt,
    IntegerToPointer = LLVMIntToPtr,
    Bitcast = LLVMBitCast
);
llvm_enum!(
    IntPredicate,
    LLVMIntPredicate,
    Equal = LLVMIntEQ,
    NotEqual = LLVMIntNE,
    UnsignedGreater = LLVMIntUGT,
    UnsignedGreaterEqual = LLVMIntUGE,
    UnsignedLess = LLVMIntULT,
    UnsignedLessEqual = LLVMIntULE,
    SignedGreater = LLVMIntSGT,
    SignedGreaterEqual = LLVMIntSGE,
    SignedLess = LLVMIntSLT,
    SignedLessEqual = LLVMIntSLE
);
llvm_enum!(
    FloatPredicate,
    LLVMRealPredicate,
    False = LLVMRealPredicateFalse,
    OrderedEqual = LLVMRealOEQ,
    OrderedGreater = LLVMRealOGT,
    OrderedGreaterEqual = LLVMRealOGE,
    OrderedLess = LLVMRealOLT,
    OrderedLessEqual = LLVMRealOLE,
    OrderedNotEqual = LLVMRealONE,
    Ordered = LLVMRealORD,
    Unordered = LLVMRealUNO,
    UnorderedEqual = LLVMRealUEQ,
    UnorderedGreater = LLVMRealUGT,
    UnorderedGreaterEqual = LLVMRealUGE,
    UnorderedLess = LLVMRealULT,
    UnorderedLessEqual = LLVMRealULE,
    UnorderedNotEqual = LLVMRealUNE,
    True = LLVMRealPredicateTrue
);
llvm_enum!(
    AtomicOrdering,
    LLVMAtomicOrdering,
    NotAtomic = LLVMAtomicOrderingNotAtomic,
    Unordered = LLVMAtomicOrderingUnordered,
    Monotonic = LLVMAtomicOrderingMonotonic,
    Acquire = LLVMAtomicOrderingAcquire,
    Release = LLVMAtomicOrderingRelease,
    AcquireRelease = LLVMAtomicOrderingAcquireRelease,
    SequentiallyConsistent = LLVMAtomicOrderingSequentiallyConsistent
);
llvm_enum!(
    AtomicRmw,
    LLVMAtomicRMWBinOp,
    Exchange = LLVMAtomicRMWBinOpXchg,
    Add = LLVMAtomicRMWBinOpAdd,
    Sub = LLVMAtomicRMWBinOpSub,
    And = LLVMAtomicRMWBinOpAnd,
    Nand = LLVMAtomicRMWBinOpNand,
    Or = LLVMAtomicRMWBinOpOr,
    Xor = LLVMAtomicRMWBinOpXor,
    Max = LLVMAtomicRMWBinOpMax,
    Min = LLVMAtomicRMWBinOpMin,
    UnsignedMax = LLVMAtomicRMWBinOpUMax,
    UnsignedMin = LLVMAtomicRMWBinOpUMin,
    FloatAdd = LLVMAtomicRMWBinOpFAdd,
    FloatSub = LLVMAtomicRMWBinOpFSub,
    FloatMax = LLVMAtomicRMWBinOpFMax,
    FloatMin = LLVMAtomicRMWBinOpFMin
);
llvm_enum!(
    CallConvention,
    LLVMCallConv,
    C = LLVMCCallConv,
    Fast = LLVMFastCallConv,
    Cold = LLVMColdCallConv,
    SysV64 = LLVMX8664SysVCallConv,
    Win64 = LLVMWin64CallConv
);
llvm_enum!(
    TailCall,
    LLVMTailCallKind,
    None = LLVMTailCallKindNone,
    Tail = LLVMTailCallKindTail,
    MustTail = LLVMTailCallKindMustTail,
    NoTail = LLVMTailCallKindNoTail
);

#[derive(Clone, Copy, Debug, Default)]
pub struct IntegerFlags {
    pub nsw: bool,
    pub nuw: bool,
    pub exact: bool,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct InlineAsmOptions {
    pub side_effects: bool,
    pub align_stack: bool,
    pub intel: bool,
    pub can_unwind: bool,
}

fn require(valid: bool, description: &'static str) -> Result<(), LlvmError> {
    if valid {
        Ok(())
    } else {
        Err(LlvmError::new(description))
    }
}

impl CastOperation {
    pub(super) fn check(self, from: Type<'_>, to: Type<'_>) -> Result<(), LlvmError> {
        let scalar = |ty: Type<'_>| match ty.kind {
            TypeKind::Half => Some(16),
            TypeKind::Float => Some(32),
            TypeKind::Double => Some(64),
            _ => ty.integer_width(),
        };
        let scalar_bits = |ty: Type<'_>| -> Option<u64> {
            if ty.kind == TypeKind::Vector {
                let size = scalar(ty.element()?)?;
                // SAFETY: ty is a live fixed vector.
                let lanes = unsafe { ty.context.llvm.api().LLVMGetVectorSize(ty.raw) };
                Some(u64::from(lanes) * u64::from(size))
            } else {
                scalar(ty).map(u64::from)
            }
        };
        let (source, dest) = (from.integer_width(), to.integer_width());
        let valid = match self {
            Self::Trunc => matches!((source, dest), (Some(a), Some(b)) if a > b),
            Self::ZExt | Self::SExt => matches!((source, dest), (Some(a), Some(b)) if a < b),
            Self::FloatToUnsigned | Self::FloatToSigned => from.kind.is_float() && dest.is_some(),
            Self::UnsignedToFloat | Self::SignedToFloat => source.is_some() && to.kind.is_float(),
            Self::FloatTrunc => {
                from.kind.is_float() && to.kind.is_float() && scalar(from) > scalar(to)
            },
            Self::FloatExt => {
                from.kind.is_float() && to.kind.is_float() && scalar(from) < scalar(to)
            },
            Self::PointerToInteger => from.kind == TypeKind::Pointer && dest.is_some(),
            Self::IntegerToPointer => source.is_some() && to.kind == TypeKind::Pointer,
            Self::Bitcast => {
                (from.address_space().is_some() && from.address_space() == to.address_space())
                    || matches!((scalar_bits(from), scalar_bits(to)), (Some(a), Some(b)) if a == b)
            },
        };
        require(valid, "incompatible LLVM cast types")
    }
}

impl<'m, 'ctx> Builder<'m, 'ctx> {
    pub(super) fn ensure_position(&self) -> Result<(), LlvmError> {
        self.module.check_handle(self.module, self.generation)?;
        require(!self.block.is_null(), "LLVM builder is not positioned")
    }
    pub(super) fn check_operand(&self, value: &Value<'_, '_>) -> Result<(), LlvmError> {
        self.module.check_handle(value.module, value.generation)
    }
    fn same_function(&self, block: &BasicBlock<'_, '_>) -> Result<(), LlvmError> {
        self.module.check_handle(block.module, block.generation)?;
        let api = self.module.context.llvm.api();
        // SAFETY: the builder is positioned and `block` was checked to be live in its module.
        require(
            unsafe {
                api.LLVMGetBasicBlockParent(self.block) == api.LLVMGetBasicBlockParent(block.raw)
            },
            "LLVM branch destination belongs to another function",
        )
    }
    pub fn position_before(&mut self, instruction: &Value<'_, 'ctx>) -> Result<(), LlvmError> {
        self.check_operand(instruction)?;
        let api = self.module.context.llvm.api();
        instruction.opcode()?;
        // SAFETY: instruction is a live, module-owned instruction.
        let block = unsafe { api.LLVMGetInstructionParent(instruction.raw) };
        require(
            !block.is_null(),
            "position_before requires an attached instruction",
        )?;
        // SAFETY: the attached instruction's block has a live owning function.
        let raw_type = unsafe {
            api.LLVMGetReturnType(api.LLVMGlobalGetValueType(api.LLVMGetBasicBlockParent(block)))
        };
        self.return_type = Some(self.module.context.wrap_type(raw_type)?);
        self.block = block;
        self.generation = self.module.generation.get();
        // SAFETY: the position is a live instruction in the builder's module.
        unsafe { api.LLVMPositionBuilderBefore(self.raw, instruction.raw) };
        Ok(())
    }

    /// Insert a fixed slot at the end of the entry block's alloca prefix.
    /// Keep this dedicated builder positioned before the first non-alloca once
    /// one exists, so late requests do not introduce an artificial prologue block.
    pub fn position_after_allocas(
        &mut self,
        entry: &BasicBlock<'m, 'ctx>,
        last: Option<&Value<'m, 'ctx>>,
    ) -> Result<(), LlvmError> {
        self.module.check_handle(entry.module, entry.generation)?;
        let api = self.module.context.llvm.api();
        let next = if let Some(last) = last {
            self.check_operand(last)?;
            last.opcode()?;
            require(
                // SAFETY: opcode() verified this live operand is an instruction.
                unsafe { api.LLVMGetInstructionParent(last.raw) } == entry.raw,
                "allocation cursor belongs to a different block",
            )?;
            // SAFETY: last is attached to a live block. Null indicates its end.
            unsafe { api.LLVMGetNextInstruction(last.raw) }
        } else {
            // SAFETY: entry belongs to the checked live module.
            unsafe { api.LLVMGetFirstInstruction(entry.raw) }
        };
        if next.is_null() {
            self.position_at_end(entry)
        } else {
            self.position_before(&self.module.wrap_value(next)?)
        }
    }

    pub fn build_alloca(
        &mut self,
        ty: Type<'ctx>,
        name: &CStr,
    ) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.ensure_position()?;
        self.module.context.check_type(ty)?;
        require(ty.is_sized(), "LLVM alloca requires a sized storage type")?;
        // SAFETY: this live builder is positioned and the type is a sized type in its context.
        self.module.wrap_value(unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMBuildAlloca(self.raw, ty.raw, name.as_ptr())
        })
    }
    /// Allocate `count` consecutive elements at the current insertion point.
    pub fn build_array_alloca(
        &mut self,
        ty: Type<'ctx>,
        count: &Value<'_, 'ctx>,
        name: &CStr,
    ) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.ensure_position()?;
        self.module.context.check_type(ty)?;
        self.check_operand(count)?;
        require(ty.is_sized(), "LLVM alloca requires a sized storage type")?;
        require(
            count.ty.kind == TypeKind::Integer,
            "LLVM alloca requires an integer count",
        )?;
        // SAFETY: this live, positioned builder has a sized element type and
        // a scalar integer operand from its own module.
        self.module.wrap_value(unsafe {
            self.module.context.llvm.api().LLVMBuildArrayAlloca(
                self.raw,
                ty.raw,
                count.raw,
                name.as_ptr(),
            )
        })
    }
    pub fn build_load2(
        &mut self,
        ty: Type<'ctx>,
        pointer: &Value<'_, 'ctx>,
        name: &CStr,
    ) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.ensure_position()?;
        self.check_operand(pointer)?;
        self.module.context.check_type(ty)?;
        require(
            pointer.ty.kind == TypeKind::Pointer && ty.is_sized(),
            "LLVM load requires pointer and sized type",
        )?;
        // SAFETY: operands are live and have the checked pointer and sized result types.
        self.module.wrap_value(unsafe {
            self.module.context.llvm.api().LLVMBuildLoad2(
                self.raw,
                ty.raw,
                pointer.raw,
                name.as_ptr(),
            )
        })
    }
    pub fn build_store(
        &mut self,
        value: &Value<'_, 'ctx>,
        pointer: &Value<'_, 'ctx>,
    ) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.ensure_position()?;
        self.check_operand(value)?;
        self.check_operand(pointer)?;
        require(
            pointer.ty.kind == TypeKind::Pointer && value.ty.is_sized(),
            "LLVM store requires pointer and sized value",
        )?;
        // SAFETY: operands are live and have the checked pointer and stored types.
        self.module.wrap_value(unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMBuildStore(self.raw, value.raw, pointer.raw)
        })
    }

    pub fn build_gep2(
        &mut self,
        element: Type<'ctx>,
        pointer: &Value<'_, 'ctx>,
        indices: &[&Value<'_, 'ctx>],
        name: &CStr,
    ) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.build_gep(element, pointer, indices, name, false)
    }
    pub fn build_inbounds_gep2(
        &mut self,
        element: Type<'ctx>,
        pointer: &Value<'_, 'ctx>,
        indices: &[&Value<'_, 'ctx>],
        name: &CStr,
    ) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.build_gep(element, pointer, indices, name, true)
    }
    fn build_gep(
        &mut self,
        element: Type<'ctx>,
        pointer: &Value<'_, 'ctx>,
        indices: &[&Value<'_, 'ctx>],
        name: &CStr,
        inbounds: bool,
    ) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.ensure_position()?;
        self.check_operand(pointer)?;
        self.module.check_gep_types(element, pointer, indices)?;
        let mut raw = collect_raw(indices.iter().map(|value| value.raw));
        let api = self.module.context.llvm.api();
        self.module.wrap_value(with_operands(&mut raw, |raw, len| {
            // SAFETY: the builder is positioned and the pointer, type and index path have been checked.
            unsafe {
                if inbounds {
                    api.LLVMBuildInBoundsGEP2(
                        self.raw,
                        element.raw,
                        pointer.raw,
                        raw,
                        len,
                        name.as_ptr(),
                    )
                } else {
                    api.LLVMBuildGEP2(self.raw, element.raw, pointer.raw, raw, len, name.as_ptr())
                }
            }
        })?)
    }

    pub fn build_binary(
        &mut self,
        op: BinaryOperation,
        lhs: &Value<'_, 'ctx>,
        rhs: &Value<'_, 'ctx>,
        flags: IntegerFlags,
        name: &CStr,
    ) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.ensure_position()?;
        self.check_operand(lhs)?;
        self.check_operand(rhs)?;
        let kind = lhs.ty.element().unwrap_or(lhs.ty).kind;
        let float = matches!(
            op,
            BinaryOperation::FAdd
                | BinaryOperation::FSub
                | BinaryOperation::FMul
                | BinaryOperation::FDiv
                | BinaryOperation::FRem
        );
        require(
            lhs.ty == rhs.ty
                && lhs.ty.kind != TypeKind::Array
                && if float {
                    kind.is_float()
                } else {
                    kind == TypeKind::Integer
                },
            "LLVM binary operand type mismatch",
        )?;
        require(
            !(flags.nsw || flags.nuw)
                || matches!(
                    op,
                    BinaryOperation::Add
                        | BinaryOperation::Sub
                        | BinaryOperation::Mul
                        | BinaryOperation::Shl
                ),
            "no-wrap flag is not valid for this opcode",
        )?;
        require(
            !flags.exact
                || matches!(
                    op,
                    BinaryOperation::UDiv
                        | BinaryOperation::SDiv
                        | BinaryOperation::LShr
                        | BinaryOperation::AShr
                ),
            "exact flag is not valid for this opcode",
        )?;
        let api = self.module.context.llvm.api();
        let has_flags = flags.nsw || flags.nuw || flags.exact;
        if has_flags {
            // SAFETY: the operands are live and checked to belong to this module.
            let folds_constants =
                unsafe { api.LLVMIsConstant(lhs.raw) != 0 && api.LLVMIsConstant(rhs.raw) != 0 };
            // A flagless fold could otherwise silently discard poison semantics.
            if folds_constants {
                return Err(LlvmError::new(
                    "fold flagged constant arithmetic before inserting LLVM IR",
                ));
            }
        }
        // SAFETY: LLVM receives a valid opcode, positioned builder and checked operands.
        let raw =
            unsafe { api.LLVMBuildBinOp(self.raw, op as u32, lhs.raw, rhs.raw, name.as_ptr()) };
        let value = self.module.wrap_value(raw)?;
        if has_flags {
            value.opcode()?;
            // SAFETY: LLVM returned an instruction of the checked opcode family.
            unsafe {
                if flags.nsw {
                    api.LLVMSetNSW(raw, 1);
                }
                if flags.nuw {
                    api.LLVMSetNUW(raw, 1);
                }
                if flags.exact {
                    api.LLVMSetExact(raw, 1);
                }
            }
        }
        Ok(value)
    }

    pub fn build_icmp(
        &mut self,
        predicate: IntPredicate,
        lhs: &Value<'_, 'ctx>,
        rhs: &Value<'_, 'ctx>,
        name: &CStr,
    ) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.ensure_position()?;
        self.check_operand(lhs)?;
        self.check_operand(rhs)?;
        require(
            lhs.ty == rhs.ty
                && lhs.ty.kind != TypeKind::Array
                && matches!(
                    lhs.ty.element().unwrap_or(lhs.ty).kind,
                    TypeKind::Integer | TypeKind::Pointer
                ),
            "LLVM icmp requires matching integer or pointer operands",
        )?;
        // SAFETY: predicate and operands are valid for icmp, and the builder is positioned.
        self.module.wrap_value(unsafe {
            self.module.context.llvm.api().LLVMBuildICmp(
                self.raw,
                predicate as u32,
                lhs.raw,
                rhs.raw,
                name.as_ptr(),
            )
        })
    }
    pub fn build_fcmp(
        &mut self,
        predicate: FloatPredicate,
        lhs: &Value<'_, 'ctx>,
        rhs: &Value<'_, 'ctx>,
        name: &CStr,
    ) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.ensure_position()?;
        self.check_operand(lhs)?;
        self.check_operand(rhs)?;
        require(
            lhs.ty == rhs.ty
                && lhs.ty.kind != TypeKind::Array
                && lhs.ty.element().unwrap_or(lhs.ty).kind.is_float(),
            "LLVM fcmp requires matching float operands",
        )?;
        // SAFETY: predicate and operands are valid for fcmp, and the builder is positioned.
        self.module.wrap_value(unsafe {
            self.module.context.llvm.api().LLVMBuildFCmp(
                self.raw,
                predicate as u32,
                lhs.raw,
                rhs.raw,
                name.as_ptr(),
            )
        })
    }
    pub fn build_cast(
        &mut self,
        operation: CastOperation,
        value: &Value<'_, 'ctx>,
        ty: Type<'ctx>,
        name: &CStr,
    ) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.ensure_position()?;
        self.check_operand(value)?;
        self.module.context.check_type(ty)?;
        operation.check(value.ty, ty)?;
        // SAFETY: the builder is positioned and the live operand and destination form a valid cast.
        self.module.wrap_value(unsafe {
            self.module.context.llvm.api().LLVMBuildCast(
                self.raw,
                operation as u32,
                value.raw,
                ty.raw,
                name.as_ptr(),
            )
        })
    }
    pub fn build_extract_value(
        &mut self,
        aggregate: &Value<'_, 'ctx>,
        index: u32,
        name: &CStr,
    ) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.ensure_position()?;
        self.check_operand(aggregate)?;
        require(
            aggregate.ty.aggregate_field(index).is_some(),
            "LLVM extractvalue index out of bounds",
        )?;
        // SAFETY: the index is a valid member of this live aggregate.
        self.module.wrap_value(unsafe {
            self.module.context.llvm.api().LLVMBuildExtractValue(
                self.raw,
                aggregate.raw,
                index,
                name.as_ptr(),
            )
        })
    }
    pub fn build_insert_value(
        &mut self,
        aggregate: &Value<'_, 'ctx>,
        value: &Value<'_, 'ctx>,
        index: u32,
        name: &CStr,
    ) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.ensure_position()?;
        self.check_operand(aggregate)?;
        self.check_operand(value)?;
        require(
            aggregate.ty.aggregate_field(index) == Some(value.ty),
            "LLVM insertvalue field index/type mismatch",
        )?;
        // SAFETY: the index is a valid member and the operand has that field's type.
        self.module.wrap_value(unsafe {
            self.module.context.llvm.api().LLVMBuildInsertValue(
                self.raw,
                aggregate.raw,
                value.raw,
                index,
                name.as_ptr(),
            )
        })
    }
    pub fn build_extract_element(
        &mut self,
        vector: &Value<'_, 'ctx>,
        index: &Value<'_, 'ctx>,
        name: &CStr,
    ) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.ensure_position()?;
        self.check_operand(vector)?;
        self.check_operand(index)?;
        require(
            matches!(vector.ty.kind, TypeKind::Vector | TypeKind::ScalableVector)
                && index.ty.kind == TypeKind::Integer,
            "LLVM extractelement needs a vector and a scalar integer index",
        )?;
        // SAFETY: checked LLVM operands, their kinds, and the insertion point.
        self.module.wrap_value(unsafe {
            self.module.context.llvm.api().LLVMBuildExtractElement(
                self.raw,
                vector.raw,
                index.raw,
                name.as_ptr(),
            )
        })
    }

    pub fn build_insert_element(
        &mut self,
        vector: &Value<'_, 'ctx>,
        element: &Value<'_, 'ctx>,
        index: &Value<'_, 'ctx>,
        name: &CStr,
    ) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.ensure_position()?;
        for operand in [vector, element, index] {
            self.check_operand(operand)?;
        }
        require(
            matches!(vector.ty.kind, TypeKind::Vector | TypeKind::ScalableVector)
                && vector.ty.element() == Some(element.ty)
                && index.ty.kind == TypeKind::Integer,
            "LLVM insertelement needs the vector's element type and a scalar integer index",
        )?;
        // SAFETY: checked LLVM operands, their kinds, and the insertion point.
        self.module.wrap_value(unsafe {
            self.module.context.llvm.api().LLVMBuildInsertElement(
                self.raw,
                vector.raw,
                element.raw,
                index.raw,
                name.as_ptr(),
            )
        })
    }

    pub fn build_freeze(
        &mut self,
        value: &Value<'_, 'ctx>,
        name: &CStr,
    ) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.ensure_position()?;
        self.check_operand(value)?;
        require(
            value.ty.kind.is_first_class(),
            "invalid LLVM freeze operand type",
        )?;
        // SAFETY: checked operand and insertion point; LLVM accepts first-class operands.
        self.module.wrap_value(unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMBuildFreeze(self.raw, value.raw, name.as_ptr())
        })
    }

    pub fn build_br(&mut self, dest: &BasicBlock<'_, 'ctx>) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.ensure_position()?;
        self.same_function(dest)?;
        // SAFETY: the destination block belongs to the current function.
        self.module.wrap_value(unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMBuildBr(self.raw, dest.raw)
        })
    }
    pub fn build_cond_br(
        &mut self,
        condition: &Value<'_, 'ctx>,
        yes: &BasicBlock<'_, 'ctx>,
        no: &BasicBlock<'_, 'ctx>,
    ) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.ensure_position()?;
        self.check_operand(condition)?;
        self.same_function(yes)?;
        self.same_function(no)?;
        require(
            condition.ty.integer_width() == Some(1),
            "LLVM branch condition must be i1",
        )?;
        // SAFETY: both destinations are in the current function and the condition is i1.
        self.module.wrap_value(unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMBuildCondBr(self.raw, condition.raw, yes.raw, no.raw)
        })
    }
    pub fn build_switch(
        &mut self,
        input: &Value<'_, 'ctx>,
        default: &BasicBlock<'_, 'ctx>,
        expected_cases: u32,
    ) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.ensure_position()?;
        self.check_operand(input)?;
        self.same_function(default)?;
        require(
            input.ty.kind == TypeKind::Integer,
            "LLVM switch requires integer input",
        )?;
        // SAFETY: the builder is positioned, the input is an integer and the default is in the current function.
        self.module.wrap_value(unsafe {
            self.module.context.llvm.api().LLVMBuildSwitch(
                self.raw,
                input.raw,
                default.raw,
                expected_cases,
            )
        })
    }
    pub fn build_unreachable(&mut self) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.ensure_position()?;
        // SAFETY: this builder has a live insertion block.
        self.module.wrap_value(unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMBuildUnreachable(self.raw)
        })
    }
    pub fn build_phi(&mut self, ty: Type<'ctx>, name: &CStr) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.ensure_position()?;
        self.module.context.check_type(ty)?;
        require(ty.kind.is_first_class(), "invalid LLVM phi type")?;
        // SAFETY: this builder is positioned and the phi type is valid.
        self.module.wrap_value(unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMBuildPhi(self.raw, ty.raw, name.as_ptr())
        })
    }
    pub fn build_select(
        &mut self,
        condition: &Value<'_, 'ctx>,
        yes: &Value<'_, 'ctx>,
        no: &Value<'_, 'ctx>,
        name: &CStr,
    ) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.ensure_position()?;
        for value in [condition, yes, no] {
            self.check_operand(value)?;
        }
        require(
            condition.ty.integer_width() == Some(1)
                && yes.ty == no.ty
                && yes.ty.kind.is_first_class()
                && !matches!(yes.ty.kind, TypeKind::Struct | TypeKind::Array),
            "invalid LLVM select operands",
        )?;
        // SAFETY: condition is i1, alternatives have one valid type and the builder is positioned.
        self.module.wrap_value(unsafe {
            self.module.context.llvm.api().LLVMBuildSelect(
                self.raw,
                condition.raw,
                yes.raw,
                no.raw,
                name.as_ptr(),
            )
        })
    }
    pub fn build_ret(&mut self, value: &Value<'m, 'ctx>) -> Result<(), LlvmError> {
        self.ret(value)
    }
    pub fn build_ret_void(&mut self) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.ensure_position()?;
        require(
            self.return_type.is_some_and(|ty| ty.kind == TypeKind::Void),
            "ret void in a non-void function",
        )?;
        // SAFETY: the live insertion point is in a void function.
        self.module
            .wrap_value(unsafe { self.module.context.llvm.api().LLVMBuildRetVoid(self.raw) })
    }
    pub fn build_call2(
        &mut self,
        signature: &FunctionType<'ctx>,
        callee: &Value<'_, 'ctx>,
        args: &[&Value<'_, 'ctx>],
        name: &CStr,
    ) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.ensure_position()?;
        self.module.context.check_type(signature.result)?;
        self.check_operand(callee)?;
        require(
            callee.ty.kind == TypeKind::Pointer,
            "LLVM callee is not a pointer",
        )?;
        require(
            args.len() >= signature.parameters.len()
                && (signature.variadic || args.len() == signature.parameters.len()),
            "LLVM call argument count mismatch",
        )?;
        for (index, arg) in args.iter().enumerate() {
            self.check_operand(arg)?;
            require(
                arg.ty.kind.is_first_class()
                    && signature
                        .parameters
                        .get(index)
                        .is_none_or(|ty| *ty == arg.ty),
                "LLVM call argument type mismatch",
            )?;
        }
        require(
            signature.result.kind != TypeKind::Void || name.to_bytes().is_empty(),
            "LLVM void call has a name",
        )?;
        let mut raw = collect_raw(args.iter().map(|value| value.raw));
        self.module.wrap_value(with_operands(&mut raw, |raw, len| {
            // SAFETY: builder, signature, pointer, arguments and buffer length were checked.
            unsafe {
                self.module.context.llvm.api().LLVMBuildCall2(
                    self.raw,
                    signature.raw,
                    callee.raw,
                    raw,
                    len,
                    name.as_ptr(),
                )
            }
        })?)
    }
}

impl<'ctx> Value<'_, 'ctx> {
    pub fn ty(&self) -> Type<'ctx> {
        self.ty
    }
    /// Zero-extended bits of a scalar `ConstantInt` up to 64 bits wide.
    /// A wider constant, poison, undef or a nonconstant is not a proof.
    pub fn constant_u64_bits(&self) -> Result<Option<u64>, LlvmError> {
        self.module.check_handle(self.module, self.generation)?;
        let api = self.module.context.llvm.api();
        // SAFETY: the live value must pass the ConstantInt downcast and the
        // entire integer type must fit before getZExtValue is allowed.
        unsafe {
            if !api.LLVMIsAConstantInt(self.raw).is_null()
                && self.ty.integer_width().is_some_and(|width| width <= 64)
            {
                return Ok(Some(api.LLVMConstIntGetZExtValue(self.raw)));
            }
        }
        Ok(None)
    }
    pub(super) fn opcode(&self) -> Result<u32, LlvmError> {
        self.module.check_handle(self.module, self.generation)?;
        let api = self.module.context.llvm.api();
        // SAFETY: only query the opcode after the live value has passed the instruction downcast.
        unsafe {
            require(
                !api.LLVMIsAInstruction(self.raw).is_null(),
                "LLVM value is not an instruction",
            )?;
            Ok(api.LLVMGetInstructionOpcode(self.raw))
        }
    }
    pub fn add_case(
        &self,
        value: &Value<'_, 'ctx>,
        dest: &BasicBlock<'_, 'ctx>,
    ) -> Result<(), LlvmError> {
        require(
            self.opcode()? == bindings::LLVMOpcode::LLVMSwitch,
            "case requires a switch instruction",
        )?;
        self.module.check_constant(value)?;
        self.module.check_handle(dest.module, dest.generation)?;
        let api = self.module.context.llvm.api();
        // SAFETY: all handles are live and switch operand zero is its condition.
        unsafe {
            require(
                !api.LLVMIsAConstantInt(value.raw).is_null()
                    && api.LLVMTypeOf(api.LLVMGetOperand(self.raw, 0)) == value.ty.raw
                    && api.LLVMGetBasicBlockParent(api.LLVMGetInstructionParent(self.raw))
                        == api.LLVMGetBasicBlockParent(dest.raw),
                "invalid LLVM switch case",
            )?;
            api.LLVMAddCase(self.raw, value.raw, dest.raw);
        }
        Ok(())
    }
    pub fn add_incoming(
        &self,
        incoming: &[(&Value<'_, 'ctx>, &BasicBlock<'_, 'ctx>)],
    ) -> Result<(), LlvmError> {
        require(
            self.opcode()? == bindings::LLVMOpcode::LLVMPHI,
            "incoming edges require a phi instruction",
        )?;
        let api = self.module.context.llvm.api();
        for (value, block) in incoming {
            self.module.check_handle(value.module, value.generation)?;
            self.module.check_handle(block.module, block.generation)?;
            // SAFETY: all handles are live attached values/blocks in this module.
            let same_function = unsafe {
                api.LLVMGetBasicBlockParent(api.LLVMGetInstructionParent(self.raw))
                    == api.LLVMGetBasicBlockParent(block.raw)
            };
            require(
                value.ty == self.ty && same_function,
                "invalid LLVM phi incoming type/function",
            )?;
        }
        let mut values = collect_raw(incoming.iter().map(|(value, _)| value.raw));
        let mut blocks = collect_raw(incoming.iter().map(|(_, block)| block.raw));
        assert_eq!(values.len(), blocks.len());
        // SAFETY: this is a phi, incoming entries have matching types, and both buffers have len elements.
        with_operands(&mut values, |values, len| unsafe {
            api.LLVMAddIncoming(self.raw, values, blocks.as_mut_ptr(), len)
        })?;
        Ok(())
    }
    pub fn set_alignment(&self, bytes: u32) -> Result<(), LlvmError> {
        self.module.check_handle(self.module, self.generation)?;
        require(
            bytes.is_power_of_two(),
            "LLVM alignment must be a nonzero power of two",
        )?;
        let api = self.module.context.llvm.api();
        // SAFETY: this is a live value and GlobalVariable is an eligible alignment owner.
        let global = unsafe { api.LLVMGetValueKind(self.raw) }
            == bindings::LLVMValueKind::LLVMGlobalVariableValueKind;
        use bindings::LLVMOpcode as O;
        require(
            global
                || matches!(
                    self.opcode()?,
                    O::LLVMAlloca
                        | O::LLVMLoad
                        | O::LLVMStore
                        | O::LLVMAtomicRMW
                        | O::LLVMAtomicCmpXchg
                ),
            "LLVM value has no alignment field",
        )?;
        // SAFETY: opcode/GlobalVariable and alignment were validated above.
        unsafe { api.LLVMSetAlignment(self.raw, bytes) };
        Ok(())
    }
    pub fn set_volatile(&self, yes: bool) -> Result<(), LlvmError> {
        use bindings::LLVMOpcode as O;
        require(
            matches!(
                self.opcode()?,
                O::LLVMLoad | O::LLVMStore | O::LLVMAtomicRMW | O::LLVMAtomicCmpXchg
            ),
            "LLVM value has no volatile flag",
        )?;
        // SAFETY: live instruction is a memory operation that supports volatile.
        unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMSetVolatile(self.raw, i32::from(yes))
        };
        Ok(())
    }
    pub fn set_ordering(&self, ordering: AtomicOrdering) -> Result<(), LlvmError> {
        use bindings::LLVMOpcode as O;
        let op = self.opcode()?;
        require(
            (op == O::LLVMLoad
                && !matches!(
                    ordering,
                    AtomicOrdering::Release | AtomicOrdering::AcquireRelease
                ))
                || (op == O::LLVMStore
                    && !matches!(
                        ordering,
                        AtomicOrdering::Acquire | AtomicOrdering::AcquireRelease
                    )),
            "invalid LLVM load/store ordering",
        )?;
        // SAFETY: live instruction is a load or store and the requested ordering is valid for it.
        unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMSetOrdering(self.raw, ordering as u32)
        };
        Ok(())
    }
}

impl<'m, 'ctx> Builder<'m, 'ctx> {
    pub fn build_atomic_rmw(
        &mut self,
        operation: AtomicRmw,
        pointer: &Value<'_, 'ctx>,
        value: &Value<'_, 'ctx>,
        ordering: AtomicOrdering,
        single_thread: bool,
    ) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.ensure_position()?;
        self.check_operand(pointer)?;
        self.check_operand(value)?;
        let floating = matches!(
            operation,
            AtomicRmw::FloatAdd | AtomicRmw::FloatSub | AtomicRmw::FloatMax | AtomicRmw::FloatMin
        );
        let valid_type = if floating {
            value.ty.kind.is_float()
        } else {
            atomic_integer(value.ty)
                || (operation == AtomicRmw::Exchange
                    && (value.ty.kind.is_float() || value.ty.kind == TypeKind::Pointer))
        };
        require(
            pointer.ty.kind == TypeKind::Pointer
                && valid_type
                && ordering as u32 >= AtomicOrdering::Monotonic as u32,
            "invalid LLVM atomic RMW operands or ordering",
        )?;
        // SAFETY: checked the supported operand families and ordering; all handles are live.
        self.module.wrap_value(unsafe {
            self.module.context.llvm.api().LLVMBuildAtomicRMW(
                self.raw,
                operation as u32,
                pointer.raw,
                value.raw,
                ordering as u32,
                i32::from(single_thread),
            )
        })
    }

    pub fn build_atomic_cmp_xchg(
        &mut self,
        pointer: &Value<'_, 'ctx>,
        expected: &Value<'_, 'ctx>,
        replacement: &Value<'_, 'ctx>,
        success: AtomicOrdering,
        failure: AtomicOrdering,
        single_thread: bool,
    ) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.ensure_position()?;
        for operand in [pointer, expected, replacement] {
            self.check_operand(operand)?;
        }
        require(
            pointer.ty.kind == TypeKind::Pointer
                && expected.ty == replacement.ty
                && (atomic_integer(expected.ty) || expected.ty.kind == TypeKind::Pointer),
            "invalid LLVM cmpxchg operands",
        )?;
        use AtomicOrdering as O;
        let valid = match failure {
            O::Monotonic => success as u32 >= O::Monotonic as u32,
            O::Acquire => matches!(
                success,
                O::Acquire | O::AcquireRelease | O::SequentiallyConsistent
            ),
            O::SequentiallyConsistent => success == O::SequentiallyConsistent,
            _ => false,
        };
        require(valid, "invalid LLVM cmpxchg success/failure orderings")?;
        // SAFETY: checked the operand types and both orderings; all handles are live.
        self.module.wrap_value(unsafe {
            self.module.context.llvm.api().LLVMBuildAtomicCmpXchg(
                self.raw,
                pointer.raw,
                expected.raw,
                replacement.raw,
                success as u32,
                failure as u32,
                i32::from(single_thread),
            )
        })
    }

    pub fn build_fence(
        &mut self,
        ordering: AtomicOrdering,
        single_thread: bool,
    ) -> Result<Value<'m, 'ctx>, LlvmError> {
        self.ensure_position()?;
        require(
            ordering as u32 >= AtomicOrdering::Acquire as u32,
            "invalid LLVM fence ordering",
        )?;
        // SAFETY: this is a live, positioned builder and an admissible fence ordering.
        self.module.wrap_value(unsafe {
            self.module.context.llvm.api().LLVMBuildFence(
                self.raw,
                ordering as u32,
                i32::from(single_thread),
                c"".as_ptr(),
            )
        })
    }
}

fn atomic_integer(ty: Type<'_>) -> bool {
    ty.integer_width()
        .is_some_and(|bits| bits >= 8 && bits.is_power_of_two())
}

/// The public attribute set is intentionally typed. A numeric payload must
/// not be applied to an LLVM attribute whose C API expects a type or range.
#[derive(Clone, Copy)]
pub enum Attribute<'ctx> {
    NoUnwind,
    NoInline,
    AlwaysInline,
    Cold,
    NoReturn,
    NoBuiltin,
    Naked,
    NoRedZone,
    UWTableAsync,
    NoAlias,
    NonNull,
    NoUndef,
    SignExt,
    ZeroExt,
    ReadOnly,
    WriteOnly,
    CapturesNone,
    Align(u32),
    AlignStack(u32),
    Dereferenceable(u64),
    SRet(Type<'ctx>),
    ByVal(Type<'ctx>),
}

#[derive(Clone, Copy, Debug)]
pub enum AttributeIndex {
    Function,
    Return,
    /// Zero-based argument index.
    Parameter(u32),
}

impl AttributeIndex {
    fn raw(self, arguments: usize) -> Result<u32, LlvmError> {
        match self {
            Self::Function => Ok(u32::MAX),
            Self::Return => Ok(0),
            Self::Parameter(index) if (index as usize) < arguments && index < u32::MAX - 1 => {
                Ok(index + 1)
            },
            Self::Parameter(_) => Err(LlvmError::new(
                "LLVM attribute parameter index out of range",
            )),
        }
    }
}

enum AttributeSite {
    FunctionOnly,
    ParameterOrReturn,
    ParameterOnly,
}

impl Attribute<'_> {
    fn materialize(
        self,
        context: &Context,
        location: AttributeIndex,
    ) -> Result<bindings::LLVMAttributeRef, LlvmError> {
        use AttributeSite::{FunctionOnly, ParameterOnly, ParameterOrReturn};
        let (name, number, ty, site) = match self {
            Self::NoUnwind => ("nounwind", 0, None, FunctionOnly),
            Self::NoInline => ("noinline", 0, None, FunctionOnly),
            Self::AlwaysInline => ("alwaysinline", 0, None, FunctionOnly),
            Self::Cold => ("cold", 0, None, FunctionOnly),
            Self::NoReturn => ("noreturn", 0, None, FunctionOnly),
            Self::NoBuiltin => ("nobuiltin", 0, None, FunctionOnly),
            Self::Naked => ("naked", 0, None, FunctionOnly),
            Self::NoRedZone => ("noredzone", 0, None, FunctionOnly),
            Self::UWTableAsync => ("uwtable", 2, None, FunctionOnly),
            Self::NoAlias => ("noalias", 0, None, ParameterOrReturn),
            Self::NonNull => ("nonnull", 0, None, ParameterOrReturn),
            Self::SignExt => ("signext", 0, None, ParameterOrReturn),
            Self::ZeroExt => ("zeroext", 0, None, ParameterOrReturn),
            Self::NoUndef => ("noundef", 0, None, ParameterOrReturn),
            Self::ReadOnly => ("readonly", 0, None, ParameterOnly),
            Self::WriteOnly => ("writeonly", 0, None, ParameterOnly),
            Self::CapturesNone => ("captures", 0, None, ParameterOnly),
            Self::Align(bytes) => {
                require(bytes.is_power_of_two(), "invalid LLVM alignment attribute")?;
                ("align", u64::from(bytes), None, ParameterOrReturn)
            },
            Self::AlignStack(bytes) => {
                require(
                    bytes.is_power_of_two(),
                    "invalid LLVM stack alignment attribute",
                )?;
                ("alignstack", u64::from(bytes), None, ParameterOnly)
            },
            Self::Dereferenceable(bytes) => {
                require(bytes != 0, "dereferenceable needs a nonzero byte count")?;
                ("dereferenceable", bytes, None, ParameterOrReturn)
            },
            Self::SRet(ty) => ("sret", 0, Some(ty), ParameterOnly),
            Self::ByVal(ty) => ("byval", 0, Some(ty), ParameterOnly),
        };
        let location_ok = matches!(
            (site, location),
            (FunctionOnly, AttributeIndex::Function)
                | (ParameterOrReturn, AttributeIndex::Return)
                | (
                    ParameterOnly | ParameterOrReturn,
                    AttributeIndex::Parameter(_)
                )
        );
        require(
            location_ok,
            "LLVM attribute cannot be attached at this location",
        )?;
        let api = context.llvm.api();
        let bytes = name.as_bytes();
        // SAFETY: the name is live and lookup reads exactly its length.
        let id = unsafe {
            api.LLVMGetEnumAttributeKindForName(bytes.as_ptr().cast::<c_char>(), bytes.len())
        };
        require(
            id != 0,
            "selected LLVM provider does not know this attribute",
        )?;
        let raw = if let Some(ty) = ty {
            context.check_type(ty)?;
            require(ty.is_sized(), "LLVM type attribute requires a sized type")?;
            // SAFETY: sret/byval are known type attributes, using a type from this live context.
            unsafe { api.LLVMCreateTypeAttribute(context.raw, id, ty.raw) }
        } else {
            // SAFETY: the enum is selected by a closed Rust type; captures(none) is the
            // integer encoding zero, and sized/alignment payloads have been checked.
            unsafe { api.LLVMCreateEnumAttribute(context.raw, id, number) }
        };
        require(!raw.is_null(), "LLVM could not create the attribute")?;
        Ok(raw)
    }
}

impl Function<'_, '_> {
    /// Add a function-level target or optimization string attribute.
    pub fn add_string_attribute(&self, key: &str, value: &str) -> Result<(), LlvmError> {
        self.module.check_handle(self.module, self.generation)?;
        require(!key.is_empty(), "empty LLVM string attribute key")?;
        let key_len = count(key.len())?;
        let value_len = count(value.len())?;
        let context = self.module.context;
        let api = context.llvm.api();
        // SAFETY: LLVM copies the two length-bounded strings into the live context.
        let attribute = unsafe {
            api.LLVMCreateStringAttribute(
                context.raw,
                key.as_ptr().cast(),
                key_len,
                value.as_ptr().cast(),
                value_len,
            )
        };
        require(
            !attribute.is_null(),
            "LLVM could not create the string attribute",
        )?;
        // SAFETY: function is live and LLVM owns the attribute in its context.
        unsafe { api.LLVMAddAttributeAtIndex(self.raw, u32::MAX, attribute) };
        Ok(())
    }

    pub fn add_attribute(
        &self,
        location: AttributeIndex,
        attribute: Attribute<'_>,
    ) -> Result<(), LlvmError> {
        self.module.check_handle(self.module, self.generation)?;
        let index = location.raw(self.function_type.parameters.len())?;
        let raw = attribute.materialize(self.module.context, location)?;
        // SAFETY: live function, valid attribute index, and attribute from this context.
        unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMAddAttributeAtIndex(self.raw, index, raw)
        };
        Ok(())
    }
    pub fn set_calling_convention(&self, convention: CallConvention) -> Result<(), LlvmError> {
        self.module.check_handle(self.module, self.generation)?;
        // SAFETY: the function is live and the convention has an admissible C discriminant.
        unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMSetFunctionCallConv(self.raw, convention as u32)
        };
        Ok(())
    }
}

impl Value<'_, '_> {
    pub fn add_call_site_attribute(
        &self,
        location: AttributeIndex,
        attribute: Attribute<'_>,
    ) -> Result<(), LlvmError> {
        require(
            self.opcode()? == bindings::LLVMOpcode::LLVMCall,
            "LLVM call-site attribute requires a call instruction",
        )?;
        let api = self.module.context.llvm.api();
        // SAFETY: self is a live call instruction.
        let index = location.raw(unsafe { api.LLVMGetNumArgOperands(self.raw) } as usize)?;
        let raw = attribute.materialize(self.module.context, location)?;
        // SAFETY: the call and its attribute index have been checked.
        unsafe { api.LLVMAddCallSiteAttribute(self.raw, index, raw) };
        Ok(())
    }
    pub fn set_instruction_calling_convention(
        &self,
        convention: CallConvention,
    ) -> Result<(), LlvmError> {
        require(
            self.opcode()? == bindings::LLVMOpcode::LLVMCall,
            "LLVM calling convention requires a call instruction",
        )?;
        // SAFETY: self is a live call instruction and the convention is valid.
        unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMSetInstructionCallConv(self.raw, convention as u32)
        };
        Ok(())
    }
    pub fn set_tail_call_kind(&self, kind: TailCall) -> Result<(), LlvmError> {
        require(
            self.opcode()? == bindings::LLVMOpcode::LLVMCall,
            "LLVM tail-call kind requires a call instruction",
        )?;
        // SAFETY: self is a live call instruction and the kind is valid.
        unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMSetTailCallKind(self.raw, kind as u32)
        };
        Ok(())
    }
    pub fn set_weak_cmp_xchg(&self, weak: bool) -> Result<(), LlvmError> {
        require(
            self.opcode()? == bindings::LLVMOpcode::LLVMAtomicCmpXchg,
            "weak requires an LLVM cmpxchg",
        )?;
        // SAFETY: self is a live cmpxchg instruction.
        unsafe {
            self.module
                .context
                .llvm
                .api()
                .LLVMSetWeak(self.raw, i32::from(weak))
        };
        Ok(())
    }
}

impl<'ctx> Module<'ctx> {
    /// Lookup an intrinsic by its unmangled base name. Non-overloaded names
    /// require no type list. For overloaded intrinsic families, validate the
    /// shape before LLVM's unchecked IIT descriptor indexing is reachable.
    pub fn get_intrinsic_declaration(
        &self,
        name: &str,
        types: &[Type<'ctx>],
    ) -> Result<Function<'_, 'ctx>, LlvmError> {
        let api = self.context.llvm.api();
        // SAFETY: the length-bounded name is live through lookup.
        let id = unsafe { api.LLVMLookupIntrinsicID(name.as_ptr().cast::<c_char>(), name.len()) };
        require(id != 0, "unknown LLVM intrinsic")?;
        let mut len = 0;
        // SAFETY: id is a valid intrinsic ID and LLVM returns its static base name.
        let base = unsafe { api.LLVMIntrinsicGetName(id, &mut len) };
        require(
            !base.is_null() && len == name.len(),
            "LLVM intrinsic lookup expects its exact base name",
        )?;
        // SAFETY: LLVM returned a non-null static name buffer of exactly len bytes.
        let base = unsafe { std::slice::from_raw_parts(base.cast::<u8>(), len) };
        require(
            base == name.as_bytes(),
            "LLVM intrinsic lookup expects its exact base name",
        )?;
        // SAFETY: id was returned by this provider.
        let overloaded = unsafe { api.LLVMIntrinsicIsOverloaded(id) } != 0;
        for &ty in types {
            self.context.check_type(ty)?;
        }
        let valid = if !overloaded {
            types.is_empty()
        } else {
            use TypeKind as K;
            match (name, types) {
                ("llvm.memcpy" | "llvm.memcpy.inline" | "llvm.memmove", [a, b, n]) => {
                    a.kind == K::Pointer && b.kind == K::Pointer && n.kind == K::Integer
                },
                ("llvm.ptrmask", [pointer, mask]) => {
                    pointer.kind == K::Pointer && mask.integer_width() == Some(64)
                },
                ("llvm.memset" | "llvm.memset.inline", [a, n]) => {
                    a.kind == K::Pointer && n.kind == K::Integer
                },
                ("llvm.stacksave" | "llvm.stackrestore", [ty]) => ty.kind == K::Pointer,
                ("llvm.wasm.memory.size" | "llvm.wasm.memory.grow", [ty]) => {
                    ty.integer_width() == Some(64)
                },
                (
                    "llvm.ctpop"
                    | "llvm.ctlz"
                    | "llvm.cttz"
                    | "llvm.bswap"
                    | "llvm.bitreverse"
                    | "llvm.sadd.with.overflow"
                    | "llvm.uadd.with.overflow"
                    | "llvm.ssub.with.overflow"
                    | "llvm.usub.with.overflow"
                    | "llvm.smul.with.overflow"
                    | "llvm.umul.with.overflow"
                    | "llvm.fshl"
                    | "llvm.fshr"
                    | "llvm.smin"
                    | "llvm.smax"
                    | "llvm.umin"
                    | "llvm.umax",
                    [ty],
                ) => ty.kind == K::Integer,
                (
                    "llvm.sqrt" | "llvm.fma" | "llvm.fabs" | "llvm.floor" | "llvm.ceil"
                    | "llvm.trunc" | "llvm.round" | "llvm.roundeven" | "llvm.minimum"
                    | "llvm.maximum" | "llvm.minnum" | "llvm.maxnum",
                    [ty],
                ) => ty.kind.is_float(),
                _ => false,
            }
        };
        require(
            valid,
            "unsupported or invalid LLVM intrinsic overload shape",
        )?;
        let mut raw = collect_raw(types.iter().map(|ty| ty.raw));
        let function = with_operands(&mut raw, |raw, len| {
            // SAFETY: the provider ID and exact argument recipe were established above.
            unsafe { api.LLVMGetIntrinsicDeclaration(self.raw, id, raw, len) }
        })?;
        require(
            !function.is_null(),
            "LLVM returned a null intrinsic declaration",
        )?;
        // SAFETY: function is a live LLVM intrinsic declaration.
        let function_type = unsafe { api.LLVMGlobalGetValueType(function) };
        // SAFETY: type is the exact function type from this LLVM declaration.
        let (result, params) = unsafe {
            (
                api.LLVMGetReturnType(function_type),
                api.parameters(function_type),
            )
        };
        Ok(Function {
            module: self,
            generation: self.generation.get(),
            raw: function,
            function_type: FunctionType {
                context: self.context,
                raw: function_type,
                result: self.context.wrap_type(result)?,
                parameters: params
                    .into_iter()
                    .map(|ty| self.context.wrap_type(ty))
                    .collect::<Result<_, _>>()?,
                // SAFETY: type is a live LLVM FunctionType.
                variadic: unsafe { api.LLVMIsFunctionVarArg(function_type) != 0 },
            },
        })
    }
}

impl<'ctx> Module<'ctx> {
    /// Form an inline-assembly callee using LLVM's normal constraints syntax.
    /// As with parsed IR, verify the finished module before optimization or
    /// code generation; LLVM's verifier validates the constraints on the call.
    pub fn get_inline_asm(
        &self,
        signature: &FunctionType<'ctx>,
        assembly: &[u8],
        constraints: &[u8],
        options: InlineAsmOptions,
    ) -> Result<Value<'_, 'ctx>, LlvmError> {
        self.context.check_type(signature.result)?;
        let dialect = if options.intel {
            bindings::LLVMInlineAsmDialect::LLVMInlineAsmDialectIntel
        } else {
            bindings::LLVMInlineAsmDialect::LLVMInlineAsmDialectATT
        };
        // SAFETY: the live type is a function type of this context, and LLVM
        // copies both slices using their exact byte extents.
        self.wrap_value(unsafe {
            self.context.llvm.api().LLVMGetInlineAsm(
                signature.raw,
                assembly.as_ptr().cast::<c_char>(),
                assembly.len(),
                constraints.as_ptr().cast::<c_char>(),
                constraints.len(),
                i32::from(options.side_effects),
                i32::from(options.align_stack),
                dialect,
                i32::from(options.can_unwind),
            )
        })
    }
}
