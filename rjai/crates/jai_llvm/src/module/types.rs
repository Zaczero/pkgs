//! Context-owned LLVM type handles and structural type validation.

use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum TypeKind {
    Void,
    Integer,
    Half,
    Float,
    Double,
    Pointer,
    Array,
    Struct,
    Vector,
    ScalableVector,
    Function,
    Metadata,
    Other(u32),
}

impl TypeKind {
    pub(super) const fn is_first_class(self) -> bool {
        matches!(
            self,
            Self::Integer
                | Self::Half
                | Self::Float
                | Self::Double
                | Self::Pointer
                | Self::Array
                | Self::Struct
                | Self::Vector
                | Self::ScalableVector
        )
    }
    pub(super) const fn is_float(self) -> bool {
        matches!(self, Self::Half | Self::Float | Self::Double)
    }
}

impl<'ctx> Type<'ctx> {
    pub fn kind(self) -> TypeKind {
        self.kind
    }
    pub fn integer_width(self) -> Option<u32> {
        // SAFETY: this method queries a live integer type only.
        (self.kind == TypeKind::Integer)
            .then(|| unsafe { self.context.llvm.api().LLVMGetIntTypeWidth(self.raw) })
    }
    pub fn address_space(self) -> Option<u32> {
        // SAFETY: this method queries a live pointer type only.
        (self.kind == TypeKind::Pointer)
            .then(|| unsafe { self.context.llvm.api().LLVMGetPointerAddressSpace(self.raw) })
    }
    pub fn is_sized(self) -> bool {
        // SAFETY: the type lives in the borrowed context.
        unsafe { self.context.llvm.api().LLVMTypeIsSized(self.raw) != 0 }
    }
    pub fn element(self) -> Option<Self> {
        if !matches!(
            self.kind,
            TypeKind::Array | TypeKind::Vector | TypeKind::ScalableVector
        ) {
            return None;
        }
        // SAFETY: an LLVM array or vector has a live element type in the same context.
        let raw = unsafe { self.context.llvm.api().LLVMGetElementType(self.raw) };
        self.context.wrap_type(raw).ok()
    }
    pub fn aggregate_field(self, index: u32) -> Option<Self> {
        let api = self.context.llvm.api();
        match self.kind {
            TypeKind::Struct => {
                // SAFETY: the type is a live struct, and we check the field range before indexing.
                let raw = unsafe {
                    if index >= api.LLVMCountStructElementTypes(self.raw) {
                        return None;
                    }
                    api.LLVMStructGetTypeAtIndex(self.raw, index)
                };
                self.context.wrap_type(raw).ok()
            },
            TypeKind::Array => {
                // SAFETY: the type is a live array.
                if u64::from(index) >= unsafe { api.LLVMGetArrayLength2(self.raw) } {
                    return None;
                }
                self.element()
            },
            _ => None,
        }
    }
}

impl<'ctx> FunctionType<'ctx> {
    pub fn as_type(&self) -> Type<'ctx> {
        Type {
            context: self.context,
            raw: self.raw,
            kind: TypeKind::Function,
        }
    }
}

macro_rules! primitive_type {
    ($name:ident, $ffi:ident) => {
        pub fn $name(&self) -> Result<Type<'_>, LlvmError> {
            // SAFETY: LLVM interns primitive types in this live context.
            self.wrap_type(unsafe { self.llvm.api().$ffi(self.raw) })
        }
    };
}

impl Context {
    primitive_type!(void_type, LLVMVoidTypeInContext);
    primitive_type!(half_type, LLVMHalfTypeInContext);
    primitive_type!(float_type, LLVMFloatTypeInContext);
    primitive_type!(double_type, LLVMDoubleTypeInContext);

    pub(super) fn check_type(&self, ty: Type<'_>) -> Result<(), LlvmError> {
        if !std::ptr::eq(self, ty.context) {
            return Err(LlvmError::new("LLVM type belongs to another context"));
        }
        Ok(())
    }

    /// Wrap a type returned by this context or one of its objects.
    pub(super) fn wrap_type(&self, raw: bindings::LLVMTypeRef) -> Result<Type<'_>, LlvmError> {
        if raw.is_null() {
            return Err(LlvmError::new("LLVM returned a null type"));
        }
        use bindings::LLVMTypeKind as K;
        // SAFETY: all callers pass a type returned for this live context.
        let kind = match unsafe { self.llvm.api().LLVMGetTypeKind(raw) } {
            K::LLVMVoidTypeKind => TypeKind::Void,
            K::LLVMIntegerTypeKind => TypeKind::Integer,
            K::LLVMHalfTypeKind => TypeKind::Half,
            K::LLVMFloatTypeKind => TypeKind::Float,
            K::LLVMDoubleTypeKind => TypeKind::Double,
            K::LLVMPointerTypeKind => TypeKind::Pointer,
            K::LLVMArrayTypeKind => TypeKind::Array,
            K::LLVMStructTypeKind => TypeKind::Struct,
            K::LLVMVectorTypeKind => TypeKind::Vector,
            K::LLVMScalableVectorTypeKind => TypeKind::ScalableVector,
            K::LLVMFunctionTypeKind => TypeKind::Function,
            K::LLVMMetadataTypeKind => TypeKind::Metadata,
            other => TypeKind::Other(other),
        };
        Ok(Type {
            context: self,
            raw,
            kind,
        })
    }

    pub fn array_type2<'ctx>(
        &'ctx self,
        element: Type<'ctx>,
        len: u64,
    ) -> Result<Type<'ctx>, LlvmError> {
        self.check_type(element)?;
        if !element.kind.is_first_class() || element.kind == TypeKind::ScalableVector {
            return Err(LlvmError::new("invalid LLVM array element type"));
        }
        // SAFETY: element is an admissible array element in this live context.
        self.wrap_type(unsafe { self.llvm.api().LLVMArrayType2(element.raw, len) })
    }

    pub fn vector_type<'ctx>(
        &'ctx self,
        element: Type<'ctx>,
        len: u32,
    ) -> Result<Type<'ctx>, LlvmError> {
        self.check_type(element)?;
        if len == 0
            || !(element.kind.is_float()
                || matches!(element.kind, TypeKind::Integer | TypeKind::Pointer))
        {
            return Err(LlvmError::new("invalid LLVM vector shape"));
        }
        // SAFETY: LLVM accepts these scalar elements and a nonzero lane count.
        self.wrap_type(unsafe { self.llvm.api().LLVMVectorType(element.raw, len) })
    }

    fn check_struct_fields(&self, fields: &[Type<'_>]) -> Result<(), LlvmError> {
        for &field in fields {
            self.check_type(field)?;
            if !field.kind.is_first_class() {
                return Err(LlvmError::new("invalid LLVM struct field type"));
            }
        }
        Ok(())
    }

    pub fn struct_type<'ctx>(
        &'ctx self,
        fields: &[Type<'ctx>],
        packed: bool,
    ) -> Result<Type<'ctx>, LlvmError> {
        self.check_struct_fields(fields)?;
        let mut raw = collect_raw(fields.iter().map(|field| field.raw));
        self.wrap_type(with_operands(&mut raw, |raw, len| {
            // SAFETY: field types and buffer length have been checked for this context.
            unsafe {
                self.llvm
                    .api()
                    .LLVMStructTypeInContext(self.raw, raw, len, i32::from(packed))
            }
        })?)
    }

    pub fn named_struct_type(&self, name: &str) -> Result<Type<'_>, LlvmError> {
        let name = c_string(name, "identified struct type name")?;
        // SAFETY: the context and name remain live through construction.
        self.wrap_type(unsafe {
            self.llvm
                .api()
                .LLVMStructCreateNamed(self.raw, name.as_ptr())
        })
    }

    /// Supply the body of an opaque identified struct exactly once. Pointer
    /// recursion is allowed; recursive containment by value is rejected.
    pub fn struct_set_body(
        &self,
        ty: Type<'_>,
        fields: &[Type<'_>],
        packed: bool,
    ) -> Result<(), LlvmError> {
        self.check_type(ty)?;
        self.check_struct_fields(fields)?;
        let api = self.llvm.api();
        // SAFETY: LLVMIsOpaqueStruct is queried only on a live struct type.
        if ty.kind != TypeKind::Struct || unsafe { api.LLVMIsOpaqueStruct(ty.raw) } == 0 {
            return Err(LlvmError::new(
                "LLVM struct body can only be set on an opaque identified struct",
            ));
        }
        let mut pending = fields.to_vec();
        let mut visited = rustc_hash::FxHashSet::default();
        while let Some(field) = pending.pop() {
            if field == ty {
                return Err(LlvmError::new("recursive LLVM value struct"));
            }
            if !visited.insert(field.raw) {
                continue;
            }
            if field.kind == TypeKind::Struct {
                // SAFETY: field is a live struct in this context.
                let len = unsafe { api.LLVMCountStructElementTypes(field.raw) };
                pending.extend((0..len).filter_map(|index| field.aggregate_field(index)));
            } else if let Some(element) = field.element() {
                pending.push(element);
            }
        }
        let mut raw = collect_raw(fields.iter().map(|field| field.raw));
        with_operands(&mut raw, |raw, len| {
            // SAFETY: the struct is still opaque, containment is acyclic, and input fields are live and admissible.
            unsafe { api.LLVMStructSetBody(ty.raw, raw, len, i32::from(packed)) }
        })?;
        Ok(())
    }
}

pub(super) fn count<N: TryFrom<usize>>(len: usize) -> Result<N, LlvmError> {
    N::try_from(len).map_err(|_| LlvmError::new("LLVM operand count exceeds the C API width"))
}

/// Keep the common short operand arrays inline while retaining their actual length.
pub(super) fn collect_raw<T>(items: impl IntoIterator<Item = T>) -> smallvec::SmallVec<[T; 8]> {
    items.into_iter().collect()
}

/// Lend the initialized elements and their checked C ABI count for one call.
/// The provider must not retain the pointer beyond the call.
pub(super) fn with_operands<T, N: TryFrom<usize>, R>(
    items: &mut [T],
    call: impl FnOnce(*mut T, N) -> R,
) -> Result<R, LlvmError> {
    let len = count(items.len())?;
    Ok(call(items.as_mut_ptr(), len))
}
