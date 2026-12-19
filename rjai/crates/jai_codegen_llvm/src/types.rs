//! Context-local mapping from semantic layout to native LLVM types.

use jai_llvm::Type as LlType;

use super::*;

pub(crate) struct TypeCache<'e, 'a, 'ctx> {
    pub(super) emitter: &'e LlvmModuleEmitter<'a>,
    pub(super) context: &'ctx jai_llvm::Context,
    cache: RefCell<BTreeMap<TypeId, LlType<'ctx>>>,
}

impl<'e, 'a, 'ctx> TypeCache<'e, 'a, 'ctx> {
    pub(crate) fn new(
        emitter: &'e LlvmModuleEmitter<'a>,
        context: &'ctx jai_llvm::Context,
    ) -> Self {
        Self {
            emitter,
            context,
            cache: RefCell::default(),
        }
    }

    pub(super) fn ty(&self, id: TypeId) -> Result<LlType<'ctx>, CodegenError> {
        if let Some(&ty) = self.cache.borrow().get(&id) {
            return Ok(ty);
        }
        let ty = self.lower(id)?;
        self.cache.borrow_mut().insert(id, ty);
        Ok(ty)
    }

    /// Boolean expressions use i1, but their addressable representation is
    /// a full byte. Never truncate the high bits when moving an aggregate.
    pub(super) fn storage(&self, id: TypeId) -> Result<LlType<'ctx>, CodegenError> {
        let ty = self.ty(id)?;
        if ty.integer_width() == Some(1) {
            self.int(8)
        } else {
            Ok(ty)
        }
    }

    /// Standalone marker homes need an address and opaque pointer arithmetic
    /// steps by bytes. Neither changes the size of an embedded marker.
    pub(super) fn addressable(&self, id: TypeId) -> Result<LlType<'ctx>, CodegenError> {
        if self.emitter.is_void_type(id) {
            self.int(8)
        } else {
            self.storage(id)
        }
    }

    pub(super) fn int(&self, width: u32) -> Result<LlType<'ctx>, CodegenError> {
        Ok(self.context.int_type(width)?)
    }

    pub(super) fn ptr(&self) -> Result<LlType<'ctx>, CodegenError> {
        Ok(self.context.pointer_type(0)?)
    }

    pub(super) fn bytes(&self, size: u64) -> Result<LlType<'ctx>, CodegenError> {
        Ok(self.context.array_type2(self.int(8)?, size)?)
    }

    fn target_int(&self) -> Result<LlType<'ctx>, CodegenError> {
        self.int((self.emitter.target.int_size() * 8) as u32)
    }

    fn lower(&self, id: TypeId) -> Result<LlType<'ctx>, CodegenError> {
        let e = self.emitter;
        let ctx = self.context;
        let ty = match e.types.get(id).ok_or(CodegenError::MissingType(id))? {
            Type::Distinct { underlying, .. } => return self.ty(*underlying),
            Type::Error => return self.int(8),
            Type::Null => return self.ptr(),
            Type::Primitive(p) => {
                if let Some(repr) = p.integer_representation(e.target) {
                    return self.int(u32::from(repr.bits));
                }
                match p {
                    // LLVM void is reserved for absent results. A Jai marker
                    // is a first-class value with zero size and array stride.
                    PrimitiveType::Void => return self.bytes(0),
                    PrimitiveType::Bool => return self.int(1),
                    PrimitiveType::F32 => ctx.float_type()?,
                    PrimitiveType::F64 => ctx.double_type()?,
                    PrimitiveType::String => {
                        ctx.struct_type(&[self.target_int()?, self.ptr()?], false)?
                    },
                    PrimitiveType::Type | PrimitiveType::Code | PrimitiveType::CodeNode => {
                        return self.ptr();
                    },
                    PrimitiveType::Any => ctx.struct_type(&[self.ptr()?, self.ptr()?], false)?,
                    other => {
                        return Err(unsupported_type(
                            id,
                            format!("unsupported primitive {other:?}"),
                        ));
                    },
                }
            },
            Type::UntypedInteger => return self.int(64),
            Type::UntypedFloat => ctx.float_type()?,
            t if t.accepts_null_pointer() => return self.ptr(),
            Type::FixedArray { element, length } => {
                ctx.array_type2(self.storage(*element)?, *length)?
            },
            Type::Aggregate { definition, .. } => {
                let Some(definition) = e
                    .aggregates
                    .and_then(|table| table.get_finalized(*definition))
                else {
                    return self.bytes(e.layout_size(id)?);
                };
                match definition.key.kind {
                    AggregateKind::Struct => return self.layout(id, &e.layout_for(id)?),
                    AggregateKind::Enum | AggregateKind::EnumFlags => {
                        return self.ty(definition
                            .underlying
                            .ok_or_else(|| unsupported_type(id, "enum has no underlying type"))?);
                    },
                    _ => return self.bytes(e.layout_size(id)?),
                }
            },
            Type::ArrayView { .. } | Type::ResizableArray { .. } => {
                return self.layout(id, &e.layout_for(id)?);
            },
            other => {
                return Err(unsupported_type(
                    id,
                    format!("no direct storage type for {other:?}"),
                ));
            },
        };
        Ok(ty)
    }

    pub(super) fn layout_value(
        &self,
        id: jai_semantic_model::LayoutId,
        owner: TypeId,
    ) -> Result<LlType<'ctx>, CodegenError> {
        use jai_semantic_model::LayoutIdentity;
        let layout = self
            .emitter
            .state
            .layouts
            .borrow()
            .get(id)
            .cloned()
            .ok_or_else(|| unsupported_type(owner, "missing physical layout"))?;
        match layout.identity {
            LayoutIdentity::Semantic(ty) => self.storage(ty),
            LayoutIdentity::Pointer => self.ptr(),
            LayoutIdentity::TargetInteger => self.target_int(),
            LayoutIdentity::PhysicalAggregate(_) => self.layout(owner, &layout),
        }
    }

    fn layout(
        &self,
        owner: TypeId,
        layout: &jai_semantic_model::Layout,
    ) -> Result<LlType<'ctx>, CodegenError> {
        let parts = self.emitter.llvm_layout_parts(owner, layout)?;
        let packed = self
            .emitter
            .llvm_layout_requires_packing(owner, layout, &parts)?;
        let members = parts
            .iter()
            .map(|part| match part.fields.as_slice() {
                [] => self.bytes(part.size),
                [field] => self.layout_value(field.layout, owner),
                [_, _] => Ok(self.context.vector_type(self.context.float_type()?, 2)?),
                _ => Err(unsupported_type(owner, "unknown physical field grouping")),
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(self.context.struct_type(&members, packed)?)
    }

    pub(super) fn scalar(&self, kind: jai_abi::AbiScalar) -> Result<LlType<'ctx>, CodegenError> {
        match kind {
            jai_abi::AbiScalar::Integer(width) => self.int(u32::from(width.bits())),
            jai_abi::AbiScalar::Float32 => Ok(self.context.float_type()?),
            jai_abi::AbiScalar::Float64 => Ok(self.context.double_type()?),
            jai_abi::AbiScalar::Pointer => self.ptr(),
        }
    }
}
