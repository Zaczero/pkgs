//! Semantic type classification, scalar widths, and target layout queries.

use super::*;

impl<'a> LlvmModuleEmitter<'a> {
    pub(crate) fn aggregate_definition(
        &self,
        ty: TypeId,
    ) -> Option<&jai_semantic_model::AggregateDef> {
        let Type::Aggregate { definition, .. } = self.types.get(ty)? else {
            return None;
        };
        self.aggregates?
            .get_finalized(*definition)
            .map(|definition| &**definition)
    }

    pub(crate) fn aggregate_member_type(
        &self,
        aggregate_type: TypeId,
        member: jai_semantic_model::FieldMemberRef<'_>,
    ) -> Result<TypeId, CodegenError> {
        member.ty().ok_or_else(|| CodegenError::UnsupportedType {
            ty: aggregate_type,
            message: format!(
                "aggregate member `{}` has a type pending per-instance completion",
                member.name()
            ),
        })
    }

    /// Whether a type carries no bytes, so a value of it cannot be stored.
    pub(crate) fn is_void_type(&self, ty: TypeId) -> bool {
        self.is_primitive_type(ty, PrimitiveType::Void)
    }

    pub(crate) fn is_union_type(&self, ty: TypeId) -> bool {
        self.aggregate_definition(self.types.strip_distinct(ty))
            .is_some_and(|definition| definition.key.kind == AggregateKind::Union)
    }

    pub(crate) fn is_primitive_type(&self, ty: TypeId, primitive: PrimitiveType) -> bool {
        matches!(
            self.types.get(self.types.strip_distinct(ty)),
            Some(Type::Primitive(candidate))
                if *candidate == primitive
        )
    }

    pub(crate) fn is_pointer_type(&self, ty: TypeId) -> bool {
        matches!(
            self.types.get(self.types.strip_distinct(ty)),
            Some(t) if t.pointer_parts().is_some()
        )
    }

    pub(crate) fn any_payload_alignment(&self, witness: TypeId) -> Result<u64, CodegenError> {
        if matches!(self.types.get(witness), Some(Type::Null)) {
            Ok(self.target.pointer_align())
        } else {
            self.type_alignment(witness)
        }
    }

    pub(crate) fn any_payload_size(&self, witness: TypeId) -> Result<u64, CodegenError> {
        if matches!(self.types.get(witness), Some(Type::Null)) {
            Ok(self.target.pointer_size())
        } else {
            self.data_image_root_size(witness)
                .or_else(|_| self.layout_size(witness))
        }
    }

    pub(crate) fn is_float(&self, ty: TypeId) -> bool {
        self.float_bits(ty).is_some()
    }

    pub(crate) fn float_bits(&self, ty: TypeId) -> Option<u16> {
        match self.types.get(self.types.strip_distinct(ty)) {
            // UntypedFloat is materialised as LLVM float (32-bit) on this backend.
            Some(Type::UntypedFloat) | Some(Type::Primitive(PrimitiveType::F32)) => Some(32),
            Some(Type::Primitive(PrimitiveType::F64)) => Some(64),
            _ => None,
        }
    }

    pub(crate) fn integer_bits(&self, ty: TypeId) -> Option<u16> {
        match self.types.get(ty) {
            Some(Type::UntypedInteger) => Some(64),
            Some(Type::Primitive(PrimitiveType::Bool)) => Some(1),
            Some(Type::Primitive(primitive)) => (*primitive)
                .integer_representation(self.target)
                .map(|representation| representation.bits),
            Some(Type::Distinct { underlying, .. }) => self.integer_bits(*underlying),
            Some(Type::Aggregate { definition, .. })
                if self
                    .aggregates
                    .and_then(|aggregates| aggregates.get_finalized(*definition))
                    .is_some_and(|definition| {
                        matches!(
                            definition.key.kind,
                            AggregateKind::Enum | AggregateKind::EnumFlags
                        )
                    }) =>
            {
                let underlying = self
                    .aggregates
                    .and_then(|aggregates| aggregates.get_finalized(*definition))?
                    .underlying?;
                self.integer_bits(underlying)
            },
            _ => None,
        }
    }

    pub(crate) fn is_signed_integer(&self, ty: TypeId) -> bool {
        match self.types.get(ty) {
            Some(Type::UntypedInteger) => true,
            Some(Type::Primitive(primitive)) => (*primitive)
                .integer_representation(self.target)
                .is_some_and(|representation| representation.signed),
            Some(Type::Distinct { underlying, .. }) => self.is_signed_integer(*underlying),
            Some(Type::Aggregate { definition, .. })
                if self
                    .aggregates
                    .and_then(|aggregates| aggregates.get_finalized(*definition))
                    .is_some_and(|definition| {
                        matches!(
                            definition.key.kind,
                            AggregateKind::Enum | AggregateKind::EnumFlags
                        )
                    }) =>
            {
                let Some(underlying) = self
                    .aggregates
                    .and_then(|aggregates| aggregates.get_finalized(*definition))
                    .and_then(|definition| definition.underlying)
                else {
                    return false;
                };
                self.is_signed_integer(underlying)
            },
            _ => false,
        }
    }

    pub(crate) fn layout_size(&self, ty: TypeId) -> Result<u64, CodegenError> {
        self.query_layout(ty, |layout| layout.size)
    }

    pub(crate) fn type_alignment(&self, ty: TypeId) -> Result<u64, CodegenError> {
        self.query_layout(ty, |layout| layout.align)
    }

    pub(crate) fn size_and_alignment(&self, ty: TypeId) -> Result<(u64, u64), CodegenError> {
        self.query_layout(ty, |layout| (layout.size, layout.align))
    }

    pub(crate) fn layout_for(
        &self,
        ty: TypeId,
    ) -> Result<jai_semantic_model::Layout, CodegenError> {
        self.query_layout(ty, Clone::clone)
    }

    fn query_layout<R>(
        &self,
        ty: TypeId,
        project: impl FnOnce(&jai_semantic_model::Layout) -> R,
    ) -> Result<R, CodegenError> {
        let empty_aggregates;
        let aggregates = if let Some(aggregates) = self.aggregates {
            aggregates
        } else {
            empty_aggregates = AggregateStore::new();
            &empty_aggregates
        };
        let mut layouts = self.state.layouts.borrow_mut();
        let id = layouts
            .layout_of(self.types, aggregates, ty, self.target)
            .map_err(|error| CodegenError::Layout(error.into_failure()))?;
        layouts
            .get(id)
            .map(project)
            .ok_or_else(|| CodegenError::UnsupportedType {
                ty,
                message: "published target layout is missing".into(),
            })
    }

    pub(crate) fn member_offset(&self, ty: TypeId, field: &str) -> Result<u64, CodegenError> {
        let descriptor = matches!(
            self.types.get(ty),
            Some(
                Type::Primitive(PrimitiveType::String)
                    | Type::ArrayView { .. }
                    | Type::ResizableArray { .. }
            )
        );
        if matches!(
            self.types.get(ty),
            Some(Type::Primitive(PrimitiveType::Any))
        ) {
            return match field {
                "type" => Ok(0),
                "value_pointer" => Ok(self.target.pointer_size()),
                _ => Err(CodegenError::UnsupportedInstruction(format!(
                    "Any has no field `{field}`"
                ))),
            };
        }
        if !descriptor && self.aggregates.is_none() {
            return Err(CodegenError::UnsupportedType {
                ty,
                message: "member layout requires an AggregateStore".into(),
            });
        }
        self.query_layout(ty, |layout| {
            layout
                .fields
                .iter()
                .find(|f| f.name == field)
                .map(|f| f.offset)
        })?
        .ok_or_else(|| {
            CodegenError::UnsupportedInstruction(if descriptor {
                format!("array descriptor has no field `{field}`")
            } else {
                format!("aggregate type {} has no field `{field}`", ty.0)
            })
        })
    }
}
