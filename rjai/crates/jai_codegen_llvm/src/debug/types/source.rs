//! Select reachable source types and describe their names, encodings and layouts.

use super::*;

impl LlvmModuleEmitter<'_> {
    pub(super) fn debug_basic_type(&self, ty: TypeId) -> Option<(String, u64, DwarfEncoding)> {
        let result = match self.types.get(ty)? {
            // Void has no source alias to wrap, but still needs a DI node so
            // *void can name baseType.
            Type::Primitive(PrimitiveType::Void) => ("void".into(), 0, DwarfEncoding::Unsigned),
            Type::Primitive(PrimitiveType::Bool) => ("_Bool".into(), 8, DwarfEncoding::Boolean),
            Type::Primitive(PrimitiveType::U8) => {
                ("unsigned char".into(), 8, DwarfEncoding::Unsigned)
            },
            Type::Primitive(PrimitiveType::U16) => {
                ("unsigned short".into(), 16, DwarfEncoding::Unsigned)
            },
            Type::Primitive(PrimitiveType::U32) => {
                ("unsigned int".into(), 32, DwarfEncoding::Unsigned)
            },
            Type::Primitive(PrimitiveType::U64) => {
                ("unsigned long long".into(), 64, DwarfEncoding::Unsigned)
            },
            Type::Primitive(PrimitiveType::U128) => {
                ("unsigned __int128".into(), 128, DwarfEncoding::Unsigned)
            },
            Type::Primitive(PrimitiveType::S8) => ("signed char".into(), 8, DwarfEncoding::Signed),
            Type::Primitive(PrimitiveType::S16) => ("short".into(), 16, DwarfEncoding::Signed),
            Type::Primitive(PrimitiveType::S32) => ("int".into(), 32, DwarfEncoding::Signed),
            Type::Primitive(PrimitiveType::S64) => ("long long".into(), 64, DwarfEncoding::Signed),
            Type::Primitive(PrimitiveType::S128) => ("__int128".into(), 128, DwarfEncoding::Signed),
            Type::Primitive(PrimitiveType::F32) => ("float".into(), 32, DwarfEncoding::Float),
            Type::Primitive(PrimitiveType::F64) => ("double".into(), 64, DwarfEncoding::Float),
            _ => return None,
        };
        Some(result)
    }

    pub(super) fn debug_any_representation_type(
        &self,
        owner: TypeId,
    ) -> Result<TypeId, CodegenError> {
        let aggregates = self
            .aggregates
            .ok_or_else(|| CodegenError::UnsupportedType {
                ty: owner,
                message:
                    "Preload's canonical Any_Struct declaration is unavailable for debug metadata"
                        .into(),
            })?;
        jai_semantic_model::any_representation_type(self.types, aggregates).map_err(|error| {
            CodegenError::UnsupportedType {
                ty: owner,
                message: error.to_string(),
            }
        })
    }

    pub(super) fn debug_type_name(&self, ty: TypeId) -> String {
        let empty_aggregates = AggregateStore::new();
        jai_semantic_model::type_to_string(
            self.types,
            self.aggregates.unwrap_or(&empty_aggregates),
            ty,
        )
        .unwrap_or_else(|| format!("jai.type.{}", ty.0))
    }

    pub(super) fn debug_primitive_id(
        &self,
        owner: TypeId,
        primitive: PrimitiveType,
    ) -> Result<TypeId, CodegenError> {
        self.types
            .find(&Type::Primitive(primitive))
            .ok_or_else(|| CodegenError::UnsupportedType {
                ty: owner,
                message: format!("canonical {primitive:?} type is missing for debug metadata"),
            })
    }

    pub(super) fn collect_debug_type(
        &self,
        native: &TypeCache<'_, '_, '_>,
        ty: TypeId,
        selected: &mut BTreeSet<TypeId>,
    ) -> Result<(), CodegenError> {
        if selected.contains(&ty) {
            return Ok(());
        }
        if let Some(definition) = self.aggregate_definition(ty)
            && matches!(
                definition.key.kind,
                AggregateKind::Struct | AggregateKind::Union
            )
        {
            for member in definition
                .field_records()
                .map_err(|error| CodegenError::UnsupportedType {
                    ty,
                    message: error.to_string(),
                })?
                .iter()
            {
                self.aggregate_member_type(ty, member)?;
            }
        }
        let Some(source) = self.types.get(ty) else {
            return Ok(());
        };
        // Void is not a first-class LLVM value, but *void needs a DI base type.
        if !matches!(source, Type::Primitive(PrimitiveType::Void)) && native.ty(ty).is_err() {
            return Ok(());
        }
        // Mark before descending so recursive pointers can refer back to this type.
        selected.insert(ty);
        match source {
            Type::Primitive(PrimitiveType::Any) => {
                let representation = self.debug_any_representation_type(ty)?;
                let definition = self.aggregate_definition(representation).ok_or_else(|| {
                    CodegenError::UnsupportedType {
                        ty,
                        message: "Preload's canonical Any_Struct definition is incomplete".into(),
                    }
                })?;
                for member in definition
                    .field_records()
                    .map_err(|error| CodegenError::UnsupportedType {
                        ty: representation,
                        message: error.to_string(),
                    })?
                    .iter()
                {
                    let member_type = self.aggregate_member_type(representation, member)?;
                    self.collect_debug_type(native, member_type, selected)?;
                }
            },
            Type::Primitive(PrimitiveType::String) => {
                for primitive in [PrimitiveType::S64, PrimitiveType::U8] {
                    let child = self.debug_primitive_id(ty, primitive)?;
                    self.collect_debug_type(native, child, selected)?;
                }
            },
            Type::RecursiveAlias { pointee, .. } | Type::Pointer { pointee, .. } => {
                self.collect_debug_type(native, *pointee, selected)?;
            },
            Type::FixedArray { element, .. } => {
                self.collect_debug_type(native, *element, selected)?;
            },
            Type::ArrayView { element } => {
                self.collect_debug_type(native, *element, selected)?;
                let integer = self.debug_primitive_id(ty, PrimitiveType::S64)?;
                self.collect_debug_type(native, integer, selected)?;
            },
            Type::ResizableArray { element } => {
                self.collect_debug_type(native, *element, selected)?;
                for primitive in [PrimitiveType::S64, PrimitiveType::Void] {
                    let child = self.debug_primitive_id(ty, primitive)?;
                    self.collect_debug_type(native, child, selected)?;
                }
            },
            Type::Procedure {
                parameters,
                returns,
                ..
            } => {
                for parameter in parameters {
                    self.collect_debug_type(native, parameter.ty, selected)?;
                }
                for &return_type in returns {
                    self.collect_debug_type(native, return_type, selected)?;
                }
            },
            Type::Aggregate {
                definition: aggregate_id,
                ..
            } => {
                if let Some(aggregates) = self
                    .aggregates
                    .and_then(|aggregates| aggregates.get_finalized(*aggregate_id))
                {
                    if matches!(
                        aggregates.key.kind,
                        AggregateKind::Enum | AggregateKind::EnumFlags
                    ) {
                        if let Some(underlying) = aggregates.underlying {
                            self.collect_debug_type(native, underlying, selected)?;
                        }
                    } else if matches!(
                        aggregates.key.kind,
                        AggregateKind::Struct | AggregateKind::Union
                    ) {
                        if let Some(tag) = &aggregates.union_tag {
                            self.collect_debug_type(native, tag.ty, selected)?;
                        }
                        for member in aggregates
                            .field_records()
                            .map_err(|error| CodegenError::UnsupportedType {
                                ty,
                                message: error.to_string(),
                            })?
                            .iter()
                        {
                            let member_type = self.aggregate_member_type(ty, member)?;
                            self.collect_debug_type(native, member_type, selected)?;
                        }
                    }
                }
            },
            Type::Distinct { underlying, .. } => {
                self.collect_debug_type(native, *underlying, selected)?;
            },
            _ => {},
        }
        Ok(())
    }
}

impl LlvmModuleEmitter<'_> {
    pub(crate) fn debug_members<'d>(
        &self,
        aggregate_type: TypeId,
        definition: &'d jai_semantic_model::AggregateDef,
        layout: &jai_semantic_model::Layout,
        has_type: impl Fn(TypeId) -> bool,
    ) -> Result<Vec<DebugMemberLayout<'d>>, CodegenError> {
        use jai_semantic_model::LayoutFieldOrigin;

        let invariant = |message: String| CodegenError::UnsupportedType {
            ty: aggregate_type,
            message: format!("aggregate debug layout invariant: {message}"),
        };
        let fields = definition
            .field_records()
            .map_err(|error| invariant(error.to_string()))?;
        let mut declarations =
            Vec::with_capacity(fields.len() + usize::from(definition.union_tag.is_some()));
        if let Some(tag) = &definition.union_tag {
            declarations.push((
                LayoutFieldOrigin::UnionTag(definition.id),
                Some(tag.name.as_str()),
                tag.ty,
            ));
        }
        for member in fields.iter() {
            let member_type = self.aggregate_member_type(aggregate_type, member)?;
            // HIR marks source-anonymous aggregate members with an
            // unspellable `<anonymous:N>` name; preserve that marker's unnamed
            // C11 member DIE convention without flattening named `using` fields.
            let anonymous_carrier = member.exposure().is_using()
                && member.name().starts_with("<anonymous:")
                && member.name().ends_with('>')
                && self
                    .aggregate_definition(member_type)
                    .is_some_and(|child| child.anonymous);
            declarations.push((
                LayoutFieldOrigin::Member(member.identity()),
                (!anonymous_carrier).then_some(member.name()),
                member_type,
            ));
        }
        let mut members = Vec::with_capacity(declarations.len());
        for (origin, name, member_type) in declarations {
            if !has_type(member_type) {
                return Err(invariant(format!("{origin:?} has no debug type")));
            }
            let mut fields = layout.fields.iter().filter(|field| field.origin == origin);
            let field = fields
                .next()
                .ok_or_else(|| invariant(format!("{origin:?} has no field correspondence")))?;
            if fields.next().is_some() {
                return Err(invariant(format!(
                    "{origin:?} has multiple field correspondences"
                )));
            }
            let layouts = self.state.layouts.borrow();
            let child = layouts
                .get(field.layout)
                .ok_or_else(|| invariant(format!("{origin:?} has no child layout")))?;
            if layouts.type_of(field.layout) != Some(member_type) {
                return Err(invariant(format!("{origin:?} has a different layout type")));
            }
            let size = child.size;
            members.push(DebugMemberLayout {
                name: name.unwrap_or(""),
                ty: member_type,
                size,
                offset: field.offset,
                align: child.align,
            });
        }
        Ok(members)
    }
}
#[derive(Debug)]
pub(crate) struct DebugMemberLayout<'a> {
    pub(crate) name: &'a str,
    pub(crate) ty: TypeId,
    pub(crate) size: u64,
    pub(crate) offset: u64,
    pub(crate) align: u64,
}
