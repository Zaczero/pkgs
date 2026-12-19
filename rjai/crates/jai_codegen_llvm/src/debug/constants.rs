//! Constant debugger values, split along the target's inline storage layout.

use super::*;

#[derive(Clone, Copy)]
pub(crate) enum DebugConstantOperand {
    Scalar {
        ty: TypeId,
        constant: Option<jai_semantic_model::ConstId>,
    },
    ZeroInteger(u32),
    NullPointer,
}

pub(crate) struct DebugConstantValue {
    pub(crate) native: DebugConstantOperand,
    pub(crate) fragment: Option<(u64, u64)>,
}

impl LlvmModuleEmitter<'_> {
    pub(crate) fn debug_constant_values(
        &self,
        constant: jai_semantic_model::ConstId,
        ty: TypeId,
    ) -> Result<Option<Vec<DebugConstantValue>>, CodegenError> {
        let mut values = Vec::new();
        if !self.append_debug_constant_fragments(Some(constant), ty, 0, &mut values)?
            || values.is_empty()
        {
            return Ok(None);
        }
        if values.len() == 1 {
            let size = self.layout_size(ty)? * 8;
            if values[0].fragment == Some((0, size)) {
                values[0].fragment = None;
            }
        }
        Ok(Some(values))
    }

    fn append_debug_constant_fragments(
        &self,
        constant: Option<jai_semantic_model::ConstId>,
        ty: TypeId,
        offset: u64,
        values: &mut Vec<DebugConstantValue>,
    ) -> Result<bool, CodegenError> {
        if let Some(Type::Distinct { underlying, .. }) = self.types.get(ty) {
            return self.append_debug_constant_fragments(constant, *underlying, offset, values);
        }
        let value = constant
            .map(|id| {
                self.constants
                    .get(id)
                    .ok_or(CodegenError::MissingConstant(id))
            })
            .transpose()?;
        if !matches!(
            value,
            None | Some(
                ConstantValue::Integer(_)
                    | ConstantValue::Float(_)
                    | ConstantValue::Bool(_)
                    | ConstantValue::Character(_)
                    | ConstantValue::AbsolutePointer { .. }
                    | ConstantValue::Null
                    | ConstantValue::Aggregate { .. }
                    | ConstantValue::String(_)
            )
        ) {
            return Ok(false);
        }
        let layout = self.layout_for(ty)?;
        if layout.size == 0 {
            return Ok(true);
        }
        match (self.types.get(ty), value) {
            (
                Some(Type::FixedArray { element, length }),
                None | Some(ConstantValue::Aggregate { .. }),
            ) => {
                let fields = match value {
                    Some(ConstantValue::Aggregate { fields, .. }) => {
                        jai_semantic_model::resolve_array_constant_fields(
                            fields,
                            Some(*length),
                            "debug array",
                        )
                        .map_err(|error| CodegenError::UnsupportedType {
                            ty,
                            message: error.to_string(),
                        })?
                        .into_iter()
                        .collect::<BTreeMap<_, _>>()
                    },
                    _ => BTreeMap::new(),
                };
                let stride = self.layout_size(*element)? * 8;
                for index in 0..*length {
                    if !self.append_debug_constant_fragments(
                        fields.get(&index).copied(),
                        *element,
                        offset + index * stride,
                        values,
                    )? {
                        return Ok(false);
                    }
                }
                Ok(true)
            },
            (Some(Type::Aggregate { .. }), None | Some(ConstantValue::Aggregate { .. }))
                if self
                    .aggregate_definition(ty)
                    .is_some_and(|definition| definition.key.kind == AggregateKind::Struct) =>
            {
                let definition = self.aggregate_definition(ty).expect("struct definition");
                let fields = match value {
                    Some(ConstantValue::Aggregate { fields, .. }) => definition
                        .resolve_constant_fields(fields)
                        .map_err(|error| CodegenError::UnsupportedType {
                            ty,
                            message: error.to_string(),
                        })?
                        .into_iter()
                        .map(|(field, value)| {
                            let name = match field {
                                jai_semantic_model::AggregateConstantField::Member(member) => {
                                    member.name().to_owned()
                                },
                                jai_semantic_model::AggregateConstantField::UnionTag(tag) => {
                                    tag.name.clone()
                                },
                            };
                            (name, value)
                        })
                        .collect::<BTreeMap<_, _>>(),
                    _ => BTreeMap::new(),
                };
                let mut parts = layout.fields.clone();
                parts.sort_by_key(|field| field.offset);
                let mut end = 0;
                for field in parts {
                    let (child_ty, size) = {
                        let layouts = self.state.layouts.borrow();
                        let Some(LayoutIdentity::Semantic(child_ty)) =
                            layouts.identity(field.layout)
                        else {
                            return Ok(false);
                        };
                        (
                            *child_ty,
                            layouts.get(field.layout).expect("field layout").size,
                        )
                    };
                    if field.offset < end {
                        return Ok(false);
                    }
                    end = field.offset + size;
                    if !self.append_debug_constant_fragments(
                        fields.get(field.name.as_str()).copied(),
                        child_ty,
                        offset + field.offset * 8,
                        values,
                    )? {
                        return Ok(false);
                    }
                }
                Ok(true)
            },
            (
                Some(Type::Primitive(PrimitiveType::String)),
                None | Some(ConstantValue::String(_)),
            ) => {
                let bytes = match value {
                    Some(ConstantValue::String(bytes)) => bytes.as_slice(),
                    _ => &[],
                };
                // LLVM drops symbolic addresses from constant dbg.value fragments.
                // A partial descriptor would falsely expose its data pointer as zero.
                if !bytes.is_empty() {
                    return Ok(false);
                }
                let count_bits = self.target.int_size() * 8;
                values.push(DebugConstantValue {
                    native: DebugConstantOperand::ZeroInteger(count_bits as u32),
                    fragment: Some((offset, count_bits)),
                });
                values.push(DebugConstantValue {
                    native: DebugConstantOperand::NullPointer,
                    fragment: Some((offset + count_bits, self.target.pointer_size() * 8)),
                });
                Ok(true)
            },
            (
                _,
                None
                | Some(
                    ConstantValue::Integer(_)
                    | ConstantValue::Float(_)
                    | ConstantValue::Bool(_)
                    | ConstantValue::Character(_)
                    | ConstantValue::AbsolutePointer { .. }
                    | ConstantValue::Null,
                ),
            ) if self.integer_bits(ty).is_some()
                || self.float_bits(ty).is_some()
                || self.is_primitive_type(ty, PrimitiveType::Bool)
                || self.is_pointer_type(ty) =>
            {
                values.push(DebugConstantValue {
                    native: DebugConstantOperand::Scalar { ty, constant },
                    fragment: Some((offset, layout.size * 8)),
                });
                Ok(true)
            },
            _ => Ok(false),
        }
    }
}
