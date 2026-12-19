//! Choose physical aggregate fields, padding and alignment from target layouts.

use super::*;

// Stock LLVM 22.1.8 SelectionDAG crashes on a zero-valued 1 MiB aggregate
// store. Remove this cutoff only after the reduced IR and production form pass
// with the stock LLVM selected for release. This is an emitter strategy, not a
// Jai size or ABI rule.
const DIRECT_AGGREGATE_POINTER_WORDS: u64 = 4;

pub(crate) struct LlvmLayoutPart {
    pub(crate) fields: Vec<FieldLayout>,
    pub(crate) offset: u64,
    pub(crate) size: u64,
    pub(crate) alignment: u64,
}

impl<'a> LlvmModuleEmitter<'a> {
    pub(crate) fn aggregate_storage_threshold(&self) -> u64 {
        self.target
            .pointer_size()
            .saturating_mul(DIRECT_AGGREGATE_POINTER_WORDS)
    }

    pub(crate) fn is_aggregate_payload(&self, ty: TypeId) -> bool {
        let representation = self.types.strip_distinct(ty);
        match self.types.get(representation) {
            Some(Type::FixedArray { .. }) => true,
            Some(Type::Aggregate { .. }) => {
                self.aggregate_definition(representation)
                    .is_none_or(|definition| {
                        matches!(
                            definition.key.kind,
                            AggregateKind::Struct | AggregateKind::Union
                        )
                    })
            },
            _ => false,
        }
    }

    pub(crate) fn uses_aggregate_storage(&self, ty: TypeId) -> Result<bool, CodegenError> {
        if !self.is_aggregate_payload(ty) {
            return Ok(false);
        }
        Ok(self.layout_size(ty)? > self.aggregate_storage_threshold())
    }

    pub(crate) fn llvm_layout_requires_packing(
        &self,
        ty: TypeId,
        layout: &jai_semantic_model::Layout,
        parts: &[LlvmLayoutPart],
    ) -> Result<bool, CodegenError> {
        let mut offset = 0u64;
        let mut alignment = 1u64;
        for part in parts {
            let field_alignment = part.alignment;
            if field_alignment == 0 || !field_alignment.is_power_of_two() {
                return Err(CodegenError::UnsupportedType {
                    ty,
                    message: format!("invalid LLVM field alignment {field_alignment}"),
                });
            }
            alignment = alignment.max(field_alignment);
            offset = jai_base::checked_align_up(offset, field_alignment).ok_or_else(|| {
                CodegenError::UnsupportedType {
                    ty,
                    message: "LLVM aggregate offset overflows".into(),
                }
            })?;
            if offset != part.offset {
                return Ok(true);
            }
            offset =
                offset
                    .checked_add(part.size)
                    .ok_or_else(|| CodegenError::UnsupportedType {
                        ty,
                        message: "LLVM aggregate size overflows".into(),
                    })?;
        }
        let natural_size = jai_base::checked_align_up(offset, alignment).ok_or_else(|| {
            CodegenError::UnsupportedType {
                ty,
                message: "LLVM aggregate size overflows".into(),
            }
        })?;
        Ok(alignment > layout.align || natural_size != layout.size)
    }

    fn llvm_layout_type_alignment(
        &self,
        ty: TypeId,
        layout: &jai_semantic_model::Layout,
    ) -> Result<u64, CodegenError> {
        let parts = self.llvm_layout_parts(ty, layout)?;
        if self.llvm_layout_requires_packing(ty, layout, &parts)? {
            return Ok(1);
        }
        Ok(parts.iter().map(|part| part.alignment).max().unwrap_or(1))
    }

    fn llvm_type_alignment(&self, ty: TypeId) -> Result<u64, CodegenError> {
        let definition = self.types.get(ty).ok_or(CodegenError::MissingType(ty))?;
        match definition {
            Type::Distinct { underlying, .. } => self.llvm_type_alignment(*underlying),
            Type::Error => Ok(1),
            t if matches!(t, Type::Null) || t.accepts_null_pointer() => {
                Ok(self.target.pointer_align())
            },
            Type::Primitive(_) => Ok(self.type_alignment(ty)?),
            Type::UntypedInteger => Ok(self.target.int_size()),
            Type::UntypedFloat => Ok(4),
            Type::FixedArray { element, .. } => self.llvm_type_alignment(*element),
            Type::FixedArraySymbolic { .. } => Err(CodegenError::UnsupportedType {
                ty,
                message: "symbolic fixed-array extent has not been instantiated".into(),
            }),
            Type::Aggregate { definition, .. } => {
                let Some(definition) = self
                    .aggregates
                    .and_then(|aggregates| aggregates.get_finalized(*definition))
                else {
                    return Ok(1);
                };
                match definition.key.kind {
                    AggregateKind::Struct => {
                        self.llvm_layout_type_alignment(ty, &self.layout_for(ty)?)
                    },
                    AggregateKind::Enum | AggregateKind::EnumFlags => definition
                        .underlying
                        .ok_or_else(|| CodegenError::UnsupportedType {
                            ty,
                            message: format!(
                                "enum `{}` has no underlying type",
                                definition.key.qualified_name
                            ),
                        })
                        .and_then(|underlying| self.llvm_type_alignment(underlying)),
                    AggregateKind::Union | AggregateKind::Interface => Ok(1),
                }
            },
            Type::ArrayView { .. } | Type::ResizableArray { .. } => {
                self.llvm_layout_type_alignment(ty, &self.layout_for(ty)?)
            },
            other => Err(CodegenError::UnsupportedType {
                ty,
                message: format!("LLVM alignment does not support {other:?}"),
            }),
        }
    }

    fn llvm_layout_value_alignment(
        &self,
        layout_id: jai_semantic_model::LayoutId,
        owner: TypeId,
    ) -> Result<u64, CodegenError> {
        let layout = self
            .state
            .layouts
            .borrow()
            .get(layout_id)
            .cloned()
            .ok_or_else(|| CodegenError::UnsupportedType {
                ty: owner,
                message: format!("layout {} is missing", layout_id.0),
            })?;
        match layout.identity {
            LayoutIdentity::Semantic(ty) => self.llvm_type_alignment(ty),
            LayoutIdentity::Pointer => Ok(self.target.pointer_align()),
            LayoutIdentity::TargetInteger => Ok(self.target.int_size()),
            LayoutIdentity::PhysicalAggregate(_) => self.llvm_layout_type_alignment(owner, &layout),
        }
    }

    /// LLVM otherwise scalarizes a `{float, float}` eightbyte into two SSE
    /// registers. Keep adjacent `f32` fields in one vector so LLVM and the
    /// shared native ABI classifier agree on aggregate register boundaries.
    pub(crate) fn llvm_layout_parts(
        &self,
        ty: TypeId,
        layout: &jai_semantic_model::Layout,
    ) -> Result<Vec<LlvmLayoutPart>, CodegenError> {
        // Void markers retain their source offsets for address projection
        // but contribute no physical fields to struct values or constants.
        let physical_fields = {
            let layouts = self.state.layouts.borrow();
            layout
                .physical_fields()
                .filter(|field| {
                    !layouts
                        .type_of(field.layout)
                        .is_some_and(|ty| self.is_void_type(ty))
                })
                .cloned()
                .collect::<Vec<_>>()
        };
        // Only flat register-sized float aggregates are packed. A 12-byte
        // Vector3, or a padded/mixed aggregate, must retain its scalar layout
        // because a vector field would change its memory stride or alignment.
        let flat_f32 = matches!(layout.size, 8 | 16)
            && usize::try_from(layout.size / 4).ok() == Some(physical_fields.len())
            && {
                let layouts = self.state.layouts.borrow();
                physical_fields.iter().enumerate().all(|(index,field)| field.offset == index as u64 * 4 && layouts.get(field.layout).is_some_and(|child|child.size==4 && matches!(child.identity, LayoutIdentity::Semantic(id) if self.float_bits(id)==Some(32))))
            };
        let mut parts = Vec::new();
        let mut offset = 0u64;
        let mut index = 0usize;
        while index < physical_fields.len() {
            let field = physical_fields[index].clone();
            // #place can rewind into an earlier physical member. LLVM struct
            // elements are sequential; keep one copy of the shared bytes.
            // Member access and ABI transport use the checked byte offsets.
            if field.offset < offset {
                return Ok(vec![LlvmLayoutPart {
                    fields: Vec::new(),
                    offset: 0,
                    size: layout.size,
                    alignment: 1,
                }]);
            }
            if field.offset > offset {
                parts.push(LlvmLayoutPart {
                    fields: Vec::new(),
                    offset,
                    size: field.offset - offset,
                    alignment: 1,
                });
                offset = field.offset;
            }
            let mut fields = vec![field];
            if flat_f32 && let Some(next) = physical_fields.get(index + 1) {
                fields.push(next.clone());
            }
            let field_count = fields.len();
            let size = fields.iter().try_fold(0u64, |total, field| {
                let size = self
                    .state
                    .layouts
                    .borrow()
                    .get(field.layout)
                    .map(|layout| layout.size)
                    .ok_or_else(|| CodegenError::UnsupportedType {
                        ty,
                        message: "layout field is missing".into(),
                    })?;
                total
                    .checked_add(size)
                    .ok_or_else(|| CodegenError::UnsupportedType {
                        ty,
                        message: "layout size overflows".into(),
                    })
            })?;
            let alignment = if fields.len() == 2 {
                // `<2 x float>` has an eight-byte ABI alignment on the supported x64 targets.
                size
            } else {
                self.llvm_layout_value_alignment(fields[0].layout, ty)?
            };
            parts.push(LlvmLayoutPart {
                offset: fields[0].offset,
                fields,
                size,
                alignment,
            });
            offset = offset
                .checked_add(size)
                .ok_or_else(|| CodegenError::UnsupportedType {
                    ty,
                    message: "layout size overflows".into(),
                })?;
            index += field_count;
        }
        if layout.size > offset {
            parts.push(LlvmLayoutPart {
                fields: Vec::new(),
                offset,
                size: layout.size - offset,
                alignment: 1,
            });
        }
        Ok(parts)
    }
}
