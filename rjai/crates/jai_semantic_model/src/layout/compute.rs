//! Per-type shape computation, including physical descriptors for Any, strings,
//! array views and resizable arrays.

use super::store::LayoutPath;
use super::{
    FieldLayout, LayoutError, LayoutFieldOrigin, LayoutFieldRole, LayoutIdentity, LayoutStore,
    PhysicalAggregateKind, Shape, TargetSpec,
};
use crate::{PrimitiveType, Type, TypeGraph, TypeId};

impl LayoutStore {
    fn pointer_layout(&mut self, target: &TargetSpec) -> super::LayoutId {
        self.physical(target, LayoutIdentity::Pointer, || Shape {
            size: target.pointer_size(),
            align: target.pointer_align(),
            fields: Vec::new(),
        })
    }

    fn integer_layout(&mut self, target: &TargetSpec) -> super::LayoutId {
        self.physical(target, LayoutIdentity::TargetInteger, || Shape {
            size: target.int_size(),
            align: target.int_size(),
            fields: Vec::new(),
        })
    }

    /// The `{count, data}` descriptor shared by strings and array views; a
    /// resizable array begins with the same two fields, so any of them reads
    /// as a view of its elements.
    fn data_count_shape(&mut self, target: &TargetSpec, size: u64) -> Shape {
        let pointer_layout = self.pointer_layout(target);
        let int_layout = self.integer_layout(target);
        Shape {
            size,
            align: target.pointer_align(),
            fields: vec![
                FieldLayout {
                    name: "count".into(),
                    origin: LayoutFieldOrigin::CompilerOwned,
                    offset: 0,
                    layout: int_layout,
                    role: LayoutFieldRole::Physical {
                        overlay_group: None,
                    },
                },
                FieldLayout {
                    name: "data".into(),
                    origin: LayoutFieldOrigin::CompilerOwned,
                    offset: descriptor_field_offset(target, "data").expect("descriptor field"),
                    layout: pointer_layout,
                    role: LayoutFieldRole::Physical {
                        overlay_group: None,
                    },
                },
            ],
        }
    }

    fn any_shape(&mut self, target: &TargetSpec) -> Result<Shape, LayoutError> {
        let pointer_size = target.pointer_size();
        let size = pointer_size
            .checked_mul(2)
            .ok_or(LayoutError::Overflow("Any".into()))?;
        let pointer_layout = self.pointer_layout(target);
        // Any stores the same Type_Info witness and payload pointer as Preload's Any_Struct.
        Ok(Shape {
            size,
            align: target.pointer_align(),
            fields: crate::descriptor_records::ANY_STORAGE_FIELDS
                .into_iter()
                .map(|(name, pointer_word_offset)| {
                    Ok(FieldLayout {
                        name: name.into(),
                        origin: LayoutFieldOrigin::CompilerOwned,
                        offset: pointer_size
                            .checked_mul(pointer_word_offset)
                            .ok_or(LayoutError::Overflow("Any field offset".into()))?,
                        layout: pointer_layout,
                        role: LayoutFieldRole::Physical {
                            overlay_group: None,
                        },
                    })
                })
                .collect::<Result<_, LayoutError>>()?,
        })
    }

    pub(super) fn compute(
        &mut self,
        graph: &TypeGraph<'_>,
        ty: TypeId,
        target: &TargetSpec,
        stack: &mut LayoutPath,
    ) -> Result<Shape, LayoutError> {
        #[cfg(test)]
        {
            self.compute_visits += 1;
        }
        let record = graph.type_record(ty).ok_or(LayoutError::MissingType(ty))?;
        let result = match record.as_ref() {
            Type::Primitive(PrimitiveType::String) => {
                Ok(self.data_count_shape(target, target.string_size()))
            },
            Type::Primitive(primitive) => primitive_layout(self, *primitive, target),
            // Only a pointer-only HIR alias can issue this nominal pointer knot.
            Type::RecursiveAlias { .. } | Type::Pointer { .. } => Ok(Shape {
                size: target.pointer_size(),
                align: target.pointer_align(),
                fields: Vec::new(),
            }),
            Type::FixedArray { element, length } => {
                let id = self.resolve(graph, *element, target, stack)?;
                let child = self.get(id).expect("resolved array element");
                checked_shape(
                    child.size.checked_mul(*length),
                    child.align,
                    Vec::new(),
                    "fixed array",
                )
            },
            Type::FixedArraySymbolic { length, .. } => Err(LayoutError::UnsupportedType(format!(
                "symbolic fixed-array extent `{length}` has not been instantiated"
            ))),
            Type::ArrayView { .. } => Ok(self.data_count_shape(target, target.array_view_size())),
            // Jai's growable-array descriptor is a compiler-owned physical
            // contract. Its children never borrow source TypeIds.
            Type::ResizableArray { .. } => {
                let int_layout = self.integer_layout(target);
                let pointer_layout = self.pointer_layout(target);
                let allocator_layout = self.physical(
                    target,
                    LayoutIdentity::PhysicalAggregate(PhysicalAggregateKind::Allocator),
                    || Shape {
                        size: target.pointer_size() * 2,
                        align: target.pointer_align(),
                        fields: ["0", "1"]
                            .into_iter()
                            .enumerate()
                            .map(|(index, name)| FieldLayout {
                                name: name.into(),
                                origin: LayoutFieldOrigin::CompilerOwned,
                                offset: index as u64 * target.pointer_size(),
                                layout: pointer_layout,
                                role: LayoutFieldRole::Physical {
                                    overlay_group: None,
                                },
                            })
                            .collect(),
                    },
                );
                Ok(Shape {
                    size: target.resizable_array_size(),
                    align: target.pointer_align(),
                    fields: vec![
                        FieldLayout {
                            name: "count".into(),
                            origin: LayoutFieldOrigin::CompilerOwned,
                            offset: 0,
                            layout: int_layout,
                            role: LayoutFieldRole::Physical {
                                overlay_group: None,
                            },
                        },
                        FieldLayout {
                            name: "data".into(),
                            origin: LayoutFieldOrigin::CompilerOwned,
                            offset: descriptor_field_offset(target, "data")
                                .expect("descriptor field"),
                            layout: pointer_layout,
                            role: LayoutFieldRole::Physical {
                                overlay_group: None,
                            },
                        },
                        FieldLayout {
                            name: "allocated".into(),
                            origin: LayoutFieldOrigin::CompilerOwned,
                            offset: descriptor_field_offset(target, "allocated")
                                .expect("descriptor field"),
                            layout: int_layout,
                            role: LayoutFieldRole::Physical {
                                overlay_group: None,
                            },
                        },
                        FieldLayout {
                            name: "allocator".into(),
                            origin: LayoutFieldOrigin::CompilerOwned,
                            offset: descriptor_field_offset(target, "allocator")
                                .expect("descriptor field"),
                            layout: allocator_layout,
                            role: LayoutFieldRole::Physical {
                                overlay_group: None,
                            },
                        },
                    ],
                })
            },
            Type::Procedure { .. } => Ok(Shape {
                size: target.pointer_size(),
                align: target.pointer_align(),
                fields: Vec::new(),
            }),
            Type::Distinct { underlying, .. } => {
                self.inherit_shape(graph, *underlying, target, stack)
            },
            Type::Aggregate { arguments, .. }
                if arguments
                    .iter()
                    .any(|arg| matches!(arg, crate::AggregateArgument::TypePack(_))) =>
            {
                Err(LayoutError::UnsupportedType(
                    "symbolic type pack has no instance layout".into(),
                ))
            },
            Type::Aggregate { definition, .. } => {
                self.aggregate_layout(graph, *definition, target, stack)
            },
            Type::Error => Err(LayoutError::ErrorType(ty)),
            Type::UntypedInteger | Type::UntypedFloat => Err(LayoutError::UnsupportedType(
                "unresolved untyped literal".into(),
            )),
            Type::Null => Err(LayoutError::UnsupportedType(
                "null literal has no standalone storage layout".into(),
            )),
            Type::Parameter { name, .. } | Type::Unknown { name, .. } => Err(
                LayoutError::UnsupportedType(format!("unresolved type {name}")),
            ),
            Type::DependentMember(member) => Err(LayoutError::UnsupportedType(format!(
                "unresolved dependent type {}",
                member.spelling()
            ))),
        };
        result.map_err(|error| error.in_type(ty))
    }
}

fn checked_shape(
    size: Option<u64>,
    align: u64,
    fields: Vec<FieldLayout>,
    name: &str,
) -> Result<Shape, LayoutError> {
    size.map_or_else(
        || Err(LayoutError::Overflow(name.into())),
        |size| {
            Ok(Shape {
                size,
                align,
                fields,
            })
        },
    )
}

fn primitive_layout(
    layouts: &mut LayoutStore,
    primitive: PrimitiveType,
    target: &TargetSpec,
) -> Result<Shape, LayoutError> {
    let (size, align) = match primitive {
        PrimitiveType::Void => (0, 1),
        PrimitiveType::Bool => (target.bool_size(), target.bool_size()),
        PrimitiveType::U8 | PrimitiveType::S8 => (1, 1),
        PrimitiveType::U16 | PrimitiveType::S16 => (2, 2),
        PrimitiveType::U32 | PrimitiveType::S32 | PrimitiveType::F32 => (4, 4),
        PrimitiveType::U64 | PrimitiveType::S64 | PrimitiveType::F64 => (8, 8),
        PrimitiveType::U128 | PrimitiveType::S128 => (16, target.i128_align()),
        PrimitiveType::String => (target.string_size(), target.pointer_align()),
        PrimitiveType::Type | PrimitiveType::Code | PrimitiveType::CodeNode => {
            (target.semantic_handle_size(), target.pointer_align())
        },
        PrimitiveType::Any => return layouts.any_shape(target),
    };
    Ok(Shape {
        size,
        align,
        fields: Vec::new(),
    })
}

/// The fields of a string, array view or resizable array, in storage order,
/// which is also the order a positional `T.{...}` literal fills them. Every
/// one starts `{count, data}`, so any of them reads as a view of its
/// elements; a resizable array continues with `allocated` and its
/// `allocator`.
pub const DESCRIPTOR_FIELDS: [&str; 4] = ["count", "data", "allocated", "allocator"];

/// Where a descriptor keeps the field `name` of [`DESCRIPTOR_FIELDS`].
pub fn descriptor_field_offset(target: &TargetSpec, name: &str) -> Option<u64> {
    Some(match name {
        "count" => 0,
        "data" => target.int_size(),
        "allocated" => target.int_size() + target.pointer_size(),
        "allocator" => 2 * target.int_size() + target.pointer_size(),
        _ => return None,
    })
}
