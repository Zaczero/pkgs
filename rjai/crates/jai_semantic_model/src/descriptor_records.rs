//! Public record views of builtin descriptors, without changing their semantic identity.

use std::sync::Arc;

use crate::type_graph::TypeGraph;
use crate::{
    AggregateDef, AggregateId, AggregateKind, AggregateMemberId, AggregateStore, ConstId,
    LayoutError, LayoutStore, PrimitiveType, SemanticImageRecords, TargetSpec, Type, TypeId,
    TypeInterner,
};

pub(crate) const ANY_STORAGE_FIELDS: [(&str, u64); 2] = [("type", 0), ("value_pointer", 1)];

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DescriptorFieldIdentity {
    Count,
    Data,
    Allocated,
    Allocator,
    Member(AggregateMemberId),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DescriptorRecordField {
    pub identity: DescriptorFieldIdentity,
    pub name: String,
    pub ty: Type,
    pub default: Option<ConstId>,
    pub offset: u64,
}

#[derive(Clone, Copy)]
pub enum DescriptorFieldKey<'a> {
    Name(&'a str),
    Position(usize),
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DescriptorRecordError {
    #[error("Preload's canonical {0} declaration is unavailable")]
    MissingHeader(&'static str),
    #[error("Preload's canonical {0} declaration is not finalized")]
    PendingHeader(&'static str),
    #[error("descriptor member `{0}` has no completed type")]
    PendingMember(String),
    #[error("descriptor field type {0:?} is unavailable")]
    MissingType(TypeId),
    #[error("{0}")]
    InvalidField(String),
    #[error("Preload's Any_Struct layout disagrees with the builtin Any ABI")]
    InvalidAnyLayout,
    #[error("descriptor layout is invalid: {0:?}")]
    Layout(LayoutError),
}

#[derive(Clone)]
enum DescriptorShape {
    String,
    View(TypeId),
    Resizable(TypeId),
    Any(TypeId, Arc<AggregateDef>),
}

#[derive(Clone)]
pub struct DescriptorRecordView {
    pub semantic_type: TypeId,
    shape: DescriptorShape,
}

/// The pseudo-member type of a fixed array, whose descriptor is not stored.
/// Symbolic extents still have these member types; selecting `count`'s value
/// requires the extent's own completed product.
pub fn fixed_array_descriptor_member_type(array: &Type, name: &str) -> Option<Type> {
    let (Type::FixedArray { element, .. } | Type::FixedArraySymbolic { element, .. }) = array
    else {
        return None;
    };
    match name {
        "count" => Some(Type::Primitive(PrimitiveType::S64)),
        "data" => Some(Type::Pointer {
            pointee: *element,
            typed: true,
        }),
        _ => None,
    }
}

/// A canonical ABI key is admitted at the trusted source boundary. Ordinary
/// name lookup, including an equal-spelled user declaration, cannot supply it.
pub fn any_representation_type(
    types: &TypeInterner,
    aggregates: &AggregateStore,
) -> Result<TypeId, DescriptorRecordError> {
    any_representation_type_graph(&TypeGraph::Stores { types, aggregates })
}

pub fn any_representation_type_records(
    records: &crate::SemanticRecords<'_>,
) -> Result<TypeId, DescriptorRecordError> {
    any_representation_type_graph(&TypeGraph::Records(records))
}

pub fn any_representation_type_image_records(
    records: &SemanticImageRecords<'_>,
) -> Result<TypeId, DescriptorRecordError> {
    any_representation_type_graph(&TypeGraph::Image(records))
}

pub fn any_representation_type_image(
    records: &crate::SemanticImageRecords<'_>,
) -> Result<TypeId, DescriptorRecordError> {
    any_representation_type_graph(&TypeGraph::Image(records))
}

fn any_representation_type_graph(graph: &TypeGraph<'_>) -> Result<TypeId, DescriptorRecordError> {
    let definition = graph
        .find_canonical_aggregate(AggregateKind::Struct, "Any_Struct")
        .ok_or(DescriptorRecordError::MissingHeader("Any_Struct"))?;
    graph
        .finalized_aggregate_record(definition)
        .filter(|definition| definition.source_complete)
        .ok_or(DescriptorRecordError::PendingHeader("Any_Struct"))?;
    graph
        .find_type(&Type::Aggregate {
            definition,
            arguments: Vec::new(),
        })
        .ok_or(DescriptorRecordError::MissingHeader("Any_Struct"))
}

pub fn descriptor_record_view(
    types: &TypeInterner,
    aggregates: &AggregateStore,
    ty: TypeId,
) -> Result<Option<DescriptorRecordView>, DescriptorRecordError> {
    descriptor_record_view_graph(&TypeGraph::Stores { types, aggregates }, ty)
}

pub fn descriptor_record_view_records(
    records: &crate::SemanticRecords<'_>,
    ty: TypeId,
) -> Result<Option<DescriptorRecordView>, DescriptorRecordError> {
    descriptor_record_view_graph(&TypeGraph::Records(records), ty)
}

pub fn descriptor_record_view_image(
    records: &crate::SemanticImageRecords<'_>,
    ty: TypeId,
) -> Result<Option<DescriptorRecordView>, DescriptorRecordError> {
    descriptor_record_view_graph(&TypeGraph::Image(records), ty)
}

pub(crate) fn descriptor_record_view_graph(
    graph: &TypeGraph<'_>,
    ty: TypeId,
) -> Result<Option<DescriptorRecordView>, DescriptorRecordError> {
    let record = graph
        .type_record(ty)
        .ok_or(DescriptorRecordError::MissingType(ty))?;
    let shape = match record.as_ref() {
        Type::Primitive(PrimitiveType::String) => DescriptorShape::String,
        Type::ArrayView { element } => DescriptorShape::View(*element),
        Type::ResizableArray { element } => DescriptorShape::Resizable(*element),
        Type::Primitive(PrimitiveType::Any) => {
            let representation = any_representation_type_graph(graph)?;
            let record = graph
                .type_record(representation)
                .ok_or(DescriptorRecordError::MissingType(representation))?;
            let Type::Aggregate { definition, .. } = record.as_ref() else {
                unreachable!("the representation was resolved as an aggregate")
            };
            DescriptorShape::Any(
                representation,
                graph
                    .finalized_aggregate_record(*definition)
                    .ok_or(DescriptorRecordError::PendingHeader("Any_Struct"))?,
            )
        },
        _ => return Ok(None),
    };
    Ok(Some(DescriptorRecordView {
        semantic_type: ty,
        shape,
    }))
}

impl DescriptorRecordView {
    /// Select `Any` from the exact representation admitted to this reader.
    pub fn from_any_grant(
        records: &crate::SemanticRecords<'_>,
        ty: TypeId,
        grant: &crate::ExecutionRepresentationGrant,
    ) -> Result<Self, DescriptorRecordError> {
        let representation = grant.representation_type();
        if grant.kind() != crate::ExecutionRecordKind::Primitive(PrimitiveType::Any)
            || records.type_record(ty).as_deref() != Some(&Type::Primitive(PrimitiveType::Any))
        {
            return Err(DescriptorRecordError::InvalidAnyLayout);
        }
        let id = grant.publication().aggregate_id();
        if !matches!(records.type_record(representation).as_deref(), Some(Type::Aggregate { definition, arguments }) if *definition == id && arguments.is_empty())
        {
            return Err(DescriptorRecordError::InvalidAnyLayout);
        }
        let def = records
            .finalized_aggregate_record(id)
            .filter(|def| {
                def.source_complete
                    && def.template.is_none()
                    && grant.publication().retains_committed_record(def)
            })
            .ok_or(DescriptorRecordError::PendingHeader("Any_Struct"))?;
        Ok(Self {
            semantic_type: ty,
            shape: DescriptorShape::Any(representation, def),
        })
    }

    pub fn representation(&self) -> Option<AggregateId> {
        match &self.shape {
            DescriptorShape::Any(_, definition) => Some(definition.id),
            _ => None,
        }
    }

    pub fn fields(
        &self,
        types: &TypeInterner,
        aggregates: &AggregateStore,
        layouts: &mut LayoutStore,
        target: &TargetSpec,
    ) -> Result<Vec<DescriptorRecordField>, DescriptorRecordError> {
        self.fields_graph(&TypeGraph::Stores { types, aggregates }, layouts, target)
    }

    pub fn fields_records(
        &self,
        records: &crate::SemanticRecords<'_>,
        layouts: &mut LayoutStore,
        target: &TargetSpec,
    ) -> Result<Vec<DescriptorRecordField>, DescriptorRecordError> {
        self.fields_graph(&TypeGraph::Records(records), layouts, target)
    }

    pub fn fields_image(
        &self,
        records: &crate::SemanticImageRecords<'_>,
        layouts: &mut LayoutStore,
        target: &TargetSpec,
    ) -> Result<Vec<DescriptorRecordField>, DescriptorRecordError> {
        self.fields_graph(&TypeGraph::Image(records), layouts, target)
    }

    pub(crate) fn fields_graph(
        &self,
        graph: &TypeGraph<'_>,
        layouts: &mut LayoutStore,
        target: &TargetSpec,
    ) -> Result<Vec<DescriptorRecordField>, DescriptorRecordError> {
        if let DescriptorShape::Any(representation, definition) = &self.shape {
            let fields = definition
                .field_records()
                .map_err(|error| DescriptorRecordError::PendingMember(error.to_string()))?;
            if let Some(member) = fields.iter().find(|member| member.ty().is_none()) {
                return Err(DescriptorRecordError::PendingMember(
                    member.name().to_owned(),
                ));
            }
            let record_layout = layouts
                .layout_of_graph(graph, *representation, target)
                .map_err(DescriptorRecordError::Layout)?;
            let builtin_layout = layouts
                .layout_of_graph(graph, self.semantic_type, target)
                .map_err(DescriptorRecordError::Layout)?;
            let record = layouts.get(record_layout).expect("published record layout");
            let builtin = layouts
                .get(builtin_layout)
                .expect("published builtin layout");
            let fields_agree = record.fields.len() == builtin.fields.len()
                && record
                    .fields
                    .iter()
                    .zip(&builtin.fields)
                    .all(|(declared, physical)| {
                        declared.name == physical.name
                            && declared.offset == physical.offset
                            && matches!(
                                (
                                    layouts.get(declared.layout),
                                    layouts.get(physical.layout)
                                ),
                                (Some(declared), Some(physical))
                                    if declared.size == physical.size
                                        && declared.align == physical.align
                            )
                    });
            if record.size != builtin.size || record.align != builtin.align || !fields_agree {
                return Err(DescriptorRecordError::InvalidAnyLayout);
            }
            return fields
                .iter()
                .map(|member| {
                    let ty = member.ty().ok_or_else(|| {
                        DescriptorRecordError::PendingMember(member.name().to_owned())
                    })?;
                    let ty = graph
                        .type_record(ty)
                        .map(|ty| (*ty).clone())
                        .ok_or(DescriptorRecordError::MissingType(ty))?;
                    let offset = record
                        .fields
                        .iter()
                        .find(|field| field.name == member.name())
                        .ok_or(DescriptorRecordError::InvalidAnyLayout)?
                        .offset;
                    Ok(DescriptorRecordField {
                        identity: DescriptorFieldIdentity::Member(member.identity()),
                        name: member.name().to_owned(),
                        ty,
                        default: member.default_value(),
                        offset,
                    })
                })
                .collect();
        }
        self.builtin_fields()
            .iter()
            .map(|&(identity, name)| self.builtin_field(graph, target, identity, name))
            .collect()
    }

    /// Select by name. String and array descriptors read only the requested
    /// field’s representation inputs; `Any` still validates its full ABI.
    pub fn field_named_records(
        &self,
        records: &crate::SemanticRecords<'_>,
        layouts: &mut LayoutStore,
        target: &TargetSpec,
        name: &str,
    ) -> Result<Option<DescriptorRecordField>, DescriptorRecordError> {
        self.select_field(
            &TypeGraph::Records(records),
            layouts,
            target,
            |_, candidate| candidate == name,
        )
    }

    /// Select by identity with the same ABI validation as named selection.
    pub fn field_records(
        &self,
        records: &crate::SemanticRecords<'_>,
        layouts: &mut LayoutStore,
        target: &TargetSpec,
        field: DescriptorFieldIdentity,
    ) -> Result<Option<DescriptorRecordField>, DescriptorRecordError> {
        self.select_field(
            &TypeGraph::Records(records),
            layouts,
            target,
            |identity, _| identity == field,
        )
    }

    /// Select by identity from frozen records with the same ABI validation.
    pub fn field_image(
        &self,
        records: &crate::SemanticImageRecords<'_>,
        layouts: &mut LayoutStore,
        target: &TargetSpec,
        field: DescriptorFieldIdentity,
    ) -> Result<Option<DescriptorRecordField>, DescriptorRecordError> {
        self.select_field(
            &TypeGraph::Image(records),
            layouts,
            target,
            |identity, _| identity == field,
        )
    }

    fn select_field(
        &self,
        graph: &TypeGraph<'_>,
        layouts: &mut LayoutStore,
        target: &TargetSpec,
        matches: impl Fn(DescriptorFieldIdentity, &str) -> bool,
    ) -> Result<Option<DescriptorRecordField>, DescriptorRecordError> {
        if matches!(self.shape, DescriptorShape::Any(..)) {
            return Ok(self
                .fields_graph(graph, layouts, target)?
                .into_iter()
                .find(|field| matches(field.identity, &field.name)));
        }
        self.builtin_fields()
            .iter()
            .find(|&&(identity, name)| matches(identity, name))
            .map(|&(identity, name)| self.builtin_field(graph, target, identity, name))
            .transpose()
    }

    fn builtin_fields(&self) -> &'static [(DescriptorFieldIdentity, &'static str)] {
        use DescriptorFieldIdentity::*;
        const FIELDS: &[(DescriptorFieldIdentity, &str)] = &[
            (Count, "count"),
            (Data, "data"),
            (Allocated, "allocated"),
            (Allocator, "allocator"),
        ];
        if matches!(self.shape, DescriptorShape::Resizable(_)) {
            FIELDS
        } else {
            &FIELDS[..2]
        }
    }

    fn builtin_field(
        &self,
        graph: &TypeGraph<'_>,
        target: &TargetSpec,
        identity: DescriptorFieldIdentity,
        name: &str,
    ) -> Result<DescriptorRecordField, DescriptorRecordError> {
        let ty = match identity {
            DescriptorFieldIdentity::Count | DescriptorFieldIdentity::Allocated => {
                Type::Primitive(PrimitiveType::S64)
            },
            DescriptorFieldIdentity::Data => {
                let pointee = match &self.shape {
                    DescriptorShape::String => graph
                        .find_type(&Type::Primitive(PrimitiveType::U8))
                        .ok_or(DescriptorRecordError::MissingHeader("u8"))?,
                    DescriptorShape::View(element) | DescriptorShape::Resizable(element) => {
                        *element
                    },
                    DescriptorShape::Any(..) => unreachable!(),
                };
                Type::Pointer {
                    pointee,
                    typed: graph.find_type(&Type::Primitive(PrimitiveType::Void)) != Some(pointee),
                }
            },
            DescriptorFieldIdentity::Allocator => {
                let allocator = graph
                    .find_canonical_aggregate(AggregateKind::Struct, "Allocator")
                    .ok_or(DescriptorRecordError::MissingHeader("Allocator"))?;
                graph
                    .finalized_aggregate_record(allocator)
                    .ok_or(DescriptorRecordError::PendingHeader("Allocator"))?;
                Type::Aggregate {
                    definition: allocator,
                    arguments: Vec::new(),
                }
            },
            DescriptorFieldIdentity::Member(_) => unreachable!(),
        };
        Ok(DescriptorRecordField {
            identity,
            name: name.into(),
            ty,
            default: None,
            offset: crate::descriptor_field_offset(target, name).expect("builtin descriptor field"),
        })
    }

    pub fn resolve_constant_fields(
        &self,
        fields: &[(Option<String>, ConstId)],
        types: &TypeInterner,
        aggregates: &AggregateStore,
        layouts: &mut LayoutStore,
        target: &TargetSpec,
    ) -> Result<Vec<(DescriptorRecordField, ConstId)>, DescriptorRecordError> {
        self.resolve_constant_fields_graph(
            fields,
            &TypeGraph::Stores { types, aggregates },
            layouts,
            target,
        )
    }

    pub fn resolve_constant_fields_records(
        &self,
        fields: &[(Option<String>, ConstId)],
        records: &crate::SemanticRecords<'_>,
        layouts: &mut LayoutStore,
        target: &TargetSpec,
    ) -> Result<Vec<(DescriptorRecordField, ConstId)>, DescriptorRecordError> {
        self.resolve_constant_fields_graph(fields, &TypeGraph::Records(records), layouts, target)
    }

    fn resolve_constant_fields_graph(
        &self,
        fields: &[(Option<String>, ConstId)],
        graph: &TypeGraph<'_>,
        layouts: &mut LayoutStore,
        target: &TargetSpec,
    ) -> Result<Vec<(DescriptorRecordField, ConstId)>, DescriptorRecordError> {
        let mut positional = 0;
        self.resolve_field_values_graph(
            fields.iter().map(|(name, value)| {
                let key = match name {
                    Some(name) => DescriptorFieldKey::Name(name),
                    None => {
                        let key = DescriptorFieldKey::Position(positional);
                        positional += 1;
                        key
                    },
                };
                (key, *value)
            }),
            graph,
            layouts,
            target,
        )
    }

    pub fn resolve_field_values<'k, V>(
        &self,
        fields: impl IntoIterator<Item = (DescriptorFieldKey<'k>, V)>,
        types: &TypeInterner,
        aggregates: &AggregateStore,
        layouts: &mut LayoutStore,
        target: &TargetSpec,
    ) -> Result<Vec<(DescriptorRecordField, V)>, DescriptorRecordError> {
        self.resolve_field_values_graph(
            fields,
            &TypeGraph::Stores { types, aggregates },
            layouts,
            target,
        )
    }

    fn resolve_field_values_graph<'k, V>(
        &self,
        fields: impl IntoIterator<Item = (DescriptorFieldKey<'k>, V)>,
        graph: &TypeGraph<'_>,
        layouts: &mut LayoutStore,
        target: &TargetSpec,
    ) -> Result<Vec<(DescriptorRecordField, V)>, DescriptorRecordError> {
        let members = self.fields_graph(graph, layouts, target)?;
        let mut used = std::collections::BTreeSet::new();
        let mut resolved = Vec::new();
        for (key, value) in fields {
            let field = match key {
                DescriptorFieldKey::Name(name) => members
                    .iter()
                    .find(|field| field.name == *name)
                    .ok_or_else(|| {
                        DescriptorRecordError::InvalidField(format!(
                            "descriptor has no member `{name}`"
                        ))
                    })?,
                DescriptorFieldKey::Position(position) => {
                    members.get(position).ok_or_else(|| {
                        DescriptorRecordError::InvalidField(
                            "too many positional descriptor fields".into(),
                        )
                    })?
                },
            };
            if !used.insert(&field.name) {
                return Err(DescriptorRecordError::InvalidField(format!(
                    "descriptor field `{}` is initialized more than once",
                    field.name
                )));
            }
            resolved.push((field.clone(), value));
        }
        Ok(resolved)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AggregateKey, MemberProductBuilder};

    fn header(types: &mut TypeInterner, aggregates: &mut AggregateStore, fingerprint: u64) {
        let definition = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Any_Struct".into(),
            source_fingerprint: fingerprint,
        });
        let type_info = aggregates.declare(AggregateKey {
            kind: AggregateKind::Struct,
            qualified_name: "Type_Info".into(),
            source_fingerprint: 0,
        });
        let type_info = types.intern(Type::Aggregate {
            definition: type_info,
            arguments: Vec::new(),
        });
        let type_pointer = types.intern(Type::Pointer {
            pointee: type_info,
            typed: true,
        });
        let void_pointer = types.intern(Type::Pointer {
            pointee: types.find(&Type::Primitive(PrimitiveType::Void)).unwrap(),
            typed: false,
        });
        types.intern(Type::Aggregate {
            definition,
            arguments: Vec::new(),
        });
        let record = aggregates.get_mut(definition).unwrap();
        let fields = crate::compiler_owned_field_records(record, [
            (
                ANY_STORAGE_FIELDS[0].0.into(),
                crate::default_field(type_pointer),
                Vec::new(),
            ),
            (
                ANY_STORAGE_FIELDS[1].0.into(),
                crate::default_field(void_pointer),
                Vec::new(),
            ),
        ]);
        record.set_template_fields(fields);
        crate::complete_empty_member_products(record);
        record.source_complete = true;
    }

    #[test]
    fn any_view_preserves_builtin_identity_and_canonical_field_order() {
        let mut types = TypeInterner::new();
        let mut aggregates = AggregateStore::new();
        header(&mut types, &mut aggregates, 0);
        let any = types.find(&Type::Primitive(PrimitiveType::Any)).unwrap();
        let view = descriptor_record_view(&types, &aggregates, any)
            .unwrap()
            .unwrap();
        assert_eq!(view.semantic_type, any);
        let fields = view
            .fields(
                &types,
                &aggregates,
                &mut LayoutStore::new(),
                &TargetSpec::linux_x86_64(),
            )
            .unwrap();
        assert_eq!(fields[0].name, "type");
        assert_eq!(fields[0].offset, 0);
        assert_eq!(fields[1].name, "value_pointer");
        assert_eq!(fields[1].offset, 8);
    }

    #[test]
    fn resizable_field_projection_does_not_read_allocator_for_scalar_fields() {
        let mut types = TypeInterner::new();
        let aggregates = AggregateStore::new();
        let element = types.intern(Type::Primitive(PrimitiveType::S64));
        let ty = types.intern(Type::ResizableArray { element });
        let view = descriptor_record_view(&types, &aggregates, ty)
            .unwrap()
            .unwrap();
        let graph = TypeGraph::Stores {
            types: &types,
            aggregates: &aggregates,
        };
        let target = TargetSpec::linux_x86_64();
        let mut layouts = LayoutStore::new();
        for (identity, name) in [
            (DescriptorFieldIdentity::Count, "count"),
            (DescriptorFieldIdentity::Data, "data"),
            (DescriptorFieldIdentity::Allocated, "allocated"),
        ] {
            let field = view
                .select_field(&graph, &mut layouts, &target, |_, candidate| {
                    candidate == name
                })
                .unwrap()
                .unwrap();
            assert_eq!(field.identity, identity);
            let expected = if identity == DescriptorFieldIdentity::Data {
                Type::Pointer {
                    pointee: element,
                    typed: true,
                }
            } else {
                Type::Primitive(PrimitiveType::S64)
            };
            assert_eq!(field.ty, expected);
            assert_eq!(
                Some(field.offset),
                crate::descriptor_field_offset(&target, name)
            );
        }
        assert_eq!(
            view.select_field(&graph, &mut layouts, &target, |_, name| name == "allocator"),
            Err(DescriptorRecordError::MissingHeader("Allocator"))
        );
        assert_eq!(
            view.fields_graph(&graph, &mut layouts, &target),
            Err(DescriptorRecordError::MissingHeader("Allocator"))
        );
    }

    #[test]
    fn any_view_rejects_user_spelling_and_unfinished_header() {
        let mut types = TypeInterner::new();
        let mut aggregates = AggregateStore::new();
        header(&mut types, &mut aggregates, 19);
        assert_eq!(
            any_representation_type(&types, &aggregates),
            Err(DescriptorRecordError::MissingHeader("Any_Struct"))
        );
        header(&mut types, &mut aggregates, 0);
        let definition = aggregates
            .find_canonical(AggregateKind::Struct, "Any_Struct")
            .unwrap();
        let mut unfinished = aggregates.get(definition).unwrap().as_ref().clone();
        unfinished.source_complete = false;
        aggregates.restore(definition, std::sync::Arc::new(unfinished));
        assert_eq!(
            any_representation_type(&types, &aggregates),
            Err(DescriptorRecordError::PendingHeader("Any_Struct"))
        );
    }

    #[test]
    fn any_view_rejects_a_source_record_that_disagrees_with_its_storage_layout() {
        let mut types = TypeInterner::new();
        let mut aggregates = AggregateStore::new();
        header(&mut types, &mut aggregates, 0);
        let definition = aggregates
            .find_canonical(AggregateKind::Struct, "Any_Struct")
            .unwrap();
        let mut altered = aggregates.get(definition).unwrap().as_ref().clone();
        let mut fields = altered.template_fields().unwrap().members().to_vec();
        fields[0].name = "witness".into();
        let mut product = MemberProductBuilder::new();
        for field in fields {
            product.push(field).unwrap();
        }
        altered.set_template_fields(product.finish());
        aggregates.restore(definition, std::sync::Arc::new(altered));
        let any = types.find(&Type::Primitive(PrimitiveType::Any)).unwrap();
        let view = descriptor_record_view(&types, &aggregates, any)
            .unwrap()
            .unwrap();

        assert_eq!(
            view.fields(
                &types,
                &aggregates,
                &mut LayoutStore::new(),
                &TargetSpec::linux_x86_64(),
            ),
            Err(DescriptorRecordError::InvalidAnyLayout)
        );
    }
}
