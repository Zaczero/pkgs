use std::collections::BTreeMap;

use jai_semantic_model::{ConstId, ConstantValue, SemanticRecords, Type, TypeId};
use num_traits::ToPrimitive;

use super::{
    CtfeTypeInfoImport, DataImageBuilder, DataImageError, DataImageRelocation,
    InlineArrayAllocation, RootValue, constant_source_path,
};
use crate::{ConstantProvider, Value};

impl DataImageBuilder<'_> {
    fn retain_ctfe_type_info(
        &mut self,
        store: &dyn jai_semantic_model::TypeInfoRead,
        id: jai_semantic_model::TypeInfoId,
        path: &str,
    ) -> Result<(), DataImageError> {
        if let Some(imports) = &mut self.ctfe_type_infos {
            let invalid = || DataImageError::InvalidValue {
                path: path.into(),
                message: "CTFE descriptor import lacks its owner or target".into(),
            };
            let owner = store.metadata_owner().ok_or_else(invalid)?;
            let source = store
                .get(id)
                .filter(|info| info.source.target == self.target)
                .ok_or_else(invalid)?
                .source;
            let issuer = store.identity();
            match imports.entry(id.image_symbol()) {
                std::collections::btree_map::Entry::Vacant(slot) => {
                    slot.insert(CtfeTypeInfoImport {
                        owner,
                        id,
                        source,
                        issuer,
                    });
                },
                std::collections::btree_map::Entry::Occupied(slot) => {
                    let previous = slot.get();
                    if previous.owner != owner
                        || previous.source != source
                        || !std::sync::Arc::ptr_eq(&previous.issuer, &issuer)
                    {
                        return Err(invalid());
                    }
                },
            }
        }
        Ok(())
    }

    pub(super) fn prepare_constant_source(
        &mut self,
        ty: TypeId,
        id: ConstId,
        records: &SemanticRecords<'_>,
        context: Option<&crate::ConstantExecutionContext<'_>>,
        namespace: &str,
        source_root: &str,
    ) -> Result<Value, DataImageError> {
        let path = constant_source_path(namespace, ty, id);
        let missing = || DataImageError::MissingValue { path: path.clone() };
        let constant = records.constant_record(id).ok_or_else(missing)?;
        let legacy = || {
            match context {
                Some(context) => records.constant_with_execution_context(id, context),
                None => records.constant(id),
            }
            .ok_or_else(missing)
        };
        match constant.as_ref() {
            ConstantValue::Type(described) => {
                let selected = context
                    .and_then(|context| context.type_infos.type_info_store(context.execution_owner))
                    .and_then(|store| Some((store.record_of(*described, &self.target)?, store)))
                    .ok_or_else(|| DataImageError::InvalidValue {
                        path: path.clone(),
                        message: "type constant has no owner-bound Type_Info record".into(),
                    })?;
                let (type_info, store) = selected;
                self.retain_ctfe_type_info(&*store, type_info, &path)?;
                Ok(Value::DataPointer {
                    target: type_info.image_symbol(),
                    addend: jai_semantic_model::ByteAddend::zero(),
                })
            },
            ConstantValue::TypeInfo { owner, id }
                if self.ctfe_type_infos.is_some() && !id.is_published_image() =>
            {
                let store = context
                    .and_then(|context| context.type_infos.type_info_store(*owner))
                    .ok_or_else(missing)?;
                self.retain_ctfe_type_info(&*store, *id, &path)?;
                legacy()
            },
            ConstantValue::ArrayDescriptor {
                data,
                count,
                capacity,
                ..
            } => {
                let data_value = records.constant_record(*data).ok_or_else(missing)?;
                let (data_ty, tail) = match data_value.as_ref() {
                    ConstantValue::Aggregate { ty, .. } | ConstantValue::Storage { ty, .. } => {
                        (*ty, None)
                    },
                    ConstantValue::ArrayStorage {
                        ty, trailing_bytes, ..
                    } => (*ty, Some(trailing_bytes.clone())),
                    _ => return legacy(),
                };
                let mut data_type = records.type_record(data_ty).ok_or_else(missing)?;
                while let Type::Distinct { underlying, .. } = data_type.as_ref() {
                    data_type = records.type_record(*underlying).ok_or_else(missing)?;
                }
                let Type::FixedArray { element, length } = data_type.as_ref() else {
                    return Err(DataImageError::InvalidValue {
                        path,
                        message: "array descriptor backing has no fixed-array layout".into(),
                    });
                };
                let mut values = BTreeMap::new();
                if let ConstantValue::Storage { storage, .. } = data_value.as_ref() {
                    let layout = self.layout_of(*element)?;
                    let stride = self.layout(layout)?.size;
                    let mut indices = std::collections::BTreeSet::new();
                    for piece in storage.pieces() {
                        let Some(first) = piece.destination().checked_div(stride) else {
                            continue;
                        };
                        let last = piece
                            .destination()
                            .checked_add(piece.size())
                            .and_then(|end| end.checked_sub(1))
                            .and_then(|end| end.checked_div(stride))
                            .ok_or_else(|| DataImageError::Overflow { path: path.clone() })?;
                        indices.extend(first..=last);
                    }
                    for index in indices {
                        if index >= *length {
                            return Err(DataImageError::Overflow { path: path.clone() });
                        }
                        let value = ConstantValue::Storage {
                            ty: *element,
                            storage: storage.project(index * stride, stride).map_err(|error| {
                                DataImageError::InvalidValue {
                                    path: path.clone(),
                                    message: error.to_string(),
                                }
                            })?,
                        };
                        values.insert(
                            index,
                            self.prepare_constant_root(
                                *element,
                                &value,
                                records,
                                context,
                                namespace,
                                source_root,
                            )?,
                        );
                    }
                } else {
                    let fields = match data_value.as_ref() {
                        ConstantValue::Aggregate { fields, .. }
                        | ConstantValue::ArrayStorage { fields, .. } => fields,
                        _ => unreachable!(),
                    };
                    let fields = jai_semantic_model::resolve_array_constant_fields(
                        fields,
                        Some(*length),
                        "constant",
                    )
                    .map_err(|error| DataImageError::InvalidValue {
                        path: path.clone(),
                        message: error.to_string(),
                    })?;
                    for (index, child) in fields {
                        let value = records.constant_record(child).ok_or_else(missing)?;
                        let value = if matches!(
                            value.as_ref(),
                            ConstantValue::Aggregate { .. } | ConstantValue::Storage { .. }
                        ) {
                            self.prepare_constant_root(
                                *element,
                                value.as_ref(),
                                records,
                                context,
                                namespace,
                                source_root,
                            )?
                        } else {
                            super::RootValue::Value(self.prepare_constant_source(
                                *element,
                                child,
                                records,
                                context,
                                namespace,
                                source_root,
                            )?)
                        };
                        values.insert(index, value);
                    }
                }
                let count_value = count
                    .to_u64()
                    .ok_or_else(|| DataImageError::Overflow { path: path.clone() })?;
                let capacity_value = capacity
                    .as_ref()
                    .map(|capacity| {
                        capacity
                            .to_u64()
                            .ok_or_else(|| DataImageError::Overflow { path: path.clone() })
                    })
                    .transpose()?
                    .unwrap_or(0);
                let symbol = format!("{}.__data", constant_source_path(namespace, data_ty, *data));
                let allocation = InlineArrayAllocation {
                    element: *element,
                    length: (*length).max(count_value).max(capacity_value).max(1),
                    count: *length,
                    values,
                    backing_tail: tail,
                };
                if let Some(existing) = self.inline_arrays.get_mut(&symbol) {
                    existing.length = existing.length.max(allocation.length);
                } else {
                    self.inline_arrays.insert(symbol.clone(), allocation);
                }
                Ok(Value::ArrayDescriptor {
                    ty,
                    data: Box::new(Value::DataPointer {
                        target: symbol,
                        addend: jai_semantic_model::ByteAddend::from_bytes(0.into()),
                    }),
                    count: count.clone(),
                    capacity: capacity.clone(),
                    allocator: None,
                    backing_tail: None,
                })
            },
            ConstantValue::Any { witness, payload } => {
                let type_info = context
                    .and_then(|context| context.type_infos.type_info_store(context.execution_owner))
                    .and_then(|store| store.find_source_type(*witness))
                    .ok_or_else(|| DataImageError::InvalidValue {
                        path: path.clone(),
                        message: "erased constant has no reflection metadata".into(),
                    })?;
                let payload_symbol = format!("{path}.__payload");
                if !self.roots.contains_key(&payload_symbol) {
                    let payload_value = records.constant_record(*payload).ok_or_else(missing)?;
                    let root = if matches!(
                        payload_value.as_ref(),
                        ConstantValue::Aggregate { .. } | ConstantValue::Storage { .. }
                    ) {
                        self.prepare_constant_root(
                            *witness,
                            payload_value.as_ref(),
                            records,
                            context,
                            namespace,
                            source_root,
                        )?
                    } else {
                        super::RootValue::Value(self.prepare_constant_source(
                            *witness,
                            *payload,
                            records,
                            context,
                            namespace,
                            source_root,
                        )?)
                    };
                    let _ = self
                        .roots
                        .insert_backing(payload_symbol.clone(), (*witness, root));
                }
                Ok(Value::Aggregate(crate::AggregateValue {
                    ty,
                    fields: BTreeMap::from([
                        (
                            crate::AggregateKey::Member("type".into()),
                            Value::DataPointer {
                                target: type_info.image_symbol(),
                                addend: jai_semantic_model::ByteAddend::from_bytes(0.into()),
                            },
                        ),
                        (
                            crate::AggregateKey::Member("value_pointer".into()),
                            Value::DataPointer {
                                target: payload_symbol,
                                addend: jai_semantic_model::ByteAddend::from_bytes(0.into()),
                            },
                        ),
                    ]),
                }))
            },
            _ => legacy(),
        }
    }

    pub(super) fn encode_root(
        &mut self,
        bytes: &mut [u8],
        offset: u64,
        ty: TypeId,
        value: &RootValue,
        path: &str,
        relocations: &mut Vec<DataImageRelocation>,
        inline_arrays: &BTreeMap<String, InlineArrayAllocation>,
        namespace: &str,
        occurrences: &[crate::machine::ConstantCallableOccurrence],
        certificates: &mut Vec<(usize, jai_jir::CertifiedDataReference)>,
    ) -> Result<(), DataImageError> {
        let RootValue::Constant {
            storage,
            sources,
            source_root,
        } = value
        else {
            let RootValue::Value(value) = value else {
                unreachable!()
            };
            return self.encode_value(bytes, offset, ty, value, path, relocations, inline_arrays);
        };
        let layout = self.layout_of(ty)?;
        let extent = self.layout(layout)?.size;
        let mut encoded = BTreeMap::new();
        for piece in storage.pieces() {
            let key = (piece.source_type(), piece.source());
            if let std::collections::btree_map::Entry::Vacant(entry) = encoded.entry(key) {
                let layout = self.layout_of(piece.source_type())?;
                let size = self.layout(layout)?.size;
                let mut bytes = vec![0; size as usize];
                let mut relocations = Vec::new();
                self.encode_value(
                    &mut bytes,
                    0,
                    piece.source_type(),
                    &sources[&key],
                    &constant_source_path(namespace, key.0, key.1),
                    &mut relocations,
                    inline_arrays,
                )?;
                entry.insert((bytes, relocations));
            }
            let (source, source_relocations) = &encoded[&key];
            let end = piece
                .source_offset()
                .checked_add(piece.size())
                .filter(|end| *end <= source.len() as u64)
                .ok_or_else(|| DataImageError::Overflow { path: path.into() })?;
            let destination_end = piece
                .destination()
                .checked_add(piece.size())
                .filter(|end| *end <= extent)
                .ok_or_else(|| DataImageError::Overflow { path: path.into() })?;
            bytes
                .get_mut(
                    (offset + piece.destination()) as usize..(offset + destination_end) as usize,
                )
                .ok_or_else(|| DataImageError::Overflow { path: path.into() })?
                .copy_from_slice(&source[piece.source_offset() as usize..end as usize]);
            for relocation in source_relocations {
                let relocation_end = relocation.offset + self.target.pointer_size();
                if relocation.offset >= end || relocation_end <= piece.source_offset() {
                    continue;
                }
                // The current static image format supports whole
                // symbolic pointers, not byte fragments of their relocations.
                if relocation.offset < piece.source_offset() || relocation_end > end {
                    return Err(DataImageError::StaticSymbolicStorage {
                        path: source_root.clone(),
                        target: self.target.name().into(),
                    });
                }
                let destination = piece.destination() + relocation.offset - piece.source_offset();
                let mut matching = occurrences.iter().filter(|occurrence| {
                    occurrence.offset == destination
                        && occurrence.leaf == piece.source()
                        && occurrence
                            .issuance
                            .reference()
                            .body()
                            .callable_identity()
                            .as_ref()
                            == relocation.callable.as_ref()
                });
                if let Some(occurrence) = matching.next()
                    && matching.next().is_none()
                {
                    certificates.push((
                        relocations.len(),
                        occurrence.issuance.relocation_certificate(),
                    ));
                }
                relocations.push(DataImageRelocation {
                    offset: offset + destination,
                    ..relocation.clone()
                });
            }
        }
        Ok(())
    }
}
