use num_bigint::BigInt;

use crate::{
    ConstId, ConstantValue, FloatBits, FloatLiteral, FloatWidth, LayoutIdentity, LayoutStore,
    PrimitiveType, SemanticRecords, TargetSpec, Type, TypeId,
};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ConstantStoragePiece {
    destination: u64,
    source_type: TypeId,
    source: ConstId,
    source_offset: u64,
    size: u64,
}

impl ConstantStoragePiece {
    pub fn destination(&self) -> u64 {
        self.destination
    }

    pub fn source_type(&self) -> TypeId {
        self.source_type
    }

    pub fn source(&self) -> ConstId {
        self.source
    }

    pub fn source_offset(&self) -> u64 {
        self.source_offset
    }

    pub fn size(&self) -> u64 {
        self.size
    }
}

/// A zero-based storage value with disjoint typed source slices.
/// Omitted bytes are zero; aliases are views, never additional stored values.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct ConstantStorage {
    pieces: Vec<ConstantStoragePiece>,
}

impl ConstantStorage {
    pub fn pieces(&self) -> &[ConstantStoragePiece] {
        &self.pieces
    }

    pub fn map_sources(
        &self,
        mut map_type: impl FnMut(TypeId) -> TypeId,
        mut map_constant: impl FnMut(ConstId) -> ConstId,
    ) -> Self {
        Self {
            pieces: self
                .pieces
                .iter()
                .map(|piece| ConstantStoragePiece {
                    source_type: map_type(piece.source_type),
                    source: map_constant(piece.source),
                    ..piece.clone()
                })
                .collect(),
        }
    }

    pub fn try_map_sources<E>(
        &self,
        mut map: impl FnMut(TypeId, ConstId) -> Result<(TypeId, ConstId), E>,
    ) -> Result<Self, E> {
        Ok(Self {
            pieces: self
                .pieces
                .iter()
                .map(|piece| {
                    let (source_type, source) = map(piece.source_type, piece.source)?;
                    Ok(ConstantStoragePiece {
                        source_type,
                        source,
                        ..piece.clone()
                    })
                })
                .collect::<Result<_, E>>()?,
        })
    }

    pub fn project(&self, offset: u64, size: u64) -> Result<Self, ConstantStorageError> {
        let end = offset
            .checked_add(size)
            .ok_or(ConstantStorageError::Extent)?;
        let mut pieces = Vec::new();
        for piece in &self.pieces {
            let start = piece.destination.max(offset);
            let limit = (piece.destination + piece.size).min(end);
            if start < limit {
                pieces.push(ConstantStoragePiece {
                    destination: start - offset,
                    source_offset: piece.source_offset + start - piece.destination,
                    size: limit - start,
                    ..piece.clone()
                });
            }
        }
        Ok(Self { pieces })
    }

    /// Check piece bounds against the destination and resolved source extents.
    ///
    /// Errors from `source_extent` are returned unchanged.
    pub fn verify(
        &self,
        extent: u64,
        mut source_extent: impl FnMut(TypeId, ConstId) -> Result<u64, ConstantStorageError>,
    ) -> Result<(), ConstantStorageError> {
        let mut previous_end = 0;
        for piece in &self.pieces {
            let end = piece
                .destination
                .checked_add(piece.size)
                .ok_or(ConstantStorageError::Extent)?;
            let source_end = piece
                .source_offset
                .checked_add(piece.size)
                .ok_or(ConstantStorageError::Extent)?;
            if piece.size == 0 || piece.destination < previous_end || end > extent {
                return Err(ConstantStorageError::Extent);
            }
            if source_end > source_extent(piece.source_type, piece.source)? {
                return Err(ConstantStorageError::Extent);
            }
            previous_end = end;
        }
        Ok(())
    }

    pub fn scalar_value(
        &self,
        records: &SemanticRecords<'_>,
        target: &TargetSpec,
        ty: TypeId,
    ) -> Result<Option<ConstantValue>, ConstantStorageError> {
        let ty_record = underlying(records, ty)?;
        let Type::Primitive(primitive) = ty_record.as_ref() else {
            return Ok(None);
        };
        let mut layouts = LayoutStore::new();
        let size = type_size(records, &mut layouts, target, ty)?;
        if *primitive == PrimitiveType::Void {
            return Ok(None);
        }
        let mut bytes = vec![0; usize::try_from(size).map_err(|_| ConstantStorageError::Extent)?];
        for piece in &self.pieces {
            let value = records
                .constant_record(piece.source)
                .ok_or(ConstantStorageError::MissingValue)?;
            let Some(source) = known_source_slice(
                records,
                &mut layouts,
                target,
                piece.source_type,
                value.as_ref(),
                piece.source_offset,
                piece.size,
            )?
            else {
                return Ok(None);
            };
            let start = piece.destination as usize;
            let end = start + piece.size as usize;
            bytes
                .get_mut(start..end)
                .ok_or(ConstantStorageError::Extent)?
                .copy_from_slice(&source);
        }
        if !target.little_endian() {
            bytes.reverse();
        }
        Ok(Some(match primitive {
            PrimitiveType::F32 => {
                ConstantValue::Float(FloatLiteral::from_bit_pattern(FloatBits::F32(
                    u32::from_le_bytes(bytes.try_into().map_err(|_| ConstantStorageError::Extent)?),
                )))
            },
            PrimitiveType::F64 => {
                ConstantValue::Float(FloatLiteral::from_bit_pattern(FloatBits::F64(
                    u64::from_le_bytes(bytes.try_into().map_err(|_| ConstantStorageError::Extent)?),
                )))
            },
            PrimitiveType::Bool => ConstantValue::Bool(bytes.iter().any(|byte| *byte != 0)),
            _ => {
                let Some(integer) = primitive.integer_representation(target) else {
                    return Ok(None);
                };
                ConstantValue::Integer(if integer.signed {
                    BigInt::from_signed_bytes_le(&bytes)
                } else {
                    BigInt::from_bytes_le(num_bigint::Sign::Plus, &bytes)
                })
            },
        }))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ConstantStorageError {
    #[error("constant storage slice exceeds its typed extent")]
    Extent,
    #[error("constant storage source value is missing")]
    MissingValue,
    #[error("constant storage source type is missing")]
    MissingType,
    /// A typed source or destination could not be laid out.
    #[error("{}", .error.message())]
    Layout {
        ty: TypeId,
        error: Box<crate::LayoutError>,
    },
    #[error("{0}")]
    InvalidField(String),
}

/// Apply the selected field writes to one physical record. Default construction
/// starts from zero; a literal starts from that completed default, just like
/// the runtime initializer. Overwritten bytes and relocations are replaced.
pub fn normalize_aggregate_constant(
    records: &SemanticRecords<'_>,
    target: &TargetSpec,
    ty: TypeId,
    base: Option<ConstId>,
    fields: Vec<(Option<String>, ConstId)>,
) -> Result<ConstantValue, ConstantStorageError> {
    let mut layouts = LayoutStore::new();
    let layout_id = layouts
        .layout_of_records(records, ty, target)
        .map_err(|error| ConstantStorageError::Layout {
            ty,
            error: Box::new(error),
        })?;
    let layout = layouts
        .get(layout_id)
        .ok_or(ConstantStorageError::MissingType)?;
    let Type::Aggregate { definition, .. } = underlying(records, ty)?.as_ref().clone() else {
        return Err(ConstantStorageError::MissingType);
    };
    let aggregate = records
        .finalized_aggregate_record(definition)
        .ok_or(ConstantStorageError::MissingType)?;
    let resolved = aggregate
        .resolve_constant_fields(&fields)
        .map_err(|error| ConstantStorageError::InvalidField(error.to_string()))?;
    let mut builder = ConstantStorageBuilder::from_layout(layout)?;
    if let Some(base) = base {
        builder.write(records, target, 0, ty, base)?;
    }
    for (resolved_field, value) in resolved {
        let (name, field_ty) = match resolved_field {
            crate::AggregateConstantField::Member(member) => (
                member.name(),
                member.ty().ok_or(ConstantStorageError::MissingType)?,
            ),
            crate::AggregateConstantField::UnionTag(tag) => (tag.name.as_str(), tag.ty),
        };
        let field = layout
            .fields
            .iter()
            .find(|field| field.name == *name)
            .ok_or(ConstantStorageError::MissingType)?;
        builder.write(records, target, field.offset, field_ty, value)?;
    }
    Ok(builder.finish())
}

pub struct ConstantStorageBuilder {
    ty: TypeId,
    extent: u64,
    storage: ConstantStorage,
}

pub fn constant_storage_view(
    records: &SemanticRecords<'_>,
    target: &TargetSpec,
    ty: TypeId,
    source: ConstId,
) -> Result<ConstantStorage, ConstantStorageError> {
    let mut builder = ConstantStorageBuilder::zeroed(records, target, ty)?;
    builder.write(records, target, 0, ty, source)?;
    Ok(builder.storage)
}

pub fn aggregate_constant_storage_view(
    records: &SemanticRecords<'_>,
    target: &TargetSpec,
    ty: TypeId,
    value: &ConstantValue,
) -> Result<ConstantStorage, ConstantStorageError> {
    let mut pieces = Vec::new();
    expand_value(
        records,
        &mut LayoutStore::new(),
        target,
        ty,
        None,
        value,
        0,
        &mut pieces,
    )?;
    let mut builder = ConstantStorageBuilder::zeroed(records, target, ty)?;
    builder.replace(0, builder.extent, pieces);
    Ok(builder.storage)
}

impl ConstantStorageBuilder {
    pub fn from_layout(layout: &crate::Layout) -> Result<Self, ConstantStorageError> {
        let LayoutIdentity::Semantic(ty) = layout.identity else {
            return Err(ConstantStorageError::MissingType);
        };
        Ok(Self {
            ty,
            extent: layout.size,
            storage: ConstantStorage::default(),
        })
    }

    pub fn write_slice(
        &mut self,
        destination: u64,
        source: ConstId,
        source_layout: &crate::Layout,
        source_offset: u64,
        size: u64,
    ) -> Result<(), ConstantStorageError> {
        let LayoutIdentity::Semantic(source_type) = source_layout.identity else {
            return Err(ConstantStorageError::MissingType);
        };
        let end = destination
            .checked_add(size)
            .ok_or(ConstantStorageError::Extent)?;
        if end > self.extent
            || source_offset
                .checked_add(size)
                .is_none_or(|end| end > source_layout.size)
        {
            return Err(ConstantStorageError::Extent);
        }
        if size != 0 {
            self.replace(destination, end, vec![ConstantStoragePiece {
                destination,
                source_type,
                source,
                source_offset,
                size,
            }]);
        }
        Ok(())
    }

    pub fn zeroed(
        records: &SemanticRecords<'_>,
        target: &TargetSpec,
        ty: TypeId,
    ) -> Result<Self, ConstantStorageError> {
        Ok(Self {
            ty,
            extent: type_size(records, &mut LayoutStore::new(), target, ty)?,
            storage: ConstantStorage::default(),
        })
    }

    pub fn write(
        &mut self,
        records: &SemanticRecords<'_>,
        target: &TargetSpec,
        destination: u64,
        source_type: TypeId,
        source: ConstId,
    ) -> Result<(), ConstantStorageError> {
        let mut layouts = LayoutStore::new();
        let size = type_size(records, &mut layouts, target, source_type)?;
        let end = destination
            .checked_add(size)
            .ok_or(ConstantStorageError::Extent)?;
        if end > self.extent {
            return Err(ConstantStorageError::Extent);
        }
        let mut replacement = Vec::new();
        expand(
            records,
            &mut layouts,
            target,
            source_type,
            source,
            destination,
            &mut replacement,
        )?;
        self.replace(destination, end, replacement);
        Ok(())
    }

    fn replace(&mut self, start: u64, end: u64, mut replacement: Vec<ConstantStoragePiece>) {
        // Reflection and other sequential writers append disjoint slots. Only
        // the new pieces need sorting: their source may expand out of order.
        if self
            .storage
            .pieces
            .last()
            .is_none_or(|piece| piece.destination + piece.size <= start)
        {
            replacement.sort_by_key(|piece| piece.destination);
            for piece in replacement {
                Self::push_coalesced(&mut self.storage.pieces, piece);
            }
            return;
        }
        let mut pieces = Vec::new();
        for piece in self.storage.pieces.drain(..) {
            let piece_end = piece.destination + piece.size;
            if piece_end <= start || piece.destination >= end {
                pieces.push(piece);
                continue;
            }
            if piece.destination < start {
                pieces.push(ConstantStoragePiece {
                    size: start - piece.destination,
                    ..piece.clone()
                });
            }
            if piece_end > end {
                pieces.push(ConstantStoragePiece {
                    destination: end,
                    source_offset: piece.source_offset + end - piece.destination,
                    size: piece_end - end,
                    ..piece
                });
            }
        }
        pieces.extend(replacement);
        pieces.sort_by_key(|piece| piece.destination);
        let mut merged: Vec<ConstantStoragePiece> = Vec::with_capacity(pieces.len());
        for piece in pieces {
            Self::push_coalesced(&mut merged, piece);
        }
        self.storage.pieces = merged;
    }

    fn push_coalesced(pieces: &mut Vec<ConstantStoragePiece>, piece: ConstantStoragePiece) {
        if let Some(previous) = pieces.last_mut()
            && previous.destination + previous.size == piece.destination
            && previous.source == piece.source
            && previous.source_type == piece.source_type
            && previous.source_offset + previous.size == piece.source_offset
        {
            previous.size += piece.size;
        } else {
            pieces.push(piece);
        }
    }

    pub fn finish(self) -> ConstantValue {
        ConstantValue::Storage {
            ty: self.ty,
            storage: self.storage,
        }
    }
}

fn type_size(
    records: &SemanticRecords<'_>,
    layouts: &mut LayoutStore,
    target: &TargetSpec,
    ty: TypeId,
) -> Result<u64, ConstantStorageError> {
    let id = layouts
        .layout_of_records(records, ty, target)
        .map_err(|error| ConstantStorageError::Layout {
            ty,
            error: Box::new(error),
        })?;
    Ok(layouts
        .get(id)
        .ok_or(ConstantStorageError::MissingType)?
        .size)
}

fn underlying(
    records: &SemanticRecords<'_>,
    mut ty: TypeId,
) -> Result<std::sync::Arc<Type>, ConstantStorageError> {
    loop {
        let record = records
            .type_record(ty)
            .ok_or(ConstantStorageError::MissingType)?;
        match record.as_ref() {
            Type::Distinct { underlying, .. } => ty = *underlying,
            _ => return Ok(record),
        }
    }
}

fn known_source_slice(
    records: &SemanticRecords<'_>,
    layouts: &mut LayoutStore,
    target: &TargetSpec,
    ty: TypeId,
    value: &ConstantValue,
    offset: u64,
    size: u64,
) -> Result<Option<Vec<u8>>, ConstantStorageError> {
    let extent = type_size(records, layouts, target, ty)?;
    if let Some(bytes) = constant_scalar_bytes(value, target, extent)? {
        return bytes
            .get(offset as usize..(offset + size) as usize)
            .map(|bytes| Some(bytes.to_vec()))
            .ok_or(ConstantStorageError::Extent);
    }
    let Some(view) = crate::descriptor_record_view_records(records, ty)
        .map_err(|error| ConstantStorageError::InvalidField(error.to_string()))?
    else {
        return Ok(None);
    };
    for field in view
        .fields_records(records, layouts, target)
        .map_err(|error| ConstantStorageError::InvalidField(error.to_string()))?
    {
        let field_ty = records
            .find_type(&field.ty)
            .ok_or(ConstantStorageError::MissingType)?;
        let field_size = type_size(records, layouts, target, field_ty)?;
        if offset < field.offset || offset + size > field.offset + field_size {
            continue;
        }
        let known = match (value, field.name.as_str()) {
            (ConstantValue::String(bytes), "count") => {
                Some(ConstantValue::Integer(bytes.len().into()))
            },
            (ConstantValue::String(bytes), "data") if bytes.is_empty() => Some(ConstantValue::Null),
            (ConstantValue::ArrayDescriptor { count, .. }, "count") => {
                Some(ConstantValue::Integer(count.clone()))
            },
            (
                ConstantValue::ArrayDescriptor {
                    capacity: Some(capacity),
                    ..
                },
                "allocated",
            ) => Some(ConstantValue::Integer(capacity.clone())),
            (ConstantValue::ArrayDescriptor { data, .. }, "data") => {
                let data = records
                    .constant_record(*data)
                    .ok_or(ConstantStorageError::MissingValue)?;
                return known_source_slice(
                    records,
                    layouts,
                    target,
                    field_ty,
                    data.as_ref(),
                    offset - field.offset,
                    size,
                );
            },
            _ => None,
        };
        if let Some(known) = known {
            return known_source_slice(
                records,
                layouts,
                target,
                field_ty,
                &known,
                offset - field.offset,
                size,
            );
        }
    }
    Ok(None)
}

fn expand(
    records: &SemanticRecords<'_>,
    layouts: &mut LayoutStore,
    target: &TargetSpec,
    ty: TypeId,
    source: ConstId,
    destination: u64,
    pieces: &mut Vec<ConstantStoragePiece>,
) -> Result<(), ConstantStorageError> {
    let value = records
        .constant_record(source)
        .ok_or(ConstantStorageError::MissingValue)?;
    expand_value(
        records,
        layouts,
        target,
        ty,
        Some(source),
        value.as_ref(),
        destination,
        pieces,
    )
}

fn expand_value(
    records: &SemanticRecords<'_>,
    layouts: &mut LayoutStore,
    target: &TargetSpec,
    ty: TypeId,
    source: Option<ConstId>,
    value: &ConstantValue,
    destination: u64,
    pieces: &mut Vec<ConstantStoragePiece>,
) -> Result<(), ConstantStorageError> {
    let size = type_size(records, layouts, target, ty)?;
    match value {
        ConstantValue::Storage { storage, .. } => {
            for piece in storage.pieces() {
                pieces.push(ConstantStoragePiece {
                    destination: destination + piece.destination,
                    ..piece.clone()
                });
            }
        },
        ConstantValue::Aggregate { fields, .. }
            if crate::descriptor_record_view_records(records, ty)
                .map_err(|error| ConstantStorageError::InvalidField(error.to_string()))?
                .is_some() =>
        {
            let view = crate::descriptor_record_view_records(records, ty)
                .map_err(|error| ConstantStorageError::InvalidField(error.to_string()))?
                .ok_or(ConstantStorageError::MissingType)?;
            let fields = view
                .resolve_constant_fields_records(fields, records, layouts, target)
                .map_err(|error| ConstantStorageError::InvalidField(error.to_string()))?;
            for (field, value) in fields {
                let field_ty = records
                    .find_type(&field.ty)
                    .ok_or(ConstantStorageError::MissingType)?;
                expand(
                    records,
                    layouts,
                    target,
                    field_ty,
                    value,
                    destination + field.offset,
                    pieces,
                )?;
            }
        },
        ConstantValue::Aggregate { fields, .. } => match underlying(records, ty)?.as_ref() {
            Type::FixedArray { element, length } => {
                let stride = type_size(records, layouts, target, *element)?;
                let fields =
                    crate::resolve_array_constant_fields(fields, Some(*length), "constant")
                        .map_err(|error| ConstantStorageError::InvalidField(error.to_string()))?;
                for (index, child) in fields {
                    expand(
                        records,
                        layouts,
                        target,
                        *element,
                        child,
                        destination + index * stride,
                        pieces,
                    )?;
                }
            },
            Type::Aggregate { definition, .. } => {
                let aggregate = records
                    .finalized_aggregate_record(*definition)
                    .ok_or(ConstantStorageError::MissingType)?;
                let id = layouts
                    .layout_of_records(records, ty, target)
                    .map_err(|error| ConstantStorageError::Layout {
                        ty,
                        error: Box::new(error),
                    })?;
                let layout = layouts
                    .get(id)
                    .ok_or(ConstantStorageError::MissingType)?
                    .clone();
                let fields = aggregate
                    .resolve_constant_fields(fields)
                    .map_err(|error| ConstantStorageError::InvalidField(error.to_string()))?;
                let mut child = ConstantStorageBuilder::zeroed(records, target, ty)?;
                let mut written_tag = false;
                let mut payload_tag = None;
                for (member, value) in fields {
                    let name = match member {
                        crate::AggregateConstantField::Member(member) => {
                            payload_tag = member.union_tag().or(payload_tag);
                            member.name()
                        },
                        crate::AggregateConstantField::UnionTag(tag) => {
                            written_tag = true;
                            &tag.name
                        },
                    };
                    let field = layout
                        .fields
                        .iter()
                        .find(|field| field.name == *name)
                        .ok_or(ConstantStorageError::MissingType)?;
                    let Some(LayoutIdentity::Semantic(field_ty)) = layouts.identity(field.layout)
                    else {
                        return Err(ConstantStorageError::MissingType);
                    };
                    child.write(records, target, field.offset, *field_ty, value)?;
                }
                if !written_tag
                    && let Some(tag) = &aggregate.union_tag
                    && let Some(value) = payload_tag.or(tag.default.constant())
                {
                    let field = layout
                        .fields
                        .iter()
                        .find(|field| field.name == tag.name)
                        .ok_or(ConstantStorageError::MissingType)?;
                    child.write(records, target, field.offset, tag.ty, value)?;
                }
                for piece in child.storage.pieces {
                    pieces.push(ConstantStoragePiece {
                        destination: destination + piece.destination,
                        ..piece
                    });
                }
            },
            _ => return Err(ConstantStorageError::MissingType),
        },
        _ if size != 0 => pieces.push(ConstantStoragePiece {
            destination,
            source_type: ty,
            source: source.ok_or(ConstantStorageError::MissingValue)?,
            source_offset: 0,
            size,
        }),
        _ => {},
    }
    Ok(())
}

pub fn constant_scalar_bytes(
    value: &ConstantValue,
    target: &TargetSpec,
    size: u64,
) -> Result<Option<Vec<u8>>, ConstantStorageError> {
    let size = usize::try_from(size).map_err(|_| ConstantStorageError::Extent)?;
    let mut bytes = match value {
        ConstantValue::Null => vec![0; size],
        ConstantValue::Bool(value) => vec![u8::from(*value); size],
        ConstantValue::Character(value) => BigInt::from(*value).to_signed_bytes_le(),
        ConstantValue::Integer(value) => value.to_signed_bytes_le(),
        ConstantValue::Float(value) => match size {
            4 => match value
                .bits_at_width(FloatWidth::F32)
                .map_err(|error| ConstantStorageError::InvalidField(error.to_string()))?
            {
                FloatBits::F32(bits) => bits.to_le_bytes().to_vec(),
                _ => return Err(ConstantStorageError::Extent),
            },
            8 => match value
                .bits_at_width(FloatWidth::F64)
                .map_err(|error| ConstantStorageError::InvalidField(error.to_string()))?
            {
                FloatBits::F64(bits) => bits.to_le_bytes().to_vec(),
                _ => return Err(ConstantStorageError::Extent),
            },
            _ => return Err(ConstantStorageError::Extent),
        },
        ConstantValue::AbsolutePointer { address, .. } => address.to_signed_bytes_le(),
        _ => return Ok(None),
    };
    let fill = if matches!(value, ConstantValue::Integer(integer) if integer < &BigInt::from(0)) {
        0xFF
    } else {
        0
    };
    bytes.resize(size, fill);
    bytes.truncate(size);
    if !target.little_endian() {
        bytes.reverse();
    }
    Ok(Some(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{SemanticStoreOwner, Target};

    #[test]
    fn sequential_constant_slots_preserve_gaps_and_source_offsets() {
        let owner = SemanticStoreOwner::new();
        let byte = owner.intern_type(Type::Primitive(PrimitiveType::U8));
        let array = owner.intern_type(Type::FixedArray {
            element: byte,
            length: 5,
        });
        let source = owner.intern_constant(ConstantValue::Integer(42.into()));
        let records = owner.records();
        let target = TargetSpec::of(Target::LinuxX64);
        let mut builder = ConstantStorageBuilder::zeroed(&records, &target, array).unwrap();
        for destination in [0, 1, 4] {
            builder
                .write(&records, &target, destination, byte, source)
                .unwrap();
        }
        let ConstantValue::Storage { ty, storage } = builder.finish() else {
            panic!("expected constant storage");
        };
        assert_eq!(ty, array);
        // Adjacent writes of the same scalar are not consecutive source bytes.
        assert_eq!(
            storage.pieces(),
            [0, 1, 4].map(|destination| ConstantStoragePiece {
                destination,
                source_type: byte,
                source,
                source_offset: 0,
                size: 1,
            })
        );
    }

    #[test]
    fn appended_slices_coalesce_and_can_be_overwritten() {
        let owner = SemanticStoreOwner::new();
        let ty = owner.intern_type(Type::Primitive(PrimitiveType::U32));
        let base = owner.intern_constant(ConstantValue::Integer(0x4433_2211_i64.into()));
        let overlay = owner.intern_constant(ConstantValue::Integer(0xAA_i64.into()));
        let records = owner.records();
        let target = TargetSpec::of(Target::LinuxX64);
        let mut layouts = LayoutStore::new();
        let id = layouts.layout_of_records(&records, ty, &target).unwrap();
        let layout = layouts.get(id).unwrap();
        let mut builder = ConstantStorageBuilder::from_layout(layout).unwrap();
        builder.write_slice(0, base, layout, 0, 2).unwrap();
        builder.write_slice(2, base, layout, 2, 2).unwrap();
        let piece = |destination, source, source_offset, size| ConstantStoragePiece {
            destination,
            source_type: ty,
            source,
            source_offset,
            size,
        };
        assert_eq!(builder.storage.pieces(), [piece(0, base, 0, 4)]);
        builder.write_slice(1, overlay, layout, 0, 1).unwrap();
        assert_eq!(builder.storage.pieces(), [
            piece(0, base, 0, 1),
            piece(1, overlay, 0, 1),
            piece(2, base, 2, 2),
        ]);
        builder.write_slice(1, base, layout, 1, 1).unwrap();
        assert_eq!(builder.storage.pieces(), [piece(0, base, 0, 4)]);
    }
}
