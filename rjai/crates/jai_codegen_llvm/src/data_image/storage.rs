//! Physical constant storage. Preserve relocations as typed fields while
//! permitting the nominal SSA representation to view the same bytes.

use jai_semantic_model::{AggregateConstantField, ConstantStorage, ConstantStoragePiece};

use super::*;

pub(crate) enum Storage {
    Typed(TypeId, ConstId),
    Bytes(Vec<u8>),
    Zero(u64),
    Packed(Vec<Self>),
}

impl Storage {
    pub(super) fn ty<'ctx>(
        &self,
        types: &TypeCache<'_, '_, 'ctx>,
    ) -> Result<LlType<'ctx>, CodegenError> {
        match self {
            Self::Typed(ty, _) => types.storage(*ty),
            Self::Zero(size) => types.bytes(*size),
            Self::Bytes(bytes) => types.bytes(bytes.len() as u64),
            Self::Packed(parts) => {
                let types_ = parts
                    .iter()
                    .map(|part| part.ty(types))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(types.context.struct_type(&types_, true)?)
            },
        }
    }

    pub(super) fn value<'m, 'ctx>(
        &self,
        types: &TypeCache<'_, '_, 'ctx>,
        module: &'m Module<'ctx>,
        symbols: &NamedValues<'m, 'ctx>,
    ) -> Result<Value<'m, 'ctx>, CodegenError> {
        match self {
            Self::Typed(ty, id) => embedded_constant(types, module, symbols, *ty, *id),
            Self::Zero(size) => Ok(module.const_null(types.bytes(*size)?)?),
            Self::Bytes(bytes) => Ok(module.const_string_in_context2(bytes, false)?),
            Self::Packed(parts) => {
                let values = parts
                    .iter()
                    .map(|part| part.value(types, module, symbols))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(module.const_struct_in_context(&values.iter().collect::<Vec<_>>(), true)?)
            },
        }
    }
}

pub(crate) fn needs_storage(
    e: &LlvmModuleEmitter<'_>,
    ty: TypeId,
    id: ConstId,
) -> Result<bool, CodegenError> {
    Ok(e.uses_aggregate_storage(ty)?
        || e.constant_contains_storage(id)
        || e.type_requires_constant_storage(ty)?)
}

/// Expand inline aggregate constants even when native emission can leave
/// them typed. The caller budgets materializing the bytes and resolving
/// typed leaves; here we bound the plan itself, including zero-sized fields.
pub(crate) fn snapshot(
    e: &LlvmModuleEmitter<'_>,
    ty: TypeId,
    id: ConstId,
    remaining: &mut usize,
) -> Option<Storage> {
    Planner {
        e,
        remaining: Some(remaining),
    }
    .walk(ty, id, 32)
    .ok()
}

pub(super) fn plan(
    e: &LlvmModuleEmitter<'_>,
    ty: TypeId,
    id: ConstId,
) -> Result<Storage, CodegenError> {
    Planner { e, remaining: None }.walk(ty, id, 0)
}

pub(super) fn array(
    e: &LlvmModuleEmitter<'_>,
    element: TypeId,
    count: u64,
    fields: &[(Option<String>, ConstId)],
) -> Result<Storage, CodegenError> {
    Planner { e, remaining: None }.array(element, count, fields, 0)
}

// Native emission preserves typed leaves when possible. A snapshot expands
// inline aggregates and normalized physical pieces, never mutable backing.
struct Planner<'e, 'a> {
    e: &'e LlvmModuleEmitter<'a>,
    remaining: Option<&'e mut usize>,
}

impl Planner<'_, '_> {
    fn walk(&mut self, ty: TypeId, id: ConstId, mut depth: u8) -> Result<Storage, CodegenError> {
        let e = self.e;
        let snapshot = self.remaining.is_some();
        if let Some(remaining) = self.remaining.as_deref_mut() {
            charge(remaining, 1)?;
            depth = depth.checked_sub(1).ok_or_else(snapshot_limit)?;
        }
        let value = e
            .constants
            .get(id)
            .ok_or(CodegenError::MissingConstant(id))?;
        let fields = match value {
            ConstantValue::Storage { storage, .. } => return self.overlay(ty, storage, depth),
            ConstantValue::Aggregate { fields, .. } if snapshot || needs_storage(e, ty, id)? => {
                fields
            },
            _ => return Ok(Storage::Typed(ty, id)),
        };
        if let Some(remaining) = self.remaining.as_deref_mut() {
            // Resolution allocates for all supplied fields, including
            // zero-sized ones. Charge occurrences even for a shared ConstId.
            charge(remaining, fields.len())?;
            for (name, _) in fields {
                if let Some(name) = name {
                    charge(remaining, name.len())?;
                }
            }
        }

        let representation = e.types.strip_distinct(ty);
        if let Some(Type::FixedArray { element, length }) = e.types.get(representation) {
            return self.array(*element, *length, fields, depth);
        }
        let Some(def) = e
            .aggregate_definition(representation)
            .filter(|def| matches!(def.key.kind, AggregateKind::Struct | AggregateKind::Union))
        else {
            return Ok(Storage::Typed(ty, id));
        };
        if let Some(remaining) = self.remaining.as_deref_mut() {
            // Field resolution and offset lookup can scan the members per field.
            let members = def
                .body_members()
                .map_err(|error| unsupported_type(representation, error.to_string()))?
                .members()
                .len();
            charge(
                remaining,
                members.saturating_mul(fields.len().saturating_add(1)),
            )?;
            if !def.has_independent_struct_field_storage() {
                return Ok(Storage::Typed(ty, id));
            }
            // Positional initializers also compare member names, even though
            // those names do not appear in the initializer being charged.
            if !fields.is_empty() {
                for member in def
                    .field_records()
                    .map_err(|error| unsupported_type(representation, error.to_string()))?
                    .iter()
                {
                    charge(remaining, member.name().len().saturating_mul(fields.len()))?;
                }
            }
        }
        let ty = representation;
        let mut parts = Vec::new();
        let mut selected_tag = None;
        let mut selected_member = None;
        for (field, id) in def
            .resolve_constant_fields(fields)
            .map_err(|error| unsupported_type(ty, error.to_string()))?
        {
            match field {
                AggregateConstantField::UnionTag(_) => selected_tag = Some(id),
                AggregateConstantField::Member(member) => {
                    if def.key.kind == AggregateKind::Union
                        && selected_member.replace(member).is_some()
                    {
                        return Err(unsupported_type(
                            ty,
                            "union constant initializes more than one payload",
                        ));
                    }
                    let member_ty = e.aggregate_member_type(ty, member)?;
                    parts.push((
                        e.member_offset(ty, member.name())?,
                        e.layout_size(member_ty)?,
                        self.walk(member_ty, id, depth)?,
                    ));
                },
            }
        }
        if !fields.is_empty()
            && let Some(tag) = &def.union_tag
            && let Some(id) = selected_tag
                .or_else(|| selected_member.and_then(|m| m.union_tag()))
                .or(tag.default.constant())
        {
            parts.push((
                e.member_offset(ty, &tag.name)?,
                e.layout_size(tag.ty)?,
                self.walk(tag.ty, id, depth)?,
            ));
        }
        // Independent structs have explicit zero bytes for gaps in native
        // emission too; omitted fields/elements are zero in both modes.
        packed(e.layout_size(ty)?, parts)
    }

    fn array(
        &mut self,
        element: TypeId,
        count: u64,
        fields: &[(Option<String>, ConstId)],
        depth: u8,
    ) -> Result<Storage, CodegenError> {
        let stride = self.e.layout_size(element)?;
        let size = count
            .checked_mul(stride)
            .ok_or_else(|| invalid("constant array extent overflows"))?;
        let mut parts = Vec::new();
        for (index, id) in
            jai_semantic_model::resolve_array_constant_fields(fields, Some(count), "constant")
                .map_err(|error| invalid(error.to_string()))?
        {
            parts.push((index * stride, stride, self.walk(element, id, depth)?));
        }
        packed(size, parts)
    }
    fn overlay(
        &mut self,
        ty: TypeId,
        storage: &ConstantStorage,
        depth: u8,
    ) -> Result<Storage, CodegenError> {
        let e = self.e;
        if let Some(remaining) = self.remaining.as_deref_mut() {
            charge(remaining, storage.pieces().len())?;
        }
        let mut parts = Vec::with_capacity(storage.pieces().len());
        for piece in storage.pieces() {
            let size = e.layout_size(piece.source_type())?;
            let part = if piece.source_offset() == 0 && size == piece.size() {
                self.walk(piece.source_type(), piece.source(), depth)?
            } else {
                if let Some(remaining) = self.remaining.as_deref_mut() {
                    // Slicing materializes the complete scalar first. Never split
                    // a symbolic address, even one encoded as an integer constant.
                    charge(
                        remaining,
                        usize::try_from(size).map_err(|_| snapshot_limit())?,
                    )?;
                    if matches!(
                        e.constants.get(piece.source()),
                        Some(ConstantValue::AbsolutePointer { .. })
                    ) {
                        return Err(CodegenError::StaticSymbolicStorage {
                            target: e.target.codegen_triple().into(),
                        });
                    }
                }
                Storage::Bytes(piece_bytes(e, piece, size)?.ok_or_else(|| {
                    CodegenError::StaticSymbolicStorage {
                        target: e.target.codegen_triple().into(),
                    }
                })?)
            };
            parts.push((piece.destination(), piece.size(), part));
        }
        packed(e.layout_size(ty)?, parts)
    }
}

fn charge(remaining: &mut usize, work: usize) -> Result<(), CodegenError> {
    *remaining = remaining.checked_sub(work).ok_or_else(snapshot_limit)?;
    Ok(())
}

fn snapshot_limit() -> CodegenError {
    invalid("constant snapshot exceeds its planning budget")
}

pub(crate) fn piece_bytes(
    e: &LlvmModuleEmitter<'_>,
    piece: &ConstantStoragePiece,
    source_size: u64,
) -> Result<Option<Vec<u8>>, CodegenError> {
    let value = e
        .constants
        .get(piece.source())
        .ok_or(CodegenError::MissingConstant(piece.source()))?;
    let Some(bytes) = jai_semantic_model::constant_scalar_bytes(value, e.target, source_size)
        .map_err(|error| invalid(error.to_string()))?
    else {
        return Ok(None);
    };
    let start = usize::try_from(piece.source_offset())
        .map_err(|_| invalid("constant source offset overflows"))?;
    let end = piece
        .source_offset()
        .checked_add(piece.size())
        .and_then(|end| usize::try_from(end).ok())
        .ok_or_else(|| invalid("constant source extent overflows"))?;
    Ok(Some(
        bytes
            .get(start..end)
            .ok_or_else(|| invalid("constant source extent is out of bounds"))?
            .to_vec(),
    ))
}

fn packed(size: u64, mut fields: Vec<(u64, u64, Storage)>) -> Result<Storage, CodegenError> {
    fields.sort_by_key(|field| field.0);
    let mut cursor = 0;
    let mut parts = Vec::new();
    for (offset, size_, value) in fields {
        if size_ == 0 {
            continue;
        }
        if offset < cursor {
            return Err(invalid("constant physical fields overlap"));
        }
        if offset > cursor {
            parts.push(Storage::Zero(offset - cursor));
        }
        parts.push(value);
        cursor = offset
            .checked_add(size_)
            .filter(|&end| end <= size)
            .ok_or_else(|| invalid("constant field exceeds storage"))?;
    }
    if cursor < size {
        parts.push(Storage::Zero(size - cursor));
    }
    if parts.is_empty() {
        return Ok(Storage::Zero(size));
    }
    Ok(Storage::Packed(parts))
}
