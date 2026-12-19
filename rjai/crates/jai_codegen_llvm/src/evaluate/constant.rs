//! Project immutable target data lazily. Use the same allocation boundaries
//! and constant storage layout as emission; never read the host's address space.

use super::*;
use crate::data_image::Storage;

impl Engine<'_, '_, '_> {
    pub(super) fn constant(&mut self, ty: TypeId, id: ConstId) -> Option<Value> {
        if let Some(value) = self.constants.get(&(ty, id)) {
            return Some(value.clone());
        }
        let size = self.size(ty)?;
        self.fuel.charge(size)?;
        let value = self.e.constants.get(id)?;
        let result = match value {
            ConstantValue::Aggregate { .. } | ConstantValue::Storage { .. }
                if self.e.is_aggregate_payload(ty) =>
            {
                let plan = data_image::snapshot(self.e, ty, id, &mut self.fuel.steps)?;
                let mut bytes = Vec::with_capacity(size);
                self.append(&plan, &mut bytes)?;
                if bytes.len() != size {
                    return None;
                }
                Value::read(&bytes)
            },
            ConstantValue::String(data) => {
                let pointer = if data.is_empty() {
                    Value::Scalar(0, WORD)
                } else {
                    self.fuel.charge(data.len() + 1)?;
                    let bytes = data.iter().copied().chain([0]).map(Byte::Known).collect();
                    Value::Pointer(self.memory.constant(bytes))
                };
                self.descriptor(data.len(), &pointer)?
            },
            ConstantValue::TypeInfo { owner, id } => {
                let symbol = self.e.type_info_constant_root(*owner, *id, ty).ok()?;
                self.image_pointer(symbol)?
            },
            ConstantValue::Type(target) => {
                self.image_pointer(self.e.resolve_type_handle_symbol(*target).ok()?)?
            },
            ConstantValue::Procedure { callable, .. }
            | ConstantValue::ProcedureAddress { callable, .. } => {
                let key = self.program.callable_target(callable)?;
                Value::Pointer(self.memory.function(key.clone()))
            },
            ConstantValue::Null if size > 16 => Value::Bytes(vec![Byte::Known(0); size].into()),
            ConstantValue::Null
            | ConstantValue::Bool(_)
            | ConstantValue::Integer(_)
            | ConstantValue::Character(_)
            | ConstantValue::Float(_) => {
                let bytes = jai_semantic_model::constant_scalar_bytes(
                    value,
                    self.e.target.semantic(),
                    size as u64,
                )
                .ok()??;
                Value::read(&bytes.into_iter().map(Byte::Known).collect::<Vec<_>>())
            },
            // In particular ArrayStorage and addressable globals are writable.
            _ => return None,
        };
        if result.len() != size {
            return None;
        }
        self.constants.insert((ty, id), result.clone());
        Some(result)
    }

    fn append(&mut self, plan: &Storage, bytes: &mut Vec<Byte>) -> Option<()> {
        match plan {
            Storage::Typed(ty, id) => {
                // Represent unsupported fields as unknown, not as zero. In
                // particular, an opaque field cannot poison known siblings.
                let size = self.size(*ty)?;
                let leaf = match self.e.constants.get(*id)? {
                    ConstantValue::Aggregate { .. }
                    | ConstantValue::Storage { .. }
                    | ConstantValue::ArrayStorage { .. } => Value::Unknown(size),
                    _ => self.constant(*ty, *id).unwrap_or(Value::Unknown(size)),
                };
                let start = bytes.len();
                bytes.resize(start + leaf.len(), Byte::Unknown);
                leaf.write(&mut bytes[start..]);
            },
            Storage::Zero(size) => bytes.resize(bytes.len() + *size as usize, Byte::Known(0)),
            Storage::Bytes(data) => bytes.extend(data.iter().copied().map(Byte::Known)),
            Storage::Packed(parts) => {
                for part in parts {
                    self.append(part, bytes)?;
                }
            },
        }
        Some(())
    }

    pub(super) fn image_pointer(&mut self, symbol: &str) -> Option<Value> {
        let image = self.image?;
        let (start, data, slots) = image.constant_allocation(symbol)?;
        let address = if let Some(&known) = self.images.get(&start) {
            known
        } else {
            self.fuel.charge(data.len())?;
            let mut cells: Vec<_> = data.iter().copied().map(Byte::Known).collect();
            // A relocation is not zero or the serialized nominal address.
            // Reject attempts to inspect it without its exact target.
            for &slot in slots {
                let at = (slot - start) as usize;
                cells.get_mut(at..at + WORD)?.fill(Byte::Unknown);
            }
            let p = self.memory.image(cells);
            self.images.insert(start, p);
            p
        };
        Some(Value::Pointer(address))
    }
}
