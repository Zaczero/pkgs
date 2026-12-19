//! Occupied source bytes, independent of how any target transports a value.
use jai_semantic_model::{Layout, LayoutIdentity, Type, TypeId};

use super::{AbiClassifier, StorageRepresentation};
use crate::{AbiByteRange, AbiError};

impl AbiClassifier<'_> {
    /// Sorted, disjoint runs, excluding padding. Overlapping union arms and
    /// explicit overlays contribute the union of their possible payload bytes.
    pub(crate) fn payload_ranges(&mut self, ty: TypeId) -> Result<Vec<AbiByteRange>, AbiError> {
        let (_, layout) = self.layout_of(ty)?;
        self.layout_payload(layout)
    }

    fn layout_payload(&mut self, layout: Layout) -> Result<Vec<AbiByteRange>, AbiError> {
        #[cfg(test)]
        {
            self.classification_visits += 1;
        }
        if layout.size == 0 {
            return Ok(Vec::new());
        }
        let full = || Ok(vec![AbiByteRange::within(0, layout.size, layout.size)?]);
        match layout.identity {
            LayoutIdentity::Pointer | LayoutIdentity::TargetInteger => return full(),
            LayoutIdentity::Semantic(ty) => {
                let record = self
                    .input
                    .type_record(ty)
                    .ok_or(AbiError::MissingType(ty))?;
                match record.as_ref() {
                    Type::Distinct { underlying, .. } => return self.payload_ranges(*underlying),
                    Type::FixedArray { element, length } => {
                        let (_, element) = self.layout_of(*element)?;
                        let stride = element.size;
                        let pattern = self.layout_payload(element)?;
                        if pattern.is_empty() {
                            return Ok(Vec::new());
                        }
                        if matches!(pattern.as_slice(), [range] if range.size().get() == stride) {
                            return full();
                        }
                        // A sparse element needs distinct runs in the public transfer
                        // list, but its layout need only be classified once.
                        let mut runs = Vec::new();
                        for index in 0..*length {
                            for &range in &pattern {
                                append_range(
                                    &mut runs,
                                    index * stride + range.offset().get(),
                                    range.size().get(),
                                    layout.size,
                                )?;
                            }
                        }
                        return Ok(runs);
                    },
                    _ if matches!(
                        self.storage_representation(ty, super::ValueUse::Storage)?,
                        StorageRepresentation::Scalar(_)
                    ) =>
                    {
                        return full();
                    },
                    _ => {},
                }
            },
            LayoutIdentity::PhysicalAggregate(_) => {},
        }
        let mut fields = Vec::new();
        for field in layout.fields {
            let child =
                self.layouts.get(field.layout).cloned().ok_or_else(|| {
                    AbiError::InvalidPlan("physical layout child is missing".into())
                })?;
            for run in self.layout_payload(child)? {
                let start = field
                    .offset
                    .checked_add(run.offset().get())
                    .ok_or_else(|| {
                        AbiError::InvalidPlan("field payload offset overflows".into())
                    })?;
                fields.push(AbiByteRange::within(start, run.size().get(), layout.size)?);
            }
        }
        fields.sort_unstable();
        let mut runs = Vec::new();
        for range in fields {
            append_range(
                &mut runs,
                range.offset().get(),
                range.size().get(),
                layout.size,
            )?;
        }
        Ok(runs)
    }
}

/// Inputs arrive in start order; coalesce adjacent and overlapping runs.
fn append_range(
    runs: &mut Vec<AbiByteRange>,
    start: u64,
    size: u64,
    storage_size: u64,
) -> Result<(), AbiError> {
    let range = AbiByteRange::within(start, size, storage_size)?;
    if let Some(last) = runs.last_mut()
        && range.offset().get() <= last.end()
    {
        let start = last.offset().get();
        *last = AbiByteRange::within(start, last.end().max(range.end()) - start, storage_size)?;
    } else {
        runs.push(range);
    }
    Ok(())
}
