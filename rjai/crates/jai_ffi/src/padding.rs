//! Compact occupied-byte descriptions. The complement is streamed so an array
//! costs one element description even when passed by value or nested in a union.

use std::ops::Range;

use jai_semantic_model::{
    AggregateStore, LayoutId, LayoutStore, TargetSpec, Type, TypeId, TypeInterner,
};

use crate::FfiError;

#[derive(Clone, Debug, Default)]
pub(crate) struct Payload {
    size: usize,
    shape: Shape,
}

#[derive(Clone, Debug, Default)]
enum Shape {
    #[default]
    Full,
    Repeat(Box<Payload>),
    Fields(Vec<Field>),
}

#[derive(Clone, Debug)]
struct Field {
    offset: usize,
    // Maximum end through this field, including overlays of earlier fields.
    prefix_end: usize,
    payload: Payload,
}

impl Payload {
    pub(crate) fn prepare(
        layouts: &mut LayoutStore,
        types: &TypeInterner,
        aggregates: &AggregateStore,
        target: &TargetSpec,
        ty: TypeId,
    ) -> Result<Self, FfiError> {
        let id = layouts
            .layout_of(types, aggregates, ty, target)
            .map_err(|error| FfiError::Layout(error.into_failure()))?;
        Self::from_layout(layouts, types, aggregates, target, id)
    }

    fn from_layout(
        layouts: &mut LayoutStore,
        types: &TypeInterner,
        aggregates: &AggregateStore,
        target: &TargetSpec,
        id: LayoutId,
    ) -> Result<Self, FfiError> {
        let layout = layouts.get(id).expect("published native layout").clone();
        let size = layout.size as usize;
        let ty = layouts.type_of(id).map(|ty| types.strip_distinct(ty));
        let shape = if let Some(Type::FixedArray { element, .. }) = ty.and_then(|ty| types.get(ty))
        {
            let child = Self::prepare(layouts, types, aggregates, target, *element)?;
            if size == 0 || matches!(child.shape, Shape::Full) {
                Shape::Full
            } else {
                Shape::Repeat(Box::new(child))
            }
        } else if layout.fields.is_empty() {
            Shape::Full
        } else {
            let mut fields = Vec::with_capacity(layout.fields.len());
            for field in layout.fields {
                let payload = Self::from_layout(layouts, types, aggregates, target, field.layout)?;
                fields.push(Field {
                    offset: field.offset as usize,
                    prefix_end: 0,
                    payload,
                });
            }
            fields.sort_unstable_by_key(|field| field.offset);
            let mut end = 0;
            let mut filled = 0;
            for field in &mut fields {
                let field_end = field.offset + field.payload.size;
                end = end.max(field_end);
                field.prefix_end = end;
                if matches!(field.payload.shape, Shape::Full) && field.offset <= filled {
                    filled = filled.max(field_end);
                }
            }
            if filled == size {
                Shape::Full
            } else {
                Shape::Fields(fields)
            }
        };
        Ok(Self { size, shape })
    }

    /// First contiguous payload (possibly a prefix of a longer run) at or after `pos`.
    fn next_payload(&self, pos: usize) -> Option<Range<usize>> {
        if pos >= self.size {
            return None;
        }
        match &self.shape {
            Shape::Full => Some(pos..self.size),
            Shape::Repeat(item) => {
                let relative = pos % item.size;
                let mut base = pos - relative;
                let run = item.next_payload(relative).or_else(|| {
                    base += item.size;
                    (base < self.size).then(|| item.next_payload(0)).flatten()
                })?;
                Some(base + run.start..base + run.end)
            },
            Shape::Fields(fields) => {
                let first = fields.partition_point(|field| field.prefix_end <= pos);
                let mut next: Option<Range<usize>> = None;
                for field in &fields[first..] {
                    if next.as_ref().is_some_and(|run| field.offset > run.start) {
                        break;
                    }
                    if let Some(run) = field.payload.next_payload(pos.saturating_sub(field.offset))
                    {
                        let run = field.offset + run.start..field.offset + run.end;
                        if next.as_ref().is_none_or(|prior| {
                            run.start < prior.start
                                || (run.start == prior.start && run.end > prior.end)
                        }) {
                            next = Some(run);
                        }
                    }
                }
                next
            },
        }
    }

    pub(crate) fn padding(&self) -> PaddingRanges<'_> {
        PaddingRanges {
            payload: self,
            pos: 0,
        }
    }
}

/// Sorted, disjoint unoccupied byte ranges, relative to the value's storage.
/// Iteration neither expands repeated descriptors nor allocates.
pub struct PaddingRanges<'a> {
    payload: &'a Payload,
    pos: usize,
}

impl Iterator for PaddingRanges<'_> {
    type Item = Range<usize>;
    fn next(&mut self) -> Option<Self::Item> {
        while self.pos < self.payload.size {
            let start = self.pos;
            let run = self
                .payload
                .next_payload(start)
                .unwrap_or(self.payload.size..self.payload.size);
            self.pos = run.end;
            if start < run.start {
                return Some(start..run.start);
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use jai_semantic_model::{AggregateKind, PrimitiveType, Target};

    use super::*;
    use crate::test_support::Types;

    #[test]
    fn million_element_arrays_prepare_only_one_element() {
        let mut fixture = Types::new();
        let byte = fixture.primitive(PrimitiveType::U8);
        let word = fixture.primitive(PrimitiveType::U64);
        let padded = fixture.record("Padded", AggregateKind::Struct, &[byte, word], false, None);
        for element in [byte, padded] {
            let ty = fixture.types.intern(Type::FixedArray {
                element,
                length: 1_048_576,
            });
            let (payload, counts) = jai_test_allocator::observe_thread(|| {
                Payload::prepare(
                    &mut LayoutStore::new(),
                    &fixture.types,
                    &fixture.aggregates,
                    &TargetSpec::of(Target::HOST),
                    ty,
                )
                .unwrap()
            });
            assert!(counts.allocated_bytes < 65536, "{counts:?}");
            if element == byte {
                assert!(payload.padding().next().is_none());
            } else {
                assert_eq!(payload.padding().take(3).collect::<Vec<_>>(), [
                    1..8,
                    17..24,
                    33..40
                ]);
                assert_eq!(
                    payload.next_payload(payload.size - 1),
                    Some(payload.size - 1..payload.size)
                );
            }
        }
    }
}
