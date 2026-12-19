//! Physical ranges of already-selected member paths in an immutable image.

use super::*;
use crate::{MemberPath, MemberStep, SemanticImageRecords, Type};

impl LayoutStore {
    /// Resolve a selected subobject within its original root storage.
    ///
    /// `None` requires a memory operation (dereference), not a different member
    /// selection. Member identities and descriptor target types are checked
    /// against the retained image; no ordinal or name reconstruction is used.
    pub fn selected_member_range_image(
        &mut self,
        records: &SemanticImageRecords<'_>,
        path: &MemberPath,
        target: &TargetSpec,
    ) -> Result<Option<std::ops::Range<usize>>, LayoutError> {
        let invalid = |message: &str| LayoutError::UnsupportedType(message.to_owned());
        let root = self.layout_of_image(records, path.root(), target)?;
        let mut current = root;
        let mut offset = 0usize;
        for step in path.steps() {
            let origin = match step {
                MemberStep::DereferenceBase | MemberStep::Dereference { .. } => return Ok(None),
                MemberStep::Descriptor {
                    field,
                    target: field_type,
                } => {
                    let LayoutIdentity::Semantic(ty) = self
                        .get(current)
                        .expect("computed descriptor layout")
                        .identity
                    else {
                        return Ok(None);
                    };
                    let view = crate::descriptor_record_view_image(records, ty)
                        .map_err(|error| invalid(&error.to_string()))?
                        .ok_or_else(|| invalid("selected descriptor has no original record"))?;
                    let selected = view
                        .field_image(records, self, target, *field)
                        .map_err(|error| invalid(&error.to_string()))?
                        .ok_or_else(|| {
                            invalid("selected descriptor field lost its original identity")
                        })?;
                    if records.type_record(*field_type).as_deref() != Some(&selected.ty) {
                        return Err(invalid(
                            "selected descriptor field changed its original type",
                        ));
                    }
                    offset = offset
                        .checked_add(usize::try_from(selected.offset).map_err(|_| {
                            invalid("selected descriptor displacement exceeds host extent")
                        })?)
                        .ok_or_else(|| invalid("selected descriptor displacement overflows"))?;
                    current = self.layout_of_image(records, *field_type, target)?;
                    continue;
                },
                MemberStep::FixedElement(index) => {
                    let LayoutIdentity::Semantic(ty) =
                        self.get(current).expect("computed array layout").identity
                    else {
                        return Ok(None);
                    };
                    let mut record = records
                        .type_record(ty)
                        .ok_or(LayoutError::MissingType(ty))?;
                    while let Type::Distinct { underlying, .. } = record.as_ref() {
                        record = records
                            .type_record(*underlying)
                            .ok_or(LayoutError::MissingType(*underlying))?;
                    }
                    let Type::FixedArray { element, length } = record.as_ref() else {
                        return Err(invalid("selected fixed element has no array owner"));
                    };
                    if index >= length {
                        return Err(invalid("selected fixed element exceeds its array extent"));
                    }
                    let element = self.layout_of_image(records, *element, target)?;
                    let stride = self.get(element).expect("computed element layout").size;
                    let displacement = index
                        .checked_mul(stride)
                        .and_then(|value| usize::try_from(value).ok())
                        .ok_or_else(|| invalid("selected element displacement overflows"))?;
                    offset = offset
                        .checked_add(displacement)
                        .ok_or_else(|| invalid("selected element displacement overflows"))?;
                    current = element;
                    continue;
                },
                MemberStep::Member(member) => LayoutFieldOrigin::Member(*member),
                MemberStep::UnionTag => self
                    .get(current)
                    .expect("computed member layout")
                    .fields
                    .iter()
                    .find_map(|field| match field.origin {
                        LayoutFieldOrigin::UnionTag(_) => Some(field.origin),
                        _ => None,
                    })
                    .ok_or_else(|| invalid("selected member path lost its union tag"))?,
            };
            let field = self
                .get(current)
                .expect("computed member layout")
                .fields
                .iter()
                .find(|field| field.origin == origin)
                .ok_or_else(|| invalid("selected member identity has no layout field"))?;
            offset = offset
                .checked_add(
                    usize::try_from(field.offset)
                        .map_err(|_| invalid("selected member displacement exceeds host extent"))?,
                )
                .ok_or_else(|| invalid("selected member displacement overflows"))?;
            current = field.layout;
        }
        let width = usize::try_from(self.get(current).expect("computed selected layout").size)
            .map_err(|_| invalid("selected member extent exceeds host extent"))?;
        let end = offset
            .checked_add(width)
            .filter(|end| *end as u64 <= self.get(root).expect("computed root layout").size)
            .ok_or_else(|| invalid("selected member exceeds its root layout"))?;
        Ok(Some(offset..end))
    }
}
