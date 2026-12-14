//! Structural cleanup of empty simple-feature members, without editing coordinates.

use super::{
    FastHashMap, GeometryCollection, GeometryErrorKind, GeometryKind, Result, Shape, ShapeOwnerKey,
};

#[derive(Clone)]
enum PartEdit {
    Keep,
    Drop,
    Replace(Shape),
}

impl PartEdit {
    fn retain(replacement: Option<Shape>) -> Self {
        replacement.map_or(Self::Drop, Self::Replace)
    }
}

impl Shape {
    /// Remove empty descendants of multipart geometries and collections.
    /// An unchanged shape returns `None`; if all members are removed, the
    /// replacement is a typed empty in the original axes.
    pub(crate) fn remove_empty_parts(&self) -> Result<Option<Self>> {
        if matches!(self, Self::Empty(..)) {
            return Ok(None);
        }
        Ok(match part_edit(self, &mut FastHashMap::default())? {
            PartEdit::Keep => None,
            PartEdit::Drop => Some(Self::typed_empty(GeometryKind::of(self), self.axes())),
            PartEdit::Replace(shape) => Some(shape),
        })
    }
}

fn part_edit(shape: &Shape, owners: &mut FastHashMap<ShapeOwnerKey, PartEdit>) -> Result<PartEdit> {
    Ok(match shape {
        Shape::Empty(..) => PartEdit::Drop,
        Shape::MultiPoint(points) if points.has_empty_members() => {
            PartEdit::retain(points.without_empty_members().map(Shape::MultiPoint))
        },
        Shape::MultiLineString(lines) if lines.has_empty_members() => {
            PartEdit::retain(lines.without_empty_members().map(Shape::MultiLineString))
        },
        Shape::MultiPolygon(polygons) if polygons.has_empty_members() => {
            PartEdit::retain(polygons.without_empty_members().map(Shape::MultiPolygon))
        },
        Shape::GeometryCollection(collection) => {
            // Collection depth is bounded on admission. Memoize the edit of a
            // shared owner, not its occurrence: every retained occurrence
            // still appears at its original place in its parent's sequence.
            let owner = collection
                .members_are_shared()
                .then(|| ShapeOwnerKey::new(collection.as_slice()));
            if let Some(edit) = owner.and_then(|key| owners.get(&key)) {
                return Ok(edit.clone());
            }
            let edit = collection_edit(collection, owners)?;
            if let Some(owner) = owner {
                owners.insert(owner, edit.clone());
            }
            edit
        },
        Shape::Extended(extended) => {
            return Err(GeometryErrorKind::curve_or_surface(
                "remove_empty_parts",
                extended.kind(),
            ));
        },
        Shape::Point(_)
        | Shape::LineString(_)
        | Shape::Polygon(_)
        | Shape::MultiPoint(_)
        | Shape::MultiLineString(_)
        | Shape::MultiPolygon(_) => PartEdit::Keep,
    })
}

fn collection_edit(
    collection: &GeometryCollection,
    owners: &mut FastHashMap<ShapeOwnerKey, PartEdit>,
) -> Result<PartEdit> {
    let mut members = None::<Vec<Shape>>;
    for (index, member) in collection.iter().enumerate() {
        let replacement = match part_edit(member, owners)? {
            PartEdit::Keep => {
                if let Some(members) = &mut members {
                    members.push(member.clone());
                }
                continue;
            },
            PartEdit::Drop => None,
            PartEdit::Replace(replacement) => Some(replacement),
        };
        members
            .get_or_insert_with(|| collection.iter().take(index).cloned().collect())
            .extend(replacement);
    }
    Ok(match members {
        None => PartEdit::Keep,
        Some(members) if members.is_empty() => PartEdit::Drop,
        Some(members) => PartEdit::Replace(Shape::GeometryCollection(
            collection.try_rebuild_members(members)?,
        )),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_child_is_cleaned_once_without_removing_any_occurrence() {
        let child = crate::io::parse_wkt("GEOMETRYCOLLECTION (POINT EMPTY, POINT (1 2))").unwrap();
        let input = Shape::geometry_collection(vec![child.clone(), child]).unwrap();
        let Shape::GeometryCollection(output) = input.remove_empty_parts().unwrap().unwrap() else {
            panic!("expected a collection");
        };
        let [
            Shape::GeometryCollection(first),
            Shape::GeometryCollection(second),
        ] = output.as_slice()
        else {
            panic!("expected both occurrences of the child collection");
        };
        assert_eq!(first.len(), 1);
        assert!(std::ptr::eq(first.as_slice(), second.as_slice()));
    }
}
