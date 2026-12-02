//! Compact occurrence traversal of immutable collection DAGs.
//!
//! Collection owners are discovered in child-before-parent order. Reverse
//! traversal transports occurrence counts or parity to children. A final depth-first
//! walk visits leaves in first-occurrence order. Shared storage changes traversal
//! cost without changing the logical number of source records.

use crate::collections::{HashMap, HashMapExt as _};
use crate::error::Result;
use crate::geometry::tessellation::exact::ExactDyadic;
use crate::geometry::{Shape, ShapeOwnerKey};
use crate::work::{Unmetered, Work};

/// A collection waiting for discovery or for its children to finish.
enum Pending<'a> {
    Enter(&'a [Shape]),
    Finish(&'a [Shape]),
}

/// Visit each stored non-collection member with its logical occurrence count.
///
/// Separately stored member slots remain separate visits, even when their
/// coordinates share storage. Repeated references to one collection owner
/// instead contribute to its weight. The callback borrows that weight only
/// for the visit; consumers retaining it clone the exact integer.
///
/// Work and scratch follow stored collection owners and child references,
/// rather than the expanded occurrence count. A non-collection root visits
/// directly without allocating traversal state.
pub(crate) fn for_each_weighted_leaf(
    shape: &Shape,
    mut visit: impl FnMut(&Shape, &ExactDyadic) -> Result<()>,
) -> Result<()> {
    for_each_weighted_leaf_with_work(shape, &mut Unmetered, |leaf, count, _| visit(leaf, count))
}

/// Meter the same stored-owner traversal before admitting its scratch.
pub(crate) fn for_each_weighted_leaf_with_work<W: Work>(
    shape: &Shape,
    work: &mut W,
    visit: impl FnMut(&Shape, &ExactDyadic, &mut W) -> Result<()>,
) -> Result<()> {
    for_each_counted_leaf(shape, work, visit)
}

/// Visit each stored leaf with its occurrence parity, keeping even-count
/// occupied support and charging before traversal scratch grows.
pub(crate) fn for_each_parity_leaf_with_work<W: Work>(
    shape: &Shape,
    work: &mut W,
    mut visit: impl FnMut(&Shape, bool, &mut W) -> Result<()>,
) -> Result<()> {
    for_each_counted_leaf(shape, work, |leaf, &odd, work| visit(leaf, odd, work))
}

/// Additive occurrence summaries transported through the same owner DAG.
trait OccurrenceCount: Clone {
    fn no_occurrences() -> Self;
    fn single_occurrence() -> Self;
    fn add(&mut self, other: &Self, work: &mut impl Work) -> Result<()>;
}

impl OccurrenceCount for ExactDyadic {
    fn no_occurrences() -> Self {
        Self::zero()
    }

    fn single_occurrence() -> Self {
        Self::one()
    }

    fn add(&mut self, other: &Self, work: &mut impl Work) -> Result<()> {
        *self = Self::try_add_refs_with_work(self, other, work)?;
        Ok(())
    }
}

impl OccurrenceCount for bool {
    fn no_occurrences() -> Self {
        false
    }

    fn single_occurrence() -> Self {
        true
    }

    fn add(&mut self, other: &Self, _work: &mut impl Work) -> Result<()> {
        *self ^= *other;
        Ok(())
    }
}

fn for_each_counted_leaf<C: OccurrenceCount, W: Work>(
    shape: &Shape,
    work: &mut W,
    mut visit: impl FnMut(&Shape, &C, &mut W) -> Result<()>,
) -> Result<()> {
    let Shape::GeometryCollection(root) = shape else {
        return visit(shape, &C::single_occurrence(), work);
    };
    work.charge_into_error(1)?;
    let mut complete = HashMap::new();
    let mut collections = Vec::new();
    {
        let mut pending = vec![Pending::Enter(root.as_slice())];
        while let Some(next) = pending.pop() {
            match next {
                Pending::Enter(members) => {
                    let key = ShapeOwnerKey::new(members);
                    if complete.contains_key(&key) {
                        continue;
                    }
                    // Admit owner scratch, then cover its references in discovery,
                    // weight transport and first-occurrence traversal.
                    work.charge_into_error(1)?;
                    work.charge_product_into_error(members.len(), 3)?;
                    pending.push(Pending::Finish(members));
                    for member in members.iter().rev() {
                        if let Shape::GeometryCollection(child) = member {
                            pending.push(Pending::Enter(child.as_slice()));
                        }
                    }
                },
                Pending::Finish(members) => {
                    // Shape ownership is immutable and acyclic. Depth-first
                    // discovery completes a shared child before a sibling can
                    // encounter that child again.
                    complete.insert(ShapeOwnerKey::new(members), collections.len());
                    collections.push(members);
                },
            }
        }
    }
    let mut weights = vec![C::no_occurrences(); collections.len()];
    *weights
        .last_mut()
        .expect("the root collection was discovered") = C::single_occurrence();
    for (parent, members) in collections.iter().enumerate().rev() {
        let (children, current) = weights.split_at_mut(parent);
        let weight = current.first().expect("parent owns its weight");
        for member in *members {
            if let Shape::GeometryCollection(child) = member {
                let child = complete
                    .get(&ShapeOwnerKey::new(child.as_slice()))
                    .copied()
                    .expect("every child collection was discovered");
                let accumulated = children
                    .get_mut(child)
                    .expect("child collection precedes its parent");
                accumulated.add(weight, work)?;
            }
        }
    }
    // Weight propagation follows dependencies, but source ordering follows the
    // original walk. Consuming the owner directory suppresses repeated owners
    // without a second visited set.
    drop(collections);
    let root_owner = complete
        .remove(&ShapeOwnerKey::new(root.as_slice()))
        .expect("the root collection was discovered");
    let mut pending = vec![(root.iter(), root_owner)];
    while let Some((members, parent)) = pending.last_mut() {
        let Some(member) = members.next() else {
            pending.pop();
            continue;
        };
        match member {
            Shape::GeometryCollection(children) => {
                if let Some(owner) = complete.remove(&ShapeOwnerKey::new(children.as_slice())) {
                    pending.push((children.iter(), owner));
                }
            },
            leaf @ (Shape::Point(_)
            | Shape::MultiPoint(_)
            | Shape::LineString(_)
            | Shape::MultiLineString(_)
            | Shape::Polygon(_)
            | Shape::MultiPolygon(_)
            | Shape::Empty(..)) => {
                visit(
                    leaf,
                    weights.get(*parent).expect("the leaf retains its parent"),
                    work,
                )?;
            },
            crate::geometry::Shape::Extended(extended) => {
                return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                    "this operation",
                    extended.kind(),
                ));
            },
        }
    }
    Ok(())
}
