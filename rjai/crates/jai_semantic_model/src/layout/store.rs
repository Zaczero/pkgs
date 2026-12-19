use std::sync::Arc;

use jai_base::{HashMap, HashSet};

use super::{Layout, LayoutError, LayoutId, LayoutIdentity, Shape, TargetSpec};
use crate::{
    AggregateStore, SemanticConstruction, SemanticImageRecords, SemanticRecords, TypeGraph, TypeId,
    TypeInterner,
};

/// A completed subtree is reusable only when its longest path still fits at
/// the new use site. Replay a too-deep path to retain its member diagnostic.
#[derive(Clone, Copy, Debug)]
struct CompletedLayout {
    id: LayoutId,
    height: usize,
}

#[derive(Default)]
pub(super) struct LayoutPath {
    active: HashSet<TypeId>,
    heights: Vec<usize>,
}

#[derive(Clone, Debug)]
struct RawObservation {
    types: crate::record_slots::SlotSnapshot<Arc<crate::Type>>,
    aggregates: crate::record_slots::SlotSnapshot<Arc<crate::AggregateDef>>,
    target: TargetSpec,
}

#[derive(Clone, Debug, Default)]
pub struct LayoutStore {
    #[cfg(test)]
    pub(crate) compute_visits: usize,
    layouts: Vec<Layout>,
    // Published rows outlive individual observations. Their shapes may be
    // reused after validation, but their existence does not grant a layout.
    published: HashMap<TargetSpec, HashMap<LayoutIdentity, LayoutId>>,
    completed: HashMap<TypeId, CompletedLayout>,
    raw_observation: Option<RawObservation>,
}

impl LayoutStore {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn get(&self, id: LayoutId) -> Option<&Layout> {
        self.layouts.get(id.0 as usize)
    }
    pub fn identity(&self, id: LayoutId) -> Option<&LayoutIdentity> {
        self.get(id).map(|layout| &layout.identity)
    }
    /// Return a semantic child identity in O(1). Physical descriptor leaves do
    /// not have a source type and therefore deliberately return `None`.
    pub fn type_of(&self, id: LayoutId) -> Option<TypeId> {
        match self.identity(id)? {
            LayoutIdentity::Semantic(ty) => Some(*ty),
            _ => None,
        }
    }
    pub fn len(&self) -> usize {
        self.layouts.len()
    }
    pub fn is_empty(&self) -> bool {
        self.layouts.is_empty()
    }

    pub fn verify(&self) -> Result<(), String> {
        for (index, layout) in self.layouts.iter().enumerate() {
            if layout.id != LayoutId(index as u32) {
                return Err(format!("layout {index} has a non-canonical id"));
            }
            if layout.align == 0 || !layout.align.is_power_of_two() {
                return Err(format!(
                    "layout {index} has invalid alignment {}",
                    layout.align
                ));
            }
            if layout.size % layout.align != 0 {
                return Err(format!("layout {index} size is not aligned"));
            }
            match &layout.identity {
                LayoutIdentity::Pointer
                    if (layout.size, layout.align)
                        != (layout.target.pointer_size(), layout.target.pointer_align()) =>
                {
                    return Err(format!(
                        "layout {index} pointer leaf has the wrong target shape"
                    ));
                },
                LayoutIdentity::TargetInteger
                    if (layout.size, layout.align)
                        != (layout.target.int_size(), layout.target.int_size()) =>
                {
                    return Err(format!(
                        "layout {index} target-integer leaf has the wrong target shape"
                    ));
                },
                LayoutIdentity::Pointer | LayoutIdentity::TargetInteger
                    if !layout.fields.is_empty() =>
                {
                    return Err(format!(
                        "layout {index} physical leaf unexpectedly has fields"
                    ));
                },
                LayoutIdentity::PhysicalAggregate(_) if layout.fields.is_empty() => {
                    return Err(format!("layout {index} physical aggregate has no fields"));
                },
                _ => {},
            }
            for field in &layout.fields {
                let Some(child) = self.get(field.layout) else {
                    return Err(format!(
                        "layout {index} field {} references missing layout {}",
                        field.name, field.layout.0
                    ));
                };
                let end = field
                    .offset
                    .checked_add(child.size)
                    .ok_or_else(|| format!("layout {index} field {} overflows", field.name))?;
                if end > layout.size {
                    return Err(format!(
                        "layout {index} field {} is out of bounds",
                        field.name
                    ));
                }
                if let Some(group) = field.role.overlay_group()
                    && group
                        .offset
                        .checked_add(group.size)
                        .is_none_or(|end| end > layout.size)
                {
                    return Err(format!(
                        "layout {index} field {} has an invalid overlay group",
                        field.name
                    ));
                }
            }
        }
        Ok(())
    }

    pub fn layout_of(
        &mut self,
        types: &TypeInterner,
        aggregates: &AggregateStore,
        ty: TypeId,
        target: &TargetSpec,
    ) -> Result<LayoutId, LayoutError> {
        self.layout_of_graph(&TypeGraph::Stores { types, aggregates }, ty, target)
    }

    pub fn layout_of_records(
        &mut self,
        records: &SemanticRecords<'_>,
        ty: TypeId,
        target: &TargetSpec,
    ) -> Result<LayoutId, LayoutError> {
        self.layout_of_graph(&TypeGraph::Records(records), ty, target)
    }

    pub fn layout_of_image(
        &mut self,
        records: &SemanticImageRecords<'_>,
        ty: TypeId,
        target: &TargetSpec,
    ) -> Result<LayoutId, LayoutError> {
        self.layout_of_graph(&TypeGraph::Image(records), ty, target)
    }

    pub fn layout_of_source_body(
        &mut self,
        source: &crate::SourceBodyRecords<'_>,
        ty: TypeId,
        target: &TargetSpec,
    ) -> Result<LayoutId, LayoutError> {
        self.layout_of_graph(&TypeGraph::SourceBody(source), ty, target)
    }

    pub fn layout_of_construction(
        &mut self,
        construction: &SemanticConstruction<'_>,
        ty: TypeId,
        target: &TargetSpec,
    ) -> Result<LayoutId, LayoutError> {
        self.layout_of_graph(&TypeGraph::Construction(construction), ty, target)
    }

    pub(crate) fn layout_of_graph(
        &mut self,
        graph: &TypeGraph<'_>,
        ty: TypeId,
        target: &TargetSpec,
    ) -> Result<LayoutId, LayoutError> {
        self.begin_observation(graph, target);
        self.layout_in_observation(graph, ty, target)
    }

    /// Continue a single demand, with the same pinned graph and target.
    /// Independent queries must start a new observation to issue read evidence.
    pub(crate) fn layout_in_observation(
        &mut self,
        graph: &TypeGraph<'_>,
        ty: TypeId,
        target: &TargetSpec,
    ) -> Result<LayoutId, LayoutError> {
        self.resolve(graph, ty, target, &mut LayoutPath::default())
            .map_err(|error| graph.at_demand(error, ty))
    }

    pub(super) fn completed_layout(&self, ty: TypeId) -> Option<&Layout> {
        self.get(self.completed.get(&ty)?.id)
    }

    pub(super) fn begin_observation(&mut self, graph: &TypeGraph<'_>, target: &TargetSpec) {
        // Unlike raw immutable stores, record capabilities issue demand evidence
        // as a side effect of reading. Never reuse their proofs across queries.
        self.raw_observation = match graph {
            TypeGraph::Stores { types, aggregates } => {
                if self.raw_observation.as_ref().is_some_and(|prior| {
                    prior.target == *target
                        && types.records().matches_snapshot(&prior.types)
                        && aggregates.records().matches_snapshot(&prior.aggregates)
                }) {
                    return;
                }
                Some(RawObservation {
                    types: types.records().snapshot(),
                    aggregates: aggregates.records().snapshot(),
                    target: *target,
                })
            },
            _ => None,
        };
        self.completed.clear();
    }

    pub(super) fn resolve(
        &mut self,
        graph: &TypeGraph<'_>,
        ty: TypeId,
        target: &TargetSpec,
        path: &mut LayoutPath,
    ) -> Result<LayoutId, LayoutError> {
        let depth = path.heights.len();
        if depth > crate::MAX_TYPE_NESTING {
            return Err(LayoutError::TypeNestingLimit);
        }
        let completed = if let Some(&cached) = self.completed.get(&ty)
            && depth + cached.height <= crate::MAX_TYPE_NESTING
        {
            cached
        } else {
            if !path.active.insert(ty) {
                return Err(LayoutError::RecursiveType(ty));
            }
            path.heights.push(0);
            let shape = self.compute(graph, ty, target, path)?;
            path.active.remove(&ty);
            let height = path.heights.pop().expect("current type is active");
            let id = self.publish_semantic(ty, target, shape);
            let completed = CompletedLayout { id, height };
            self.completed.insert(ty, completed);
            completed
        };
        if let Some(parent) = path.heights.last_mut() {
            *parent = (*parent).max(1 + completed.height);
        }
        Ok(completed.id)
    }

    fn publish_semantic(&mut self, ty: TypeId, target: &TargetSpec, shape: Shape) -> LayoutId {
        let identity = LayoutIdentity::Semantic(ty);
        let rows = self.published.entry(*target).or_default();
        if let Some(&id) = rows.get(&identity) {
            let old = &self.layouts[id.0 as usize];
            if old.size == shape.size && old.align == shape.align && old.fields == shape.fields {
                return id;
            }
        }
        let id = LayoutId(self.layouts.len() as u32);
        rows.insert(identity.clone(), id);
        self.layouts.push(Layout {
            id,
            identity,
            size: shape.size,
            align: shape.align,
            fields: shape.fields,
            target: *target,
        });
        id
    }

    // For a fixed target each compiler-owned identity has exactly one shape.
    pub(super) fn physical(
        &mut self,
        target: &TargetSpec,
        identity: LayoutIdentity,
        shape: impl FnOnce() -> Shape,
    ) -> LayoutId {
        let rows = self.published.entry(*target).or_default();
        *rows.entry(identity.clone()).or_insert_with(|| {
            let id = LayoutId(self.layouts.len() as u32);
            let shape = shape();
            self.layouts.push(Layout {
                id,
                identity,
                size: shape.size,
                align: shape.align,
                fields: shape.fields,
                target: *target,
            });
            id
        })
    }

    pub(super) fn inherit_shape(
        &mut self,
        graph: &TypeGraph<'_>,
        ty: TypeId,
        target: &TargetSpec,
        path: &mut LayoutPath,
    ) -> Result<Shape, LayoutError> {
        let id = self.resolve(graph, ty, target, path)?;
        let child = &self.layouts[id.0 as usize];
        Ok(Shape {
            size: child.size,
            align: child.align,
            fields: child.fields.clone(),
        })
    }
}
