use super::{LayoutError, LayoutIdentity, LayoutStore, TargetSpec};
use crate::{PrimitiveType, SemanticImageRecords, Type, TypeGraph, TypeId};

impl LayoutStore {
    /// Only layout metadata is inspected here. This query never
    /// allocates program storage, creates a reference, or issues a value identity.
    pub fn requires_original_storage_image(
        &mut self,
        records: &SemanticImageRecords<'_>,
        ty: TypeId,
        target: &TargetSpec,
    ) -> Result<bool, LayoutError> {
        self.requires_original_storage_graph(&TypeGraph::Image(records), ty, target, 0)
    }

    pub fn requires_original_storage(
        &mut self,
        types: &crate::TypeInterner,
        aggregates: &crate::AggregateStore,
        ty: TypeId,
        target: &TargetSpec,
    ) -> Result<bool, LayoutError> {
        self.requires_original_storage_graph(
            &TypeGraph::Stores { types, aggregates },
            ty,
            target,
            0,
        )
    }

    fn requires_original_storage_graph(
        &mut self,
        graph: &TypeGraph<'_>,
        ty: TypeId,
        target: &TargetSpec,
        depth: usize,
    ) -> Result<bool, LayoutError> {
        if depth > crate::MAX_TYPE_NESTING {
            return Err(LayoutError::TypeNestingLimit);
        }
        let record = graph.type_record(ty).ok_or(LayoutError::MissingType(ty))?;
        match record.as_ref() {
            Type::UntypedInteger | Type::UntypedFloat | Type::Null => return Ok(false),
            Type::Primitive(
                PrimitiveType::String
                | PrimitiveType::Any
                | PrimitiveType::Code
                | PrimitiveType::CodeNode,
            )
            | Type::ArrayView { .. }
            | Type::ResizableArray { .. } => return Ok(true),
            Type::Primitive(_) | Type::Pointer { .. } | Type::Procedure { .. } => return Ok(false),
            Type::FixedArray { length: 0, .. } => return Ok(false),
            Type::FixedArray { element, .. }
            | Type::Distinct {
                underlying: element,
                ..
            } => {
                return self.requires_original_storage_graph(graph, *element, target, depth + 1);
            },
            _ => {},
        }
        let id = self.layout_of_graph(graph, ty, target)?;
        self.layout_requires_original_storage(graph, id, target, depth)
    }

    fn layout_requires_original_storage(
        &mut self,
        graph: &TypeGraph<'_>,
        id: super::LayoutId,
        target: &TargetSpec,
        depth: usize,
    ) -> Result<bool, LayoutError> {
        if depth > crate::MAX_TYPE_NESTING {
            return Err(LayoutError::TypeNestingLimit);
        }
        let layout = self.get(id).expect("computed original layout");
        let size = layout.size;
        let field_count = layout.fields.len();
        let identity = layout.identity.clone();
        if size == 0 {
            return Ok(false);
        }
        if let LayoutIdentity::Semantic(ty) = identity {
            let record = graph.type_record(ty).ok_or(LayoutError::MissingType(ty))?;
            match record.as_ref() {
                Type::Primitive(
                    PrimitiveType::String
                    | PrimitiveType::Any
                    | PrimitiveType::Code
                    | PrimitiveType::CodeNode,
                )
                | Type::ArrayView { .. }
                | Type::ResizableArray { .. } => return Ok(true),
                Type::FixedArray { element, .. }
                | Type::Distinct {
                    underlying: element,
                    ..
                } => {
                    return self.requires_original_storage_graph(
                        graph,
                        *element,
                        target,
                        depth + 1,
                    );
                },
                _ => {},
            }
        }
        let mut covered = 0;
        let mut physical = false;
        for index in 0..field_count {
            let field = &self.get(id).expect("computed original layout").fields[index];
            if !matches!(field.role, super::LayoutFieldRole::Physical { .. }) {
                continue;
            }
            physical = true;
            let child = field.layout;
            let offset = field.offset;
            if field.role.overlay_group().is_some()
                || self.layout_requires_original_storage(graph, child, target, depth + 1)?
            {
                return Ok(true);
            }
            let extent = self.get(child).expect("computed field layout").size;
            if offset.checked_add(extent).is_none_or(|end| end > size) {
                return Ok(true);
            }
            covered += extent;
        }
        // Ordinary physical fields do not overlap; explicit overlays were
        // admitted above as significant storage rather than typed fields.
        Ok(physical && covered != size)
    }
}
