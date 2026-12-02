//! Shared, non-mutating Space admission for native geometry members and raw rows.
//!
//! Coordinate factories can retain only row contexts while their builders own
//! payloads. Both routes feed the same incremental resolver before publication.

use crate::PyGeometry;
use crate::error::Result;
use crate::geometry::space::{ModelConstraint, Space, SpaceRequest, SpaceResolver};

/// Infer a complete context from already interpreted geometry values.
pub(crate) fn common_frame(items: &[PyGeometry], context: &str) -> Result<Space> {
    resolve_geometry_spaces(items, None, SpaceRequest::default(), context)
}

/// Resolve complete or partial context with model-aware member constraints.
/// A native column or parts view contributes its declared context even when
/// there are no present members.
pub(crate) fn resolve_geometry_spaces(
    items: &[PyGeometry],
    declared: Option<&Space>,
    request: SpaceRequest,
    context: &str,
) -> Result<Space> {
    let mut resolver = SpaceResolver::default();
    if let Some(space) = declared {
        resolver.push(space, ModelConstraint::Declared, 0, context)?;
    }
    for (index, geometry) in items.iter().enumerate() {
        resolver.push(
            &geometry.frame,
            ModelConstraint::of(geometry.shape.shape()),
            index,
            context,
        )?;
    }
    resolver.finish(request, context)
}
