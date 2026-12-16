//! Incremental Space admission for constructors with native geometry members.

use crate::PyGeometry;
use crate::error::{BatchError, BatchResult, Result};
use crate::geometry::space::{ModelConstraint, Space, SpaceRequest, SpaceResolver};

/// Even an empty native column or parts view contributes its declared Space.
pub(crate) fn member_resolver(
    request: SpaceRequest,
    declared: Option<&Space>,
    context: &str,
) -> Result<SpaceResolver> {
    let mut resolver = SpaceResolver::from(request);
    if let Some(space) = declared {
        resolver.push(space, ModelConstraint::Declared, 0, context)?;
    }
    Ok(resolver)
}

/// Reject conflicting native members before advancing the source. Bare
/// coordinates count toward the logical row but contribute no constraints.
pub(crate) fn admit_member(
    resolver: &mut SpaceResolver,
    geometry: &PyGeometry,
    row: usize,
    context: &str,
) -> BatchResult<()> {
    resolver
        .push(
            &geometry.frame,
            ModelConstraint::of(geometry.shape.shape()),
            row,
            context,
        )
        .map_err(|error| BatchError::Row { row, error })
}
