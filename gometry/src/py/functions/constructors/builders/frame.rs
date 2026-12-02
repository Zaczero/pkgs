use super::{PyGeometry, PyResult, Shape, Space};
use crate::geometry::space::{ModelConstraint, SpaceRequest, SpaceResolver};

pub(super) fn geometry_from_source(
    shape: Shape,
    source: &Space,
    request: SpaceRequest,
) -> PyResult<PyGeometry> {
    let mut resolver = SpaceResolver::default();
    resolver.push(
        source,
        ModelConstraint::of(&shape),
        0,
        "geometry construction",
    )?;
    let frame = resolver.finish(request, "geometry construction")?;
    Ok(PyGeometry::with_frame(shape, frame))
}
