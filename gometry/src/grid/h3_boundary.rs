//! Shared coordinate publication for H3's topological corners and sides.

use h3o::{CellIndex, DirectedEdgeIndex, ProjectionSeed, VertexIndex};

use crate::error::Result;
use crate::geometry::{CoordSeq, GeometryErrorKind, LineSeq, Shape, XY};
use crate::grid::spherical_arc::h3_boundary_point;

fn canonical_xy(seed: ProjectionSeed) -> Result<XY> {
    h3_boundary_point(seed)
        .map(XY::from)
        .ok_or_else(|| GeometryErrorKind::unrepresentable_output("H3 boundary coordinate"))
}

pub(crate) fn vertex_xy(vertex: VertexIndex) -> Result<XY> {
    canonical_xy(vertex.projection_seed())
}

/// Visit the published cell's interior-left boundary without a closing point.
pub(crate) fn visit_cell_boundary(
    cell: CellIndex,
    mut visit: impl FnMut(XY) -> Result<()>,
) -> Result<()> {
    for (edge, [start, _]) in cell.boundary_edges(|_| true) {
        visit(vertex_xy(start)?)?;
        if let Some(insertion) = side_insertion(edge)? {
            visit(insertion)?;
        }
    }
    Ok(())
}

/// Write one directed side using its already resolved topological corners.
///
/// Both directions receive the same face-crossing vertex. The lower cell
/// supplies that insertion; neither cell reprojects its own spelling.
pub(crate) fn side_points(
    edge: DirectedEdgeIndex,
    [start, end]: [XY; 2],
    output: &mut Vec<XY>,
) -> Result<()> {
    let insertion = side_insertion(edge)?;
    output.push(start);
    output.extend(insertion);
    output.push(end);
    Ok(())
}

/// Resolve the optional shared Class-III face-crossing coordinate.
pub(crate) fn side_insertion(edge: DirectedEdgeIndex) -> Result<Option<XY>> {
    if edge.origin().resolution().is_class3() {
        let (origin, destination) = edge.cells();
        let owner = if origin > destination {
            edge.reverse()
        } else {
            edge
        };
        return owner.insertion_seed().map(canonical_xy).transpose();
    }
    Ok(None)
}

pub(crate) fn edge_shape(edge: DirectedEdgeIndex) -> Result<Shape> {
    let (_, [start, end]) = edge
        .origin()
        .boundary_edges(|candidate| candidate == edge)
        .next()
        .expect("an H3 directed edge belongs to its origin");
    let mut points = Vec::with_capacity(3);
    side_points(edge, [vertex_xy(start)?, vertex_xy(end)?], &mut points)?;
    Ok(Shape::LineString(LineSeq::from_proven(
        CoordSeq::try_from_xy(&points)?,
    )))
}
