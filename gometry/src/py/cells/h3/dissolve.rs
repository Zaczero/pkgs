use std::collections::hash_map::Entry;

use ahash::{HashMap, HashMapExt as _};

use crate::geometry::{CoordSeq, XY};
use crate::grid::cell::GridCell;
use crate::grid::cell_set;
use crate::grid::h3_boundary::{side_points, vertex_xy};
use crate::py::cells::coverage_ops::SortedCells;
use crate::py::cells::grid_outline::{full_spherical_outline, polygonize_spherical_outline};
use crate::py::cells::h3::{CellIndex, LatLng, VertexIndex};
use crate::py::cells::{CellArrayError, Point, Typed};

pub(crate) fn h3_dissolve(cells: Vec<CellIndex>) -> Result<Typed, CellArrayError> {
    // A cell SET dissolves to the same outline regardless of order or repeats,
    // so canonicalize to a set — the user shouldn't have to pre-deduplicate
    // (matching the set semantics of the cell-algebra ops).
    let resolution = cells
        .iter()
        .map(|cell| cell.resolution())
        .max()
        .ok_or_else(|| {
            CellArrayError::Geometry("to_polygon requires at least one cell".to_owned())
        })?;
    let cells = SortedCells::new(cells);
    let space = <CellIndex as GridCell>::geometry_space()?;
    // A coarse boundary is not the union of its children's boundaries. Retain
    // the finest original resolution before hierarchical set admission.
    let cells = if cells
        .as_slice()
        .iter()
        .any(|cell| cell.resolution() != resolution)
    {
        let expanded = cell_set::uncompact(cells.as_slice(), resolution.into())?;
        SortedCells::new(expanded.into_public_vec())
    } else {
        cells
    };
    let Some((outline, outside)) = exterior_outline(&cells)? else {
        return Ok(full_spherical_outline(space)?);
    };
    Ok(polygonize_spherical_outline(outline, outside, space)?)
}

fn exterior_outline(
    cells: &SortedCells<CellIndex>,
) -> Result<Option<(Vec<CoordSeq>, Point)>, CellArrayError> {
    let mut coordinates = CanonicalCoordinates::new(0);
    let mut outline = Vec::with_capacity(cells.as_slice().len().saturating_mul(2));
    let mut points = Vec::with_capacity(4);
    let mut exterior = Vec::with_capacity(6);
    let mut outside = None;
    for &cell in cells.as_slice() {
        exterior.clear();
        exterior.extend(
            cell.edges()
                .filter(|edge| cells.as_slice().binary_search(&edge.destination()).is_err()),
        );
        if exterior.is_empty() {
            continue;
        }
        if outside.is_none() {
            let neighbor = exterior
                .first()
                .expect("a nonempty exterior edge list has a first edge")
                .destination();
            let center = LatLng::from(neighbor);
            outside = Some(Point::new_raw_xy(center.lng(), center.lat()));
        }
        for (index, vertices) in cell.boundary_edges(|index| exterior.contains(&index)) {
            points.clear();
            let [start, end] = vertices;
            side_points(
                index,
                [coordinates.vertex(start)?, coordinates.vertex(end)?],
                &mut points,
            )?;
            outline.push(CoordSeq::try_from_xy(&points)?);
        }
    }
    if outline.is_empty() {
        return Ok(None);
    }
    let outside = outside.ok_or_else(|| {
        CellArrayError::Geometry("cell boundary has no exterior cell reference".to_owned())
    })?;
    Ok(Some((outline, outside)))
}

struct CanonicalCoordinates(HashMap<VertexIndex, XY>);

impl CanonicalCoordinates {
    fn new(capacity: usize) -> Self {
        Self(HashMap::with_capacity(capacity))
    }

    fn vertex(&mut self, vertex: VertexIndex) -> crate::error::Result<XY> {
        match self.0.entry(vertex) {
            Entry::Occupied(entry) => Ok(*entry.get()),
            Entry::Vacant(entry) => Ok(*entry.insert(vertex_xy(vertex)?)),
        }
    }
}
