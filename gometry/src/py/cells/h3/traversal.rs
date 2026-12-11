//! Fixed-resolution H3 traversal admission and verified final-output budgets.
//!
//! Finite graph consequences precede backend-width extraction. A speculative
//! fast prefix grants no output count until its traversal completes.

use std::collections::VecDeque;

use h3o::CellIndex;
use pyo3::prelude::*;

use crate::collections::{HashMap, HashSet, fast_hash_state};
use crate::grid::{CoverBudgetExceeded, ensure_cover_budget};
use crate::py::cells::coverage_ops::cover_budget_err;
use crate::py::errors::GeometryError;

/// A native-radius traversal or an already determined finite-domain outcome.
enum Radius {
    Steps(u32),
    Wide(u64),
    Complete,
}

impl Radius {
    /// `complete_at` is N-1 for a filled disk and N for an exact-distance ring.
    fn parse(value: &Bound<'_, PyAny>, complete_at: u64) -> PyResult<Self> {
        let integer = crate::py_index_object("H3 grid distance", value)?;
        if integer.lt(0)? {
            return Err(GeometryError::new_err(
                "H3 grid distance must be non-negative",
            ));
        }
        if integer.ge(complete_at)? {
            Ok(Self::Complete)
        } else {
            let steps: u64 = integer.extract()?;
            Ok(u32::try_from(steps).map_or(Self::Wide(steps), Self::Steps))
        }
    }
}

/// Return the filled disk, preflighting a proved complete graph by its actual size.
pub(super) fn disk(
    cell: CellIndex,
    radius: &Bound<'_, PyAny>,
    max_cells: Option<usize>,
) -> PyResult<Vec<CellIndex>> {
    let py = radius.py();
    let radius = Radius::parse(radius, cell.resolution().cell_count().wrapping_sub(1))?;
    py.detach(|| match radius {
        Radius::Complete => complete_disk(cell, max_cells),
        Radius::Wide(k) => wide_traversal(cell, k, false, max_cells),
        Radius::Steps(k) => {
            verified_cells(cell.grid_disk_fast(k), || cell.grid_disk_safe(k), max_cells)
        },
    })
    .map_err(cover_budget_err)
}

/// Return only exact-distance ring cells; radii at least N have no members.
pub(super) fn ring(
    cell: CellIndex,
    radius: &Bound<'_, PyAny>,
    max_cells: Option<usize>,
) -> PyResult<Vec<CellIndex>> {
    let py = radius.py();
    let radius = Radius::parse(radius, cell.resolution().cell_count())?;
    py.detach(|| match radius {
        Radius::Complete => Ok(Vec::new()),
        Radius::Wide(k) => wide_traversal(cell, k, true, max_cells),
        Radius::Steps(k) => verified_cells(
            cell.grid_ring_fast(k),
            || {
                cell.grid_disk_distances_safe(k)
                    .filter_map(move |(cell, distance)| (distance == k).then_some(cell))
            },
            max_cells,
        ),
    })
    .map_err(cover_budget_err)
}

/// Traverse exact graph layers when a finite radius exceeds h3o's u32 API.
fn wide_traversal(
    origin: CellIndex,
    radius: u64,
    ring: bool,
    max_cells: Option<usize>,
) -> Result<Vec<CellIndex>, CoverBudgetExceeded> {
    let mut seen = HashSet::with_hasher(fast_hash_state());
    let mut frontier = vec![origin];
    let mut output = Vec::new();
    seen.insert(origin);
    let mut distance = 0_u64;
    while !frontier.is_empty() {
        if !ring || distance == radius {
            for &cell in &frontier {
                ensure_cover_budget(output.len().saturating_add(1), max_cells)?;
                output.push(cell);
            }
        }
        if distance == radius {
            break;
        }
        let mut next = Vec::new();
        for cell in frontier {
            for neighbor in cell.edges().map(h3o::DirectedEdgeIndex::destination) {
                if seen.insert(neighbor) {
                    next.push(neighbor);
                }
            }
        }
        frontier = next;
        // Radius was admitted below the finite u64 cell population.
        distance = distance.wrapping_add(1);
    }
    Ok(output)
}

/// Failure of a limited-pair path, separated from its final output budget.
#[derive(Debug)]
pub(super) enum PathError {
    Local(h3o::error::LocalIjError),
    Budget(CoverBudgetExceeded),
}

pub(super) fn local_error(error: h3o::error::LocalIjError) -> PyErr {
    if matches!(error, h3o::error::LocalIjError::ResolutionMismatch) {
        GeometryError::new_err(error.to_string())
    } else {
        GeometryError::new_err(format!("H3 local traversal is unavailable: {error}"))
    }
}

impl From<PathError> for PyErr {
    fn from(error: PathError) -> Self {
        match error {
            PathError::Local(error) => local_error(error),
            PathError::Budget(error) => cover_budget_err(error),
        }
    }
}

/// Return exact paths for small graph neighborhoods and the whole base graph.
/// Other pairs use h3o's local-IJ path and retain its limitation on failure.
pub(super) fn path(
    origin: CellIndex,
    destination: CellIndex,
    max_cells: Option<usize>,
) -> Result<Vec<CellIndex>, PathError> {
    if origin.resolution() != destination.resolution() {
        return Err(PathError::Local(
            h3o::error::LocalIjError::ResolutionMismatch,
        ));
    }
    let local = origin.grid_path_cells(destination).and_then(|iterator| {
        let mut result = Vec::new();
        let mut count = 0_usize;
        for cell in iterator {
            let cell = cell?;
            count = count.saturating_add(1);
            if max_cells.is_none_or(|limit| count <= limit) {
                result.push(cell);
            }
        }
        Ok((result, count))
    });
    match local {
        Ok((result, count)) => {
            ensure_cover_budget(count, max_cells).map_err(PathError::Budget)?;
            Ok(result)
        },
        Err(error) => {
            let result = bounded_path(origin, destination).ok_or(PathError::Local(error))?;
            ensure_cover_budget(result.len(), max_cells).map_err(PathError::Budget)?;
            Ok(result)
        },
    }
}

/// Exact hop distance on the same limited-pair domain as [`path`].
pub(super) fn distance(
    origin: CellIndex,
    destination: CellIndex,
) -> Result<i32, h3o::error::LocalIjError> {
    if origin.resolution() != destination.resolution() {
        return Err(h3o::error::LocalIjError::ResolutionMismatch);
    }
    match origin.grid_distance(destination) {
        Ok(distance) => Ok(distance),
        Err(error) => {
            let path = bounded_path(origin, destination).ok_or(error)?;
            Ok(i32::try_from(path.len().wrapping_sub(1))
                .expect("the bounded H3 fallback has at most 122 cells"))
        },
    }
}

/// Find at most two hops at every resolution, or any path at resolution zero.
fn bounded_path(origin: CellIndex, destination: CellIndex) -> Option<Vec<CellIndex>> {
    if origin == destination {
        return Some(vec![origin]);
    }
    let neighbors: Vec<_> = origin
        .edges()
        .map(h3o::DirectedEdgeIndex::destination)
        .collect();
    if neighbors.contains(&destination) {
        return Some(vec![origin, destination]);
    }
    for &neighbor in &neighbors {
        if neighbor
            .edges()
            .any(|edge| edge.destination() == destination)
        {
            return Some(vec![origin, neighbor, destination]);
        }
    }
    if origin.resolution() != h3o::Resolution::Zero {
        return None;
    }
    let mut previous = HashMap::with_hasher(fast_hash_state());
    let mut queue = VecDeque::new();
    previous.insert(origin, origin);
    queue.push_back(origin);
    while let Some(cell) = queue.pop_front() {
        for neighbor in cell.edges().map(h3o::DirectedEdgeIndex::destination) {
            if let std::collections::hash_map::Entry::Vacant(entry) = previous.entry(neighbor) {
                entry.insert(cell);
                if neighbor == destination {
                    let mut path = vec![destination];
                    let mut current = destination;
                    while current != origin {
                        current = *previous
                            .get(&current)
                            .expect("each visited base cell has its predecessor");
                        path.push(current);
                    }
                    path.reverse();
                    return Some(path);
                }
                queue.push_back(neighbor);
            }
        }
    }
    None
}

fn complete_disk(
    cell: CellIndex,
    max_cells: Option<usize>,
) -> Result<Vec<CellIndex>, CoverBudgetExceeded> {
    let resolution = cell.resolution();
    let count = usize::try_from(resolution.cell_count())
        .expect("every H3 resolution population fits the supported 64-bit platforms");
    ensure_cover_budget(count, max_cells)?;
    let mut cells = Vec::with_capacity(count);
    cells.extend(CellIndex::base_cells().flat_map(|base| base.children(resolution)));
    Ok(cells)
}

/// Retire an invalid or over-budget speculative prefix before robust traversal.
fn verified_cells<F, R>(
    mut fast: F,
    robust: impl FnOnce() -> R,
    max_cells: Option<usize>,
) -> Result<Vec<CellIndex>, CoverBudgetExceeded>
where
    F: Iterator<Item = Option<CellIndex>>,
    R: Iterator<Item = CellIndex>,
{
    let mut cells = Vec::new();
    loop {
        match fast.next() {
            None => return Ok(cells),
            Some(Some(cell)) if max_cells.is_none_or(|limit| cells.len() < limit) => {
                cells.push(cell);
            },
            Some(_) => break,
        }
    }
    drop(fast);
    cells.clear();
    for cell in robust() {
        ensure_cover_budget(cells.len().saturating_add(1), max_cells)?;
        cells.push(cell);
    }
    Ok(cells)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_ij_failure_across_pentagon_has_an_exact_two_hop_path() {
        let origin = CellIndex::try_from(0x0870_8000_02FF_FFFF).unwrap();
        let destination = CellIndex::try_from(0x0870_8000_04FF_FFFF).unwrap();
        origin.grid_distance(destination).unwrap_err();
        let found = path(origin, destination, Some(3)).unwrap();
        assert_eq!(found.len(), 3);
        assert_eq!(found.first(), Some(&origin));
        assert_eq!(found.last(), Some(&destination));
        for pair in found.windows(2) {
            assert!(pair[0].edges().any(|edge| edge.destination() == pair[1]));
        }
        assert_eq!(distance(origin, destination).unwrap(), 2);
        assert!(matches!(
            path(origin, destination, Some(2)),
            Err(PathError::Budget(_))
        ));
    }

    #[test]
    fn base_cell_paths_match_an_independent_breadth_first_oracle() {
        for origin in CellIndex::base_cells() {
            let mut distances = HashMap::with_hasher(fast_hash_state());
            distances.insert(origin, 0_i32);
            let mut pending = VecDeque::from([origin]);
            while let Some(cell) = pending.pop_front() {
                let next_distance = distances[&cell] + 1;
                for next in cell.edges().map(h3o::DirectedEdgeIndex::destination) {
                    if let std::collections::hash_map::Entry::Vacant(entry) = distances.entry(next)
                    {
                        entry.insert(next_distance);
                        pending.push_back(next);
                    }
                }
            }
            assert_eq!(distances.len(), 122);
            for destination in CellIndex::base_cells() {
                let expected = *distances
                    .get(&destination)
                    .expect("oracle reaches each base cell");
                assert_eq!(distance(origin, destination).unwrap(), expected);
                let found = path(origin, destination, None).unwrap();
                assert_eq!(found.first(), Some(&origin));
                assert_eq!(found.last(), Some(&destination));
                assert_eq!(found.len(), usize::try_from(expected).unwrap() + 1);
                for pair in found.windows(2) {
                    assert!(pair[0].edges().any(|edge| edge.destination() == pair[1]));
                }
            }
        }
    }

    #[test]
    fn wide_layers_preserve_exact_ring_and_actual_disk_budget() {
        let origin = CellIndex::try_from(0x0800_3FFF_FFFF_FFFF).unwrap();
        let expected: HashSet<_> = origin
            .grid_disk_distances_safe(4)
            .filter_map(|(cell, distance)| (distance == 4).then_some(cell))
            .collect();
        let actual: HashSet<_> = wide_traversal(origin, 4, true, Some(18))
            .unwrap()
            .into_iter()
            .collect();
        assert_eq!(actual, expected);
        assert_eq!(actual.len(), 18);
        wide_traversal(origin, 4, true, Some(17)).unwrap_err();
        wide_traversal(origin, u64::from(u32::MAX) + 1, false, Some(1)).unwrap_err();
        assert!(
            wide_traversal(origin, u64::from(u32::MAX) + 1, true, Some(1))
                .unwrap()
                .is_empty()
        );
    }
}
