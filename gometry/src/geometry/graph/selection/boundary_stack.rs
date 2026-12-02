//! Split selected boundary walks at repeated native sites without losing dart order.

use super::CellWalk;
use crate::work::{Work, WorkResult};

/// The unclosed path and the last departure from each site on that path.
/// The caller traverses a single admitted topology with one site namespace.
pub(super) struct BoundaryStack {
    darts: Vec<u32>,
    positions: Vec<usize>,
}

impl BoundaryStack {
    const ABSENT: usize = usize::MAX;

    /// Reserve one position per native site; the path grows with the walk.
    pub(super) fn new(node_count: usize) -> Self {
        Self {
            darts: Vec::new(),
            positions: vec![Self::ABSENT; node_count],
        }
    }

    /// Append a departure. If its site was already on the path, emit the
    /// completed suffix first and leave its departure site on the new path.
    pub(super) fn visit<E: Fn(u32) -> u32, W: Work>(
        &mut self,
        dart: u32,
        endpoint: &E,
        work: &mut W,
    ) -> WorkResult<W, Option<CellWalk>> {
        let node = endpoint(dart);
        let position = *Self::position(&mut self.positions, node);
        let closed = if position == Self::ABSENT {
            None
        } else {
            let closed = self.copy_cycle(position, work)?;
            for old in self.darts.drain(position..) {
                *Self::position(&mut self.positions, endpoint(old)) = Self::ABSENT;
            }
            Some(closed)
        };
        *Self::position(&mut self.positions, node) = self.darts.len();
        self.darts.push(dart);
        Ok(closed)
    }

    /// Publish the remaining cycle at the seed and reset scratch for the next walk.
    pub(super) fn close<E: Fn(u32) -> u32, W: Work>(
        &mut self,
        start: u32,
        endpoint: &E,
        work: &mut W,
    ) -> WorkResult<W, CellWalk> {
        let position = *Self::position(&mut self.positions, endpoint(start));
        let closed = self.copy_cycle(position, work)?;
        work.charge_product(self.darts.len(), 1)?;
        for old in self.darts.drain(..) {
            *Self::position(&mut self.positions, endpoint(old)) = Self::ABSENT;
        }
        Ok(closed)
    }

    fn copy_cycle<W: Work>(&self, position: usize, work: &mut W) -> WorkResult<W, CellWalk> {
        // A retained site always indexes one departure in this same stack.
        let (_, suffix) = self.darts.split_at(position);
        work.charge_product(suffix.len(), 2)?;
        Ok(CellWalk::from_darts(suffix.to_vec()))
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "departures name sites of the topology that sized this table"
    )]
    const fn position(positions: &mut [usize], node: u32) -> &mut usize {
        &mut positions[node as usize]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::work::Unmetered;

    #[test]
    fn repeated_site_closes_suffix_and_preserves_seed_order_after_reset() {
        let mut stack = BoundaryStack::new(4);
        let endpoint = |dart| match dart {
            0 => 0,
            1 | 3 => 1,
            2 => 2,
            4 => 3,
            _ => unreachable!("fixture dart"),
        };
        for dart in [0, 1, 2] {
            assert!(
                stack
                    .visit(dart, &endpoint, &mut Unmetered)
                    .unwrap()
                    .is_none()
            );
        }
        let pinch = stack.visit(3, &endpoint, &mut Unmetered).unwrap().unwrap();
        assert_eq!(pinch.darts(), [1, 2]);
        assert!(stack.visit(4, &endpoint, &mut Unmetered).unwrap().is_none());
        let seed = stack.close(0, &endpoint, &mut Unmetered).unwrap();
        assert_eq!(seed.darts(), [0, 3, 4]);
        for dart in [3, 2] {
            assert!(
                stack
                    .visit(dart, &endpoint, &mut Unmetered)
                    .unwrap()
                    .is_none()
            );
        }
        let reused = stack.close(3, &endpoint, &mut Unmetered).unwrap();
        assert_eq!(reused.darts(), [3, 2]);
    }
}
