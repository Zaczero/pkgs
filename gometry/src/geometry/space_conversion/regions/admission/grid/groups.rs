//! Rectangular source pieces across already-qualified continuous grid interfaces.
//!
//! Working strata remain the domain/common-bank authority. Their incidental
//! point/line partitions need not become separate mapped source walls when the
//! same reader and actual C0 interfaces permit one complete source rectangle.

use std::collections::BTreeSet;

use super::interfaces::WorkingInterfaces;
use crate::crs::{ForwardGridPartition, NativeInputAxis, NativeInputProduct, WorkingGridCell};
use crate::geometry::ExactRational;

/// One complete rectangle, retaining every issuing native working stratum.
pub(super) struct Group {
    /// Indices in this retained working-cell slice, not native partition cell IDs.
    pub(super) members: BTreeSet<usize>,
    /// Exact closed source-working rectangle in original input coordinates.
    pub(super) bounds: [ExactRational; 4],
    /// Complete union of native inputs, independent of map/bank authority.
    pub(super) product: NativeInputProduct,
    /// Same held partition's reader nomination, qualified separately from C0.
    pub(super) reader: Option<i32>,
}

impl Group {
    /// Merge whole row rectangles, then whole column rectangles.
    ///
    /// Exact source boundaries and native product unions must both agree.
    /// Reader identity only filters candidates; every shared interface must
    /// independently carry its producer's C0 fact. Two sorted sweeps avoid
    /// pairwise rectangle searches and never fill a missing or undefined cell.
    pub(super) fn coalesce(
        partition: &ForwardGridPartition<'_, '_>,
        cells: &[WorkingGridCell],
        interfaces: &WorkingInterfaces,
    ) -> Vec<Self> {
        let mut neighbors = vec![Vec::new(); cells.len()];
        for interface in &interfaces.joins {
            let [a, b] = interface.pieces;
            for (cell, neighbor) in [(a, b), (b, a)] {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "working interfaces and adjacency belong to the same retained cells"
                )]
                let adjacent = &mut neighbors[cell];
                adjacent.push((neighbor, interface.continuous));
            }
        }
        let mut groups = cells
            .iter()
            .enumerate()
            .map(|(index, cell)| Self {
                members: BTreeSet::from([index]),
                bounds: cell.bounds.clone(),
                product: cell.input_product(),
                reader: partition.working_cell(cell).reader,
            })
            .collect::<Vec<_>>();
        for axis in [NativeInputAxis::X, NativeInputAxis::Y] {
            groups.sort_unstable_by(|a, b| {
                let [[a_lower, _], [a_cross_lower, a_cross_upper]] =
                    axis.intervals(a.product.bounds());
                let [[b_lower, _], [b_cross_lower, b_cross_upper]] =
                    axis.intervals(b.product.bounds());
                a.reader
                    .cmp(&b.reader)
                    .then(key(*a_cross_lower).cmp(&key(*b_cross_lower)))
                    .then(key(*a_cross_upper).cmp(&key(*b_cross_upper)))
                    .then(a_lower.total_cmp(b_lower))
            });
            let mut joined = Vec::<Self>::with_capacity(groups.len());
            for next in groups {
                if let Some(previous) = joined.last_mut()
                    && previous.reader == next.reader
                    && {
                        let [[_, upper], [cross_lower, cross_upper]] =
                            axis.intervals(&previous.bounds);
                        let [[next_lower, _], [next_cross_lower, next_cross_upper]] =
                            axis.intervals(&next.bounds);
                        cross_lower == next_cross_lower
                            && cross_upper == next_cross_upper
                            && upper == next_lower
                    }
                    && let Some(product) = previous.product.join(next.product, axis)
                    && previous.continuous_with(&next, &neighbors)
                {
                    let [[_, next_upper], _] = axis.intervals(&next.bounds);
                    *axis.upper_mut(&mut previous.bounds) = next_upper.clone();
                    previous.product = product;
                    previous.members.extend(next.members);
                } else {
                    joined.push(next);
                }
            }
            groups = joined;
        }
        groups
    }

    /// Require actual contact and every supplied cross-boundary continuity fact.
    fn continuous_with(&self, other: &Self, neighbors: &[Vec<(usize, bool)>]) -> bool {
        let (small, large) = if self.members.len() <= other.members.len() {
            (self, other)
        } else {
            (other, self)
        };
        let mut contact = false;
        for &member in &small.members {
            #[expect(
                clippy::indexing_slicing,
                reason = "group members index the same working cells as the adjacency census"
            )]
            let adjacent = &neighbors[member];
            for &(neighbor, continuous) in adjacent {
                if large.members.contains(&neighbor) {
                    if !continuous {
                        return false;
                    }
                    contact = true;
                }
            }
        }
        contact
    }
}

/// Equality key for an already finite native endpoint, identifying signed zero.
// Native products identify both numeric zeros.
fn key(value: f64) -> u64 {
    if value == 0.0 { 0 } else { value.to_bits() }
}
