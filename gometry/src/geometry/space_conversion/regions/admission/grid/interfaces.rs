//! Local interfaces and shared contact alignment of native source-working cells.
//!
//! Native input intervals name source-side adjacency without pairwise rectangle
//! scans. Continuity remains the held partition's local trace fact; equality of
//! coordinates or reader IDs never supplies it.

use std::collections::BTreeMap;

use super::super::super::source_view::InterfaceAxis;
use crate::crs::{ForwardGridPartition, WorkingGridCell};
use crate::error::Result;
use crate::geometry::ExactRational;
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::topology::ExactChartPoint;

/// One local interface in the canonical working-cell sequence.
pub(super) struct Interface {
    pub(super) pieces: [usize; 2],
    pub(super) axis: InterfaceAxis,
    pub(super) coordinate: ExactRational,
    pub(super) limits: [ExactRational; 2],
    pub(super) continuous: bool,
}

/// Adjacency and continuity before complete source rectangles are coalesced.
pub(super) struct WorkingInterfaces {
    pub(super) joins: Vec<Interface>,
    cell_count: usize,
}

/// Exact shared source contacts of the retained rectangles, ready for sewing.
pub(super) struct Interfaces {
    pub(super) joins: Vec<Interface>,
    pub(super) alignment: Vec<Vec<ExactChartPoint>>,
}

/// A positive source interval along one rectangle side, in native input order.
struct Side {
    piece: usize,
    lower: u64,
    upper: u64,
}

impl WorkingInterfaces {
    /// Retain only external contacts of the complete coalesced source rectangles.
    ///
    /// Adjacent intervals with the same producer fact share one schedule. Internal
    /// stratum endpoints are not source events and must not create zero-length
    /// mapped spans after a genuine C0 interface has disappeared.
    pub(super) fn coalesced(self, groups: &[super::groups::Group]) -> Result<Interfaces> {
        let mut owners = vec![usize::MAX; self.cell_count];
        for (group, rectangle) in groups.iter().enumerate() {
            for &member in &rectangle.members {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "group members are issued by this working cell census"
                )]
                let owner = &mut owners[member];
                *owner = group;
            }
        }
        let mut joins = self
            .joins
            .into_iter()
            .filter_map(|mut interface| {
                #[expect(clippy::indexing_slicing, reason = "an inspected interface names the working cells that were assigned group owners")]
                let [left, right] = interface.pieces.map(|piece| owners[piece]);
                interface.pieces = [left, right];
                (left != right).then_some(interface)
            })
            .collect::<Vec<_>>();
        try_sort_by(&mut joins, |a, b| {
            Ok(a.pieces
                .cmp(&b.pieces)
                .then(a.axis.cmp(&b.axis))
                .then(a.continuous.cmp(&b.continuous))
                .then(a.coordinate.try_cmp(&b.coordinate)?)
                .then(a.limits[0].try_cmp(&b.limits[0])?))
        })?;
        let mut merged = Vec::<Interface>::with_capacity(joins.len());
        for next in joins {
            if let Some(previous) = merged.last_mut()
                && previous.pieces == next.pieces
                && previous.axis == next.axis
                && previous.coordinate == next.coordinate
                && previous.continuous == next.continuous
                && !next.limits[0].try_cmp(&previous.limits[1])?.is_gt()
            {
                previous.limits[1] = maximum(&previous.limits[1], &next.limits[1])?;
            } else {
                merged.push(next);
            }
        }
        let mut alignment = vec![Vec::new(); groups.len()];
        for interface in &merged {
            for station in &interface.limits {
                let [x, y] = interface
                    .axis
                    .normal_and_along([interface.coordinate.clone(), station.clone()]);
                let point = ExactChartPoint { x, y };
                for &piece in &interface.pieces {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "coalesced interfaces name the same rectangles that own this contact column"
                    )]
                    let contacts = &mut alignment[piece];
                    contacts.push(point.clone());
                }
            }
        }
        Ok(Interfaces {
            joins: merged,
            alignment,
        })
    }

    pub(super) fn inspect(
        partition: &ForwardGridPartition<'_, '_>,
        cells: &[WorkingGridCell],
    ) -> Result<Option<Self>> {
        let mut edges: BTreeMap<(InterfaceAxis, u64), [Vec<Side>; 2]> = BTreeMap::new();
        for (piece, cell) in cells.iter().enumerate() {
            for axis in InterfaceAxis::ALL {
                let [[first, last], [lower, upper]] =
                    axis.normal_and_along_bounds(&cell.native_bounds);
                let lower = input_key(*lower);
                let upper = input_key(*upper);
                let [low, _] = edges
                    .entry((axis, input_key(*first).wrapping_sub(1)))
                    .or_default();
                low.push(Side {
                    piece,
                    lower,
                    upper,
                });
                let [_, high] = edges.entry((axis, input_key(*last))).or_default();
                high.push(Side {
                    piece,
                    lower,
                    upper,
                });
            }
        }
        let mut joins = Vec::new();
        for ((axis, _), [mut lower, mut upper]) in edges {
            lower.sort_unstable_by_key(|side| side.lower);
            upper.sort_unstable_by_key(|side| side.lower);
            let mut left = 0;
            let mut right = 0;
            while let (Some(a), Some(b)) = (lower.get(left), upper.get(right)) {
                if a.lower.max(b.lower) <= a.upper.min(b.upper) {
                    let pieces = [b.piece, a.piece];
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "each swept side retains the index of its enumerated working cell"
                    )]
                    let [end_cell, start_cell] = pieces.map(|piece| &cells[piece]);
                    let Some(named) =
                        partition.working_interface([end_cell, start_cell], axis.index())?
                    else {
                        return Ok(None);
                    };
                    let Some(continuous) = named.traces_equal else {
                        return Ok(None);
                    };
                    let [[_, coordinate], [a_start, a_end]] =
                        axis.normal_and_along_bounds(&end_cell.bounds);
                    let [[opposite, _], [b_start, b_end]] =
                        axis.normal_and_along_bounds(&start_cell.bounds);
                    debug_assert_eq!(coordinate, opposite);
                    let coordinate = coordinate.clone();
                    let first = maximum(a_start, b_start)?;
                    let last = minimum(a_end, b_end)?;
                    joins.push(Interface {
                        pieces,
                        axis,
                        coordinate,
                        limits: [first, last],
                        continuous,
                    });
                }
                match a.upper.cmp(&b.upper) {
                    std::cmp::Ordering::Less => left = left.wrapping_add(1),
                    std::cmp::Ordering::Equal => {
                        left = left.wrapping_add(1);
                        right = right.wrapping_add(1);
                    },
                    std::cmp::Ordering::Greater => right = right.wrapping_add(1),
                }
            }
        }
        Ok(Some(Self {
            joins,
            cell_count: cells.len(),
        }))
    }
}

/// Consecutive numeric source doubles; both signed zeros share the same position.
const fn input_key(value: f64) -> u64 {
    let bits = value.to_bits();
    if bits >> 63 == 0 {
        (bits | (1_u64 << 63)).wrapping_sub(1)
    } else {
        !bits
    }
}

fn minimum(a: &ExactRational, b: &ExactRational) -> Result<ExactRational> {
    Ok(if a.try_cmp(b)?.is_le() { a } else { b }.clone())
}

fn maximum(a: &ExactRational, b: &ExactRational) -> Result<ExactRational> {
    Ok(if a.try_cmp(b)?.is_ge() { a } else { b }.clone())
}
