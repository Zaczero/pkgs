//! Test fixed directed currents after exact noding splits unequal subdivisions.
//!
//! Raw rim and independently occupied pieces are separate channels. Opposite
//! strokes in different channels cannot witness loss of either owner.

use crate::error::Result;
use crate::geometry::Segment;
use crate::geometry::overlay::noding::{SegmentSource, dedup_undirected_segments_sourced};

/// Candidate rim and selected-piece strokes in the original noder's input order.
pub(super) struct RimCurrents {
    strokes: Vec<Segment>,
    raw_strokes: usize,
    occupied: Vec<usize>,
}

/// Directional multiplicities must cancel independently in every channel.
#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum Channel {
    Rim,
    Occupied(usize),
}

impl RimCurrents {
    /// The supplied raw strokes all belong to the one retired rim candidate.
    pub(super) const fn new(strokes: Vec<Segment>) -> Self {
        let raw_strokes = strokes.len();
        Self {
            strokes,
            raw_strokes,
            occupied: Vec::new(),
        }
    }

    /// Append a stroke with the selected piece that owns its direction.
    pub(super) fn push_occupied(&mut self, piece: usize, stroke: Segment) {
        self.strokes.push(stroke);
        self.occupied.push(piece);
    }

    /// Whether every owner has zero current on every exact atom.
    #[expect(
        clippy::indexing_slicing,
        reason = "the noder's input ordinals address this exact stream and every post-rim stroke has one selected owner"
    )]
    pub(super) fn all_cancel(self) -> Result<bool> {
        let Self {
            strokes,
            raw_strokes,
            occupied,
        } = self;
        if occupied.is_empty() {
            return current_cancels(strokes);
        }
        let mut jumps = std::collections::BTreeMap::new();
        after_noding(strokes, |uses| {
            jumps.clear();
            for &(stroke, reversed) in uses {
                let stroke = stroke as usize;
                let channel = if stroke < raw_strokes {
                    Channel::Rim
                } else {
                    Channel::Occupied(occupied[stroke.wrapping_sub(raw_strokes)])
                };
                let jump = jumps.entry(channel).or_insert(0_i64);
                // A physical provenance row has u32 offsets and one unit per use.
                *jump = jump.wrapping_add(direction(reversed));
            }
            jumps.values().all(|&jump| jump == 0)
        })
    }
}

/// A single owner has nothing to label; sum its directed uses on each atom.
pub(super) fn current_cancels(strokes: Vec<Segment>) -> Result<bool> {
    after_noding(strokes, |uses| {
        // A u32-offset provenance row cannot exhaust an i64 unit sum.
        uses.iter()
            .map(|&(_, reversed)| direction(reversed))
            .sum::<i64>()
            == 0
    })
}

const fn direction(reversed: bool) -> i64 {
    if reversed { -1 } else { 1 }
}

fn after_noding(
    strokes: Vec<Segment>,
    check: impl FnMut(&[SegmentSource]) -> bool,
) -> Result<bool> {
    let (unique, provenance) = dedup_undirected_segments_sourced(strokes)?;
    let atoms = super::super::construction::partition_unique_segments_unbudgeted::<false>(
        &unique,
        &provenance,
        &[],
    )?;
    Ok(atoms.provenance.iter().all(check))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::XY;

    #[test]
    fn opposed_subdivisions_cancel_only_within_an_owner() {
        let [a, middle, b] = [0.0, 1.0, 3.0].map(|x| XY::new(x, 0.0));
        let segment = |start, end| Segment { start, end };
        let forward = segment(a, b);
        let backward = [segment(b, middle), segment(middle, a)];
        let [first, last] = backward;
        assert!(current_cancels(vec![forward, first, last]).unwrap());

        let mut currents = RimCurrents::new(vec![forward]);
        for stroke in backward {
            currents.push_occupied(0, stroke);
        }
        assert!(!currents.all_cancel().unwrap());
    }
}
