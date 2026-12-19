//! Sparse byte facts shared by initializedness and native origin.

use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Included};
use std::ops::Range;

/// Canonical nonempty, non-touching runs. An empty set or a single run (the
/// usual detached scalar) needs no allocation. In a fragmented arena, key by
/// exclusive end: one lower bound finds the first possible intersection.
/// Keep that cursor through each edit, without finding the other end of the
/// tree or searching from the root again for each removed run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Runs {
    Inline(Range<usize>),
    Indexed(BTreeMap<usize, usize>),
}

impl Default for Runs {
    fn default() -> Self {
        Self::empty()
    }
}

impl Runs {
    pub(super) fn empty() -> Self {
        Self::Inline(0..0)
    }

    pub(super) fn is_empty(&self) -> bool {
        matches!(self, Self::Inline(run) if run.start == run.end)
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = Range<usize>> {
        self.iter_from(0)
    }

    fn iter_from(&self, offset: usize) -> impl Iterator<Item = Range<usize>> {
        let (mut single, mut tree) = match self {
            Self::Inline(run) => ((run.end > offset).then(|| run.clone()), None),
            Self::Indexed(tree) => (None, Some(tree.lower_bound(Excluded(&offset)))),
        };
        std::iter::from_fn(move || match &mut tree {
            None => single.take(),
            Some(iter) => iter.next().map(|(&end, &start)| start..end),
        })
    }

    fn compact(&mut self) {
        if let Self::Indexed(tree) = self
            && tree.len() <= 1
        {
            *self = tree
                .first_key_value()
                .map_or_else(Self::empty, |(&end, &start)| Self::Inline(start..end));
        }
    }

    pub(super) fn intersections(&self, range: Range<usize>) -> impl Iterator<Item = Range<usize>> {
        self.iter_from(range.start)
            .take_while(move |run| run.start < range.end)
            .filter_map(move |run| super::intersect(&run, &range))
    }
}

/// The two byte predicates are independent. Reference ownership, permissions
/// and the retirement protocol don't depend on the choice of byte index.
pub trait ByteFacts: Sized {
    fn covers(&self, r: &Range<usize>) -> bool;
    /// Whether each byte belongs to at least one of two co-located indices.
    fn union_covers(&self, other: &Self, r: &Range<usize>) -> bool;
    fn overlaps(&self, r: &Range<usize>) -> bool;
    fn include(&mut self, r: &Range<usize>);
    fn erase(&mut self, r: &Range<usize>);
    fn project(&self, source: &Range<usize>) -> Runs {
        let mut out = Runs::empty();
        self.copy_to(source, &mut out, &(0..source.len()));
        out
    }
    /// Stream this projection into a disjoint, checked equal-length range.
    fn copy_to(&self, source: &Range<usize>, out: &mut impl ByteFacts, destination: &Range<usize>);
    fn replace(&mut self, destination: &Range<usize>, donor: &Runs) {
        donor.copy_to(&(0..destination.len()), self, destination);
    }
}

impl ByteFacts for Runs {
    fn overlaps(&self, range: &Range<usize>) -> bool {
        !range.is_empty()
            && self
                .iter_from(range.start)
                .next()
                .is_some_and(|run| run.start < range.end)
    }

    fn covers(&self, range: &Range<usize>) -> bool {
        range.is_empty()
            || self
                .iter_from(range.start)
                .next()
                .is_some_and(|run| run.start <= range.start && range.end <= run.end)
    }

    fn union_covers(&self, other: &Self, range: &Range<usize>) -> bool {
        let mut left = self.iter_from(range.start).peekable();
        let mut covered = range.start;
        // A single initialized run usually suffices. Look up native origin
        // only at the first gap; neither cursor needs to seek again.
        if let Some(first) = left.next_if(|r| r.start <= covered) {
            covered = first.end;
        }
        if covered >= range.end {
            return true;
        }
        let mut right = other.iter_from(covered).peekable();
        while covered < range.end {
            let Some(run) = left
                .next_if(|r| r.start <= covered)
                .or_else(|| right.next_if(|r| r.start <= covered))
            else {
                return false;
            };
            covered = covered.max(run.end);
        }
        true
    }

    fn include(&mut self, range: &Range<usize>) {
        if range.is_empty() {
            return;
        }
        let tree = match self {
            Self::Inline(run) if run.start == run.end => {
                *run = range.clone();
                return;
            },
            Self::Inline(run) if run.end >= range.start && range.end >= run.start => {
                run.start = run.start.min(range.start);
                run.end = run.end.max(range.end);
                return;
            },
            Self::Inline(run) => {
                *self = Self::Indexed(BTreeMap::from([
                    (run.end, run.start),
                    (range.end, range.start),
                ]));
                return;
            },
            Self::Indexed(tree) => tree,
        };
        let mut start = range.start;
        // Include touching runs too. A covering run (or the final right
        // neighbor) can keep its key; only its start may need to change.
        let mut cursor = tree.lower_bound_mut(Included(&range.start));
        while let Some((&end, left)) = cursor.peek_next() {
            if *left > range.end {
                break;
            }
            start = start.min(*left);
            if end >= range.end {
                *left = start;
                self.compact();
                return;
            }
            cursor.remove_next();
        }
        cursor
            .insert_before(range.end, start)
            .expect("all touching runs have been consumed");
        self.compact();
    }

    fn erase(&mut self, range: &Range<usize>) {
        if range.is_empty() {
            return;
        }
        let tree = match self {
            Self::Inline(run) => {
                if run.end <= range.start || run.start >= range.end {
                    return;
                }
                match (run.start < range.start, range.end < run.end) {
                    (true, true) => {
                        *self = Self::Indexed(BTreeMap::from([
                            (range.start, run.start),
                            (run.end, range.end),
                        ]))
                    },
                    (true, false) => run.end = range.start,
                    (false, true) => run.start = range.end,
                    (false, false) => *self = Self::empty(),
                }
                return;
            },
            Self::Indexed(tree) => tree,
        };
        let mut prefix = None;
        let mut cursor = tree.lower_bound_mut(Excluded(&range.start));
        while let Some((&end, start)) = cursor.peek_next() {
            if *start >= range.end {
                break;
            }
            if *start < range.start {
                prefix = Some(*start);
            }
            if end > range.end {
                *start = range.end;
                break;
            }
            cursor.remove_next();
        }
        if let Some(start) = prefix {
            cursor
                .insert_before(range.start, start)
                .expect("only a run crossing the cut can leave a prefix");
        }
        self.compact();
    }

    fn copy_to(&self, source: &Range<usize>, out: &mut impl ByteFacts, destination: &Range<usize>) {
        debug_assert_eq!(source.len(), destination.len());
        if self.is_empty() {
            return out.erase(destination);
        }
        let mut parts = self.intersections(source.clone());
        let Some(first) = parts.next() else {
            return out.erase(destination);
        };
        if first == *source {
            return out.include(destination);
        }
        out.erase(destination);
        for part in std::iter::once(first).chain(parts) {
            let start = destination.start + (part.start - source.start);
            out.include(&(start..start + part.len()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn edits_at_the_front_keep_a_fragmented_tail_and_canonical_boundaries() {
        let mut runs = Runs::empty();
        for start in (64..65536).step_by(16) {
            runs.include(&(start..start + 8));
        }
        let tail = runs.clone();
        runs.include(&(0..48));
        runs.erase(&(8..16));
        runs.erase(&(24..32));
        assert_eq!(runs.project(&(0..64)).iter().collect::<Vec<_>>(), [
            0..8,
            16..24,
            32..48
        ]);
        assert!(!runs.overlaps(&(8..16)));
        assert!(!runs.covers(&(7..17)));
        runs.include(&(8..32));
        assert!(runs.covers(&(0..48)));
        runs.erase(&(0..64));
        assert_eq!(runs, tail);
        runs.include(&(72..65528));
        assert_eq!(runs, Runs::Inline(64..65528));
        runs.erase(&(65..65527));
        assert_eq!(runs.iter().collect::<Vec<_>>(), [64..65, 65527..65528]);
        runs.erase(&(0..65536));
        assert_eq!(runs, Runs::empty());
    }

    #[test]
    fn a_cut_across_many_runs_leaves_both_edges_in_order() {
        let mut runs = Runs::empty();
        for start in (0..4096).step_by(16) {
            runs.include(&(start..start + 8));
        }
        runs.include(&(usize::MAX - 8..usize::MAX));
        let cut = 20..usize::MAX - 4;
        runs.erase(&cut);
        assert_eq!(runs.iter().collect::<Vec<_>>(), [
            0..8,
            16..20,
            cut.end..usize::MAX
        ]);
        assert!(!runs.overlaps(&cut));
        runs.include(&cut);
        assert_eq!(runs.iter().collect::<Vec<_>>(), [0..8, 16..usize::MAX]);
    }

    #[test]
    fn sparse_replacement_preserves_both_edges_but_not_holes() {
        let mut donor = Runs::Inline(0..32);
        donor.erase(&(4..8));
        donor.erase(&(12..24));
        let mut target = Runs::Inline(0..64);
        target.erase(&(28..32));
        donor.copy_to(&(2..26), &mut target, &(16..40));
        assert_eq!(target.iter().collect::<Vec<_>>(), [0..18, 22..26, 38..64]);
        target.erase(&(4..60));
        assert_eq!(target.iter().collect::<Vec<_>>(), [0..4, 60..64]);
        target.include(&(4..60));
        assert_eq!(target, Runs::Inline(0..64));
    }
}
