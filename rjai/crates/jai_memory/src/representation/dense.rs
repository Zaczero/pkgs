//! The physical arena can dedicate two bits per byte to a single busy
//! 64 KiB region. Addresses outside it, including deeper or later stacks,
//! keep the sparse index. The split never follows the active call frame.
use super::*;
use crate::lanes;

const BYTES: usize = 64 * 1024;

#[derive(Default)]
pub struct ArenaRuns {
    outside: Runs,
    region: Range<usize>,
    // Empty until the predicate first becomes true in this region. A stack
    // can stay entirely private, or never see a byte of native origin.
    bits: Vec<u64>,
}

impl<R> Default for ArenaRepresentation<R> {
    fn default() -> Self {
        Self {
            initialized: ArenaRuns::default(),
            foreign: ArenaRuns::default(),
            fragments: Fragments::new(),
        }
    }
}

impl<R> ArenaRepresentation<R> {
    /// Use the first fresh reservation large enough for a fixed-size index.
    /// A reused or already populated range needs no conversion. References
    /// always belong to the same arena-wide fragment index.
    pub fn prefer_dense_prefix(&mut self, reservation: Range<usize>) {
        if reservation.len() < BYTES || !self.initialized.region.is_empty() {
            return;
        }
        let region = reservation.start..reservation.start + BYTES;
        if self.initialized.overlaps(&region) || self.foreign.overlaps(&region) {
            return;
        }
        self.initialized.region = region.clone();
        self.foreign.region = region;
    }
}

impl ArenaRuns {
    fn local(&self, part: Range<usize>) -> Range<usize> {
        part.start - self.region.start..part.end - self.region.start
    }

    fn assign(&mut self, r: &Range<usize>, set: bool) {
        let write = if set { Runs::include } else { Runs::erase };
        let Some(mid) = intersect(r, &self.region) else {
            return write(&mut self.outside, r);
        };
        if mid.start > r.start {
            write(&mut self.outside, &(r.start..mid.start));
        }
        if mid.end < r.end {
            write(&mut self.outside, &(mid.end..r.end));
        }
        if self.bits.is_empty() {
            if !set {
                return;
            }
            reserve(&mut self.bits, BYTES / 64);
            self.bits.resize(BYTES / 64, 0);
        }
        let local = self.local(mid);
        lanes::assign(&mut self.bits, local, set);
    }
}

impl ByteFacts for ArenaRuns {
    fn covers(&self, r: &Range<usize>) -> bool {
        let Some(mid) = intersect(r, &self.region) else {
            return self.outside.covers(r);
        };
        !self.bits.is_empty()
            && (r.start == mid.start || self.outside.covers(&(r.start..mid.start)))
            && (r.end == mid.end || self.outside.covers(&(mid.end..r.end)))
            && lanes::covers(&self.bits, self.local(mid))
    }

    fn union_covers(&self, other: &Self, r: &Range<usize>) -> bool {
        // Both predicates are partitioned together by prefer_dense_prefix.
        debug_assert_eq!(self.region, other.region);
        let sparse = |part: &Range<usize>| self.outside.union_covers(&other.outside, part);
        let Some(mid) = intersect(r, &self.region) else {
            return sparse(r);
        };
        if r.start < mid.start && !sparse(&(r.start..mid.start))
            || mid.end < r.end && !sparse(&(mid.end..r.end))
        {
            return false;
        }
        let local = self.local(mid);
        match (self.bits.is_empty(), other.bits.is_empty()) {
            (true, true) => false,
            (false, true) => lanes::covers(&self.bits, local),
            (true, false) => lanes::covers(&other.bits, local),
            (false, false) => {
                lanes::masks(local).all(|(i, mask)| (self.bits[i] | other.bits[i]) & mask == mask)
            },
        }
    }

    fn overlaps(&self, r: &Range<usize>) -> bool {
        let Some(mid) = intersect(r, &self.region) else {
            return self.outside.overlaps(r);
        };
        (mid != *r && self.outside.overlaps(r))
            || (!self.bits.is_empty() && lanes::overlaps(&self.bits, self.local(mid)))
    }

    fn include(&mut self, r: &Range<usize>) {
        self.assign(r, true)
    }

    fn erase(&mut self, r: &Range<usize>) {
        self.assign(r, false)
    }

    fn copy_to(&self, source: &Range<usize>, out: &mut impl ByteFacts, destination: &Range<usize>) {
        debug_assert_eq!(source.len(), destination.len());
        let Some(mid) = intersect(source, &self.region) else {
            return self.outside.copy_to(source, out, destination);
        };
        if mid != *source {
            // Sparse projection clears the middle. Reinsert its occupied parts;
            // the receiving index coalesces touching edges on either side.
            self.outside.copy_to(source, out, destination);
        } else if !self.bits.is_empty() && lanes::covers(&self.bits, self.local(mid.clone())) {
            return out.include(destination);
        } else {
            out.erase(destination);
        }
        if self.bits.is_empty() {
            return;
        }
        for part in lanes::parts(&self.bits, self.local(mid)) {
            let start = destination.start + ((self.region.start + part.start) - source.start);
            out.include(&(start..start + part.len()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn private_and_native_coverage_is_exact_across_both_partitions() {
        let mut store = ArenaRepresentation::<()>::default();
        let end = 16 + BYTES;
        store.prefer_dense_prefix(16..end);
        let extent = end + 16;
        store.initialized.include(&(0..extent));
        assert!(store.check_private_initialized(0..extent, extent).is_ok());
        for part in [
            1..3,
            5..10,
            14..18,
            79..81,
            end - 1..end + 3,
            end + 7..extent,
        ] {
            store.initialized.erase(&part);
            assert!(store.check_private_initialized(0..extent, extent).is_err());
            store.foreign.include(&part);
            assert!(store.check_private_initialized(0..extent, extent).is_ok());
        }
        store.foreign.include(&(4..11));
        store.foreign.erase(&(80..81));
        assert!(store.check_private_initialized(0..extent, extent).is_err());
        assert!(store.check_private_initialized(0..80, extent).is_ok());
        assert!(store.check_private_initialized(81..extent, extent).is_ok());
        assert!(store.check_initialized(0..80, extent).is_err());
    }

    #[test]
    fn overlapping_copy_carries_native_origin_into_a_previously_plain_prefix() {
        let mut store = ArenaRepresentation::default();
        store.prefer_dense_prefix(0..BYTES);
        let arena = crate::Arena::reserve(BYTES + 8).unwrap();
        let span = arena.commit(0, BYTES + 8).unwrap();
        let mut src = Representation::uninitialized(16).unwrap();
        drop(src.write_reference(2..10, &[5; 8], 7).unwrap());
        drop(
            src.replace(
                10..12,
                &Representation::foreign_bytes(&[6; 2]).unwrap(),
                0..2,
            )
            .unwrap(),
        );
        let from = BYTES - 8..BYTES + 8;
        let to = BYTES - 12..BYTES + 4;
        // SAFETY: exclusive arena and fact owner; copy_within allows overlap.
        unsafe {
            drop(store.write_repr(&span, from.clone(), &src).unwrap());
            assert!(store.foreign.bits.is_empty());
            drop(store.copy_within(&span, from, to.clone()).unwrap());
            let dst = store.load_repr(&span, to).unwrap();
            assert!(dst.same_initialized_lanes(&src));
            assert!(dst.is_foreign_origin(10..12).unwrap());
            assert!(!dst.has_foreign_origin(12..16).unwrap());
            assert!(matches!(
                dst.reference(2..10).unwrap(),
                ReferenceObservation::Complete(&7)
            ));
        }
    }

    #[test]
    fn physical_projection_rejoins_both_boundaries_and_partial_masks() {
        let mut store = ArenaRepresentation::<()>::default();
        let end = BYTES + 7;
        store.prefer_dense_prefix(7..end);
        let r = 0..end + 8;
        let d = &mut store.initialized;
        d.include(&r);
        assert!(d.covers(&r));
        assert_eq!(d.project(&r), Runs::Inline(r.clone()));
        d.erase(&(6..8));
        d.erase(&(69..80));
        d.erase(&(end - 1..end + 3));
        let mut target = Runs::Inline(0..r.end + 5);
        d.copy_to(&r, &mut target, &(5..r.end + 5));
        assert_eq!(target.iter().collect::<Vec<_>>(), [
            0..11,
            13..74,
            85..end + 4,
            end + 8..r.end + 5
        ]);
        assert!(!d.overlaps(&(69..80)));
        assert!(!d.covers(&r));
        assert!(d.overlaps(&(end - 1..end + 4)));
        d.erase(&r);
        assert!(!d.overlaps(&r));
    }
}
