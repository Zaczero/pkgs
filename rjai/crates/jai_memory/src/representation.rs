mod dense;
pub mod words;
use std::collections::BTreeMap;
use std::fmt;
use std::mem::MaybeUninit;
use std::ops::Bound::Excluded;
use std::ops::Range;
use std::sync::Arc;

use jai_base::HashMap;

use self::dense::ArenaRuns;
use self::runs::{ByteFacts, Runs};

/// Detached storage lanes and the facts transported with those lanes.
/// `R` is an interpretation issued by the owner, not a value derived from bytes.
pub struct Representation<R> {
    lanes: Vec<MaybeUninit<u8>>,
    facts: StorageRepresentation<R>,
}

/// Byte facts and reference fragments for one storage owner.
///
/// Ranges use the coordinate system selected by that owner. VM Memory uses
/// Arena-relative coordinates, so image suballocations share this one fact set.
pub struct StorageRepresentation<R, B = Runs> {
    initialized: B,
    foreign: B,
    fragments: Fragments<R>,
}

/// Physical arena facts with a bounded dense partition; detached values stay sparse.
pub type ArenaRepresentation<R> = StorageRepresentation<R, ArenaRuns>;

struct Reference<R> {
    interpretation: R,
    width: usize,
    origin: ReferenceOrigin,
}

impl<R> Reference<R> {
    fn issue(interpretation: R, width: usize) -> Arc<Self> {
        Arc::new(Self {
            interpretation,
            width,
            origin: ReferenceOrigin::new(),
        })
    }
}

/// The original reference object, independent of an interpretation projection.
/// This token retains correlation metadata, not a readable memory address.
#[derive(Clone)]
pub struct ReferenceOrigin(Arc<()>);

impl ReferenceOrigin {
    fn new() -> Self {
        Self(Arc::new(()))
    }

    fn of<R>(reference: &Arc<Reference<R>>) -> Self {
        reference.origin.clone()
    }

    fn identity(&self) -> *const () {
        Arc::as_ptr(&self.0).cast()
    }
}

// Identity follows one issuance through copies and projections, independently
// of interpretation. Equal addresses alone do not share an origin.
impl PartialEq for ReferenceOrigin {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
impl Eq for ReferenceOrigin {}
impl std::hash::Hash for ReferenceOrigin {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.identity().hash(state);
    }
}

impl fmt::Debug for ReferenceOrigin {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ReferenceOrigin(<opaque>)")
    }
}

fn reference_identity<R>(reference: &Arc<Reference<R>>) -> *const () {
    reference.origin.identity()
}

struct Fragment<R> {
    reference: Arc<Reference<R>>,
    source: Range<usize>,
    destination: Range<usize>,
}

#[derive(Clone, Copy)]
struct SlotId(std::num::NonZeroUsize);

impl SlotId {
    fn index(self) -> usize {
        self.0.get() - 1
    }
}

enum FragmentSlot<R> {
    // Range walkers (notably native visibility) follow a successor in O(1)
    // per edge, independent of the tree and its current leaf occupancy.
    Live {
        fragment: Fragment<R>,
        next: Option<SlotId>,
    },
    Free(Option<SlotId>),
}

/// Disjoint fragments have the same ordering by start and exclusive end.
/// Seeking the first end past an offset finds even a partially covered donor.
/// A detached pointer needs only its slot, not a separately allocated tree.
#[derive(Clone)]
enum Ends {
    Inline(Option<SlotId>),
    Sorted(Vec<(usize, SlotId)>),
    Indexed(BTreeMap<usize, SlotId>),
}

/// Bound flat-index insertion and removal by live fragment count, never by
/// byte extent. Larger stores stay indexed until clear to avoid oscillation.
const FLAT_LIMIT: usize = 32;

/// Store payloads in reusable slots. Ordered edits move only small index
/// entries, never the unaffected reference payloads in the same reservation.
struct Fragments<R> {
    slots: Vec<FragmentSlot<R>>,
    free: Option<SlotId>,
    ends: Ends,
}

impl<R> Fragments<R> {
    fn new() -> Self {
        Self {
            slots: Vec::new(),
            free: None,
            ends: Ends::Inline(None),
        }
    }

    fn clear(&mut self) {
        self.free = None;
        self.ends = Ends::Inline(None);
        self.slots.clear();
    }

    fn len(&self) -> usize {
        match &self.ends {
            Ends::Inline(id) => usize::from(id.is_some()),
            Ends::Sorted(entries) => entries.len(),
            Ends::Indexed(tree) => tree.len(),
        }
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn reserve(&mut self, additional: usize) {
        let reusable = self.slots.len() - self.len();
        crate::metadata_allocation(self.slots.try_reserve(additional.saturating_sub(reusable)));
    }

    fn at(&self, id: SlotId) -> &Fragment<R> {
        match &self.slots[id.index()] {
            FragmentSlot::Live { fragment, .. } => fragment,
            FragmentSlot::Free(_) => unreachable!("index points only to live fragments"),
        }
    }

    fn at_mut(&mut self, id: SlotId) -> &mut Fragment<R> {
        match &mut self.slots[id.index()] {
            FragmentSlot::Live { fragment, .. } => fragment,
            FragmentSlot::Free(_) => unreachable!("index points only to live fragments"),
        }
    }

    fn set_next(&mut self, id: SlotId, successor: Option<SlotId>) {
        let FragmentSlot::Live { next, .. } = &mut self.slots[id.index()] else {
            unreachable!("index points only to live fragments");
        };
        *next = successor;
    }

    fn insert(&mut self, fragment: Fragment<R>) {
        let end = fragment.destination.end;
        let live = FragmentSlot::Live {
            fragment,
            next: None,
        };
        let id = if let Some(id) = self.free {
            let FragmentSlot::Free(next) = self.slots[id.index()] else {
                unreachable!("free list points only to vacant slots");
            };
            self.free = next;
            self.slots[id.index()] = live;
            id
        } else {
            debug_assert!(
                self.slots.len() < self.slots.capacity(),
                "fragment insertion capacity was not prepared"
            );
            self.slots.push(live);
            SlotId(std::num::NonZeroUsize::new(self.slots.len()).expect("nonempty slot index"))
        };
        let (previous, next) = match &mut self.ends {
            Ends::Inline(None) => {
                self.ends = Ends::Inline(Some(id));
                return;
            },
            Ends::Inline(Some(previous)) => {
                let other = *previous;
                let other_end = self.at(other).destination.end;
                assert_ne!(other_end, end, "fragment destinations do not overlap");
                let mut entries = Vec::new();
                crate::metadata_allocation(entries.try_reserve_exact(2));
                entries.push((other_end, other));
                entries.insert(usize::from(other_end < end), (end, id));
                self.ends = Ends::Sorted(entries);
                if other_end < end {
                    (Some(other), None)
                } else {
                    (None, Some(other))
                }
            },
            Ends::Sorted(entries) => {
                let i = entries.partition_point(|&(key, _)| key < end);
                let previous = entries[..i].last().map(|&(_, id)| id);
                let next = entries.get(i).map(|&(_, id)| id);
                reserve(entries, 1);
                entries.insert(i, (end, id));
                if entries.len() == FLAT_LIMIT {
                    self.ends = Ends::Indexed(entries.drain(..).collect());
                }
                (previous, next)
            },
            Ends::Indexed(tree) => {
                let mut cursor = tree.lower_bound_mut(Excluded(&end));
                let previous = cursor.peek_prev().map(|(_, id)| *id);
                let next = cursor.peek_next().map(|(_, id)| *id);
                cursor
                    .insert_before(end, id)
                    .expect("fragment destinations do not overlap");
                (previous, next)
            },
        };
        if let Some(previous) = previous {
            self.set_next(previous, Some(id));
        }
        if next.is_some() {
            self.set_next(id, next);
        }
    }

    /// Drain in destination order from one cursor. Only a nonempty plain
    /// overwrite can exclude both touching fragments: there is no new edge
    /// at which partial donors could rejoin.
    fn drain(&mut self, range: &Range<usize>, join: bool) -> Vec<Fragment<R>> {
        let mut retired = Vec::new();
        let start = range.start.saturating_sub(usize::from(join));
        let mut take = |id: SlotId| {
            let slot = &mut self.slots[id.index()];
            let FragmentSlot::Live { fragment: f, .. } = slot else {
                unreachable!("index points only to live fragments")
            };
            if f.destination.end <= start
                || f.destination.start > range.end
                || (!join && f.destination.start == range.end)
            {
                return false;
            }
            reserve(&mut retired, 1);
            let FragmentSlot::Live { fragment: f, .. } =
                std::mem::replace(slot, FragmentSlot::Free(self.free))
            else {
                unreachable!()
            };
            retired.push(f);
            self.free = Some(id);
            true
        };
        match &mut self.ends {
            Ends::Inline(id) => {
                if let Some(i) = *id
                    && take(i)
                {
                    *id = None;
                }
            },
            Ends::Sorted(entries) => {
                let i = entries.partition_point(|&(end, _)| end <= start);
                let mut to = i;
                while let Some(&(_, id)) = entries.get(to)
                    && take(id)
                {
                    to += 1;
                }
                if to != i {
                    entries.drain(i..to);
                    if let Some(&(_, previous)) = entries[..i].last() {
                        let next = entries.get(i).map(|&(_, id)| id);
                        self.set_next(previous, next);
                    }
                }
            },
            Ends::Indexed(tree) => {
                let mut cursor = tree.lower_bound_mut(Excluded(&start));
                while let Some((_, id)) = cursor.peek_next() {
                    if !take(*id) {
                        break;
                    }
                    cursor.remove_next();
                }
                // The cursor is still in the gap left by the removed run.
                // Only its two neighbors can require a new successor link.
                if !retired.is_empty()
                    && let Some(previous) = cursor.peek_prev().map(|(_, id)| *id)
                {
                    let next = cursor.peek_next().map(|(_, id)| *id);
                    self.set_next(previous, next);
                }
            },
        }
        retired
    }

    fn first_after(&self, start: usize) -> Option<SlotId> {
        match &self.ends {
            Ends::Inline(id) => id.filter(|&i| self.at(i).destination.end > start),
            Ends::Sorted(entries) => {
                let i = entries.partition_point(|&(end, _)| end <= start);
                entries.get(i).map(|&(_, id)| id)
            },
            Ends::Indexed(tree) => tree.lower_bound(Excluded(&start)).next().map(|(_, &id)| id),
        }
    }

    #[cfg(test)]
    fn get(&self, key: usize) -> Option<&Fragment<R>> {
        let f = self.at(self.first_after(key)?);
        (f.destination.start == key).then_some(f)
    }

    fn iter(&self) -> impl Iterator<Item = &Fragment<R>> + Clone {
        self.iter_from(0)
    }

    fn iter_from(&self, start: usize) -> impl Iterator<Item = &Fragment<R>> + Clone {
        self.follow(self.first_after(start))
    }

    fn follow(&self, mut cursor: Option<SlotId>) -> impl Iterator<Item = &Fragment<R>> + Clone {
        let slots = self.slots.as_slice();
        std::iter::from_fn(move || {
            let FragmentSlot::Live { fragment, next } = &slots[cursor?.index()] else {
                unreachable!("fragment links point only to live slots")
            };
            cursor = *next;
            Some(fragment)
        })
    }

    /// Reinterpret a run without changing its spans or index. Stage every
    /// replacement before updating the first slot; the same buffer then owns
    /// the displaced references until the caller can release them.
    fn retag(&mut self, range: &Range<usize>, marker: &R) -> Vec<Fragment<R>>
    where
        R: Clone,
    {
        let mut cursor = self.first_after(range.start);
        let selected = self
            .follow(cursor)
            .take_while(|f| f.destination.start < range.end);
        let count = selected.clone().count();
        let mut edits = replace_reference_fragments(selected, count, marker);
        for edit in &mut edits {
            let id = cursor.expect("selected slot");
            let FragmentSlot::Live { fragment, next } = &mut self.slots[id.index()] else {
                unreachable!("selected slots remain live");
            };
            debug_assert_eq!(fragment.destination, edit.destination);
            std::mem::swap(&mut fragment.reference, &mut edit.reference);
            cursor = *next;
        }
        edits
    }

    /// A surviving fragment can name a slot even if it is just outside the
    /// query. A slot of width W can extend at most W-1 bytes past a fragment.
    fn slot_candidates(
        &self,
        range: &Range<usize>,
        max_width: usize,
    ) -> impl Iterator<Item = &Fragment<R>> {
        let reach = max_width.saturating_sub(1);
        let stop = range.end.saturating_add(reach);
        self.iter_from(range.start.saturating_sub(reach))
            .take_while(move |fragment| fragment.destination.start < stop)
    }

    /// Clip to the source interval, retaining the original reference identity
    /// and lane offsets. Destinations are relative to the projected value.
    fn projected(&self, source: &Range<usize>) -> impl Iterator<Item = Fragment<R>> {
        self.iter_from(source.start)
            .take_while(move |f| f.destination.start < source.end)
            .filter_map(move |f| {
                let part = intersect(&f.destination, source)?;
                let start = f.source.start + (part.start - f.destination.start);
                Some(Fragment {
                    reference: Arc::clone(&f.reference),
                    source: start..start + part.len(),
                    destination: part.start - source.start..part.end - source.start,
                })
            })
    }

    fn clone_store(&self) -> Self {
        let mut slots = Vec::new();
        reserve(&mut slots, self.slots.len());
        slots.extend(self.slots.iter().map(|slot| match slot {
            FragmentSlot::Live { fragment, next } => FragmentSlot::Live {
                fragment: fragment.clone(),
                next: *next,
            },
            FragmentSlot::Free(next) => FragmentSlot::Free(*next),
        }));
        Self {
            slots,
            free: self.free,
            ends: self.ends.clone(),
        }
    }
}

/// Detached object storage, including padding and reference correlation classes.
/// Reference bytes are captured as bytes, never decoded into an interpretation.
#[derive(Clone, Debug)]
pub struct RepresentationSnapshot<R> {
    runs: Box<[RepresentationSnapshotRun]>,
    references: Box<[SnapshotReference<R>]>,
}

#[derive(Clone, Debug)]
pub struct SnapshotReference<R> {
    pub interpretation: R,
    pub width: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RepresentationSnapshotRun {
    Bytes(Box<[u8]>),
    Uninitialized(usize),
    Reference {
        group: usize,
        source: usize,
        length: usize,
        /// `None` preserves uninitialized lanes without reading them.
        bytes: Option<Box<[u8]>>,
    },
}

impl<R> RepresentationSnapshot<R> {
    pub fn runs(&self) -> &[RepresentationSnapshotRun] {
        &self.runs
    }

    pub fn references(&self) -> &[SnapshotReference<R>] {
        &self.references
    }
}

struct PreparedLaneWrite {
    destination: Range<usize>,
    staged: Range<usize>,
}

impl<R> Clone for Fragment<R> {
    fn clone(&self) -> Self {
        Self {
            reference: Arc::clone(&self.reference),
            source: self.source.clone(),
            destination: self.destination.clone(),
        }
    }
}

fn replace_reference_fragments<'a, R>(
    fragments: impl Iterator<Item = &'a Fragment<R>>,
    count: usize,
    marker: &R,
) -> Vec<Fragment<R>>
where
    R: Clone + 'a,
{
    let mut replacements = HashMap::<*const Reference<R>, Arc<Reference<R>>>::default();
    crate::metadata_allocation(replacements.try_reserve(count));
    let mut result = Vec::new();
    reserve(&mut result, count);
    for fragment in fragments {
        let identity = Arc::as_ptr(&fragment.reference);
        let reference = replacements.entry(identity).or_insert_with(|| {
            Arc::new(Reference {
                interpretation: marker.clone(),
                width: fragment.reference.width,
                origin: ReferenceOrigin::new(),
            })
        });
        result.push(Fragment {
            reference: Arc::clone(reference),
            source: fragment.source.clone(),
            destination: fragment.destination.clone(),
        });
    }
    result
}

#[derive(Debug, thiserror::Error)]
pub enum RepresentationError {
    #[error("representation range is out of bounds")]
    Range,
    #[error("representation transfer lengths differ")]
    Length,
    #[error("parallel representation destinations overlap")]
    OverlappingDestinations,
    #[error("representation payload {}..{} is not initialized", .0.start, .0.end)]
    Uninitialized(Range<usize>),
    #[error(transparent)]
    Memory(crate::MemoryError),
}

/// Return ownership on range/length rejection without dropping an interpretation
/// while the caller may still hold its storage owner's borrow.
pub struct RefusedReferenceWrite<R> {
    pub interpretation: R,
    pub error: RepresentationError,
}

impl<R> fmt::Debug for RefusedReferenceWrite<R> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RefusedReferenceWrite")
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}

/// Displaced interpretations are dropped after the physical writer returns.
#[must_use]
pub struct RetiredRepresentationReferences<R> {
    fragments: RetiredFragments<R>,
}

enum RetiredFragments<R> {
    Single { _reference: Arc<Reference<R>> },
    Edited(Vec<Fragment<R>>),
    Store(Fragments<R>),
}

impl<R> From<Vec<Fragment<R>>> for RetiredFragments<R> {
    fn from(fragments: Vec<Fragment<R>>) -> Self {
        Self::Edited(fragments)
    }
}

impl<R> From<Fragments<R>> for RetiredFragments<R> {
    fn from(fragments: Fragments<R>) -> Self {
        Self::Store(fragments)
    }
}

/// A fully staged replacement/move plan. Committing it cannot fail.
pub struct PreparedRepresentationEdit<'a, R> {
    destination: &'a mut Representation<R>,
    lanes: Vec<MaybeUninit<u8>>,
    writes: Vec<PreparedLaneWrite>,
    facts: StorageRepresentation<R>,
}

impl<R> PreparedRepresentationEdit<'_, R> {
    /// Commit the fully staged edit without further allocation or validation.
    pub fn commit(self) -> RetiredRepresentationReferences<R> {
        let Self {
            destination,
            lanes,
            writes,
            facts,
        } = self;
        for write in writes {
            destination.lanes[write.destination].copy_from_slice(&lanes[write.staged]);
        }
        let old = std::mem::replace(&mut destination.facts, facts);
        RetiredRepresentationReferences {
            fragments: old.fragments.into(),
        }
    }
}

impl<R> RetiredRepresentationReferences<R> {
    pub fn is_empty(&self) -> bool {
        match &self.fragments {
            RetiredFragments::Single { .. } => false,
            RetiredFragments::Edited(fragments) => fragments.is_empty(),
            RetiredFragments::Store(fragments) => fragments.is_empty(),
        }
    }
}

pub enum ReferenceObservation<'a, R> {
    Absent,
    Complete(&'a R),
    Incomplete,
    Mixed,
}

impl<'a, R> ReferenceObservation<'a, Arc<Reference<R>>> {
    fn interpretation(self) -> ReferenceObservation<'a, R> {
        match self {
            Self::Absent => ReferenceObservation::Absent,
            Self::Incomplete => ReferenceObservation::Incomplete,
            Self::Mixed => ReferenceObservation::Mixed,
            Self::Complete(reference) => ReferenceObservation::Complete(&reference.interpretation),
        }
    }
}

/// Completeness of the initialized-byte facts for a requested representation range.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InitializationState {
    Uninitialized,
    PartiallyInitialized,
    Initialized,
}

impl<R> StorageRepresentation<R> {
    pub fn uninitialized() -> Self {
        Self {
            initialized: Runs::empty(),
            foreign: Runs::empty(),
            fragments: Fragments::new(),
        }
    }
}

impl<R, B: ByteFacts> StorageRepresentation<R, B> {
    /// Whether any byte in `range` came from a native write or result.
    pub fn has_foreign_origin(
        &self,
        range: Range<usize>,
        extent: usize,
    ) -> Result<bool, RepresentationError> {
        check(&range, extent)?;
        Ok(self.foreign.overlaps(&range))
    }

    /// Whether these lanes may be copied as ordinary initialized bytes without
    /// losing a (possibly partial) reference or native-write provenance.
    pub fn is_plain_initialized(
        &self,
        range: Range<usize>,
        extent: usize,
    ) -> Result<bool, RepresentationError> {
        check(&range, extent)?;
        if range.is_empty() {
            return Ok(true);
        }
        Ok(self.initialized.covers(&range)
            && !self.foreign.overlaps(&range)
            && self
                .fragments
                .first_after(range.start)
                .is_none_or(|id| self.fragments.at(id).destination.start >= range.end))
    }

    pub fn initialization_state(
        &self,
        range: Range<usize>,
        extent: usize,
    ) -> Result<InitializationState, RepresentationError> {
        check(&range, extent)?;
        Ok(if self.initialized.covers(&range) {
            InitializationState::Initialized
        } else if self.initialized.overlaps(&range) {
            InitializationState::PartiallyInitialized
        } else {
            InitializationState::Uninitialized
        })
    }

    /// Borrow a single complete donor at exactly `range`. More complicated
    /// fragment joins require the consuming domain's equivalence relation.
    /// This describes metadata only, not initialization or the physical bits.
    pub fn exact_reference(
        &self,
        range: Range<usize>,
        extent: usize,
    ) -> Result<Option<&R>, RepresentationError> {
        check(&range, extent)?;
        Ok(self
            .exact_object(&range)
            .map(|reference| &reference.interpretation))
    }

    fn exact_object(&self, range: &Range<usize>) -> Option<&Arc<Reference<R>>> {
        let f = self.fragments.at(self.fragments.first_after(range.start)?);
        (f.destination == *range
            && f.source == (0..range.len())
            && f.reference.width == range.len())
        .then_some(&f.reference)
    }

    fn record_reference(
        &mut self,
        range: &Range<usize>,
        reference: Arc<Reference<R>>,
    ) -> RetiredRepresentationReferences<R> {
        let donor = [Fragment {
            source: 0..reference.width,
            destination: 0..reference.width,
            reference,
        }];
        self.initialized.include(range);
        self.foreign.erase(range);
        RetiredRepresentationReferences {
            fragments: replace_fragments(&mut self.fragments, range, donor).into(),
        }
    }

    pub fn interpretations(
        &self,
        range: Range<usize>,
        extent: usize,
    ) -> Result<impl Iterator<Item = &R>, RepresentationError> {
        check(&range, extent)?;
        Ok(self
            .fragments
            .iter_from(range.start)
            .take_while(move |fragment| !range.is_empty() && fragment.destination.start < range.end)
            .map(|fragment| &fragment.reference.interpretation))
    }

    /// Reference slots intersecting a storage range, relative to its start.
    /// This is metadata-only and does not read the represented bytes.
    pub fn reference_ranges(
        &self,
        range: Range<usize>,
        extent: usize,
    ) -> Result<Vec<Range<usize>>, RepresentationError> {
        self.reference_ranges_up_to(range, extent, usize::MAX)
    }

    /// Like [`Self::reference_ranges`], selecting slots whose original width
    /// is at most `max_width` bytes. A domain with a fixed maximum reference
    /// size need not scan unrelated fragments to find clipped slot edges.
    pub fn reference_ranges_up_to(
        &self,
        range: Range<usize>,
        extent: usize,
        max_width: usize,
    ) -> Result<Vec<Range<usize>>, RepresentationError> {
        check(&range, extent)?;
        let mut ranges = Vec::new();
        if range.is_empty() {
            return Ok(ranges);
        }
        if range == (0..extent) {
            reserve(&mut ranges, self.fragments.len());
        }
        for fragment in self.fragments.slot_candidates(&range, max_width) {
            if fragment.reference.width > max_width {
                continue;
            }
            let start = i128::try_from(fragment.destination.start)
                .map_err(|_| RepresentationError::Range)?
                .checked_sub(
                    i128::try_from(fragment.source.start)
                        .map_err(|_| RepresentationError::Range)?,
                )
                .ok_or(RepresentationError::Range)?;
            let end = start
                .checked_add(
                    i128::try_from(fragment.reference.width)
                        .map_err(|_| RepresentationError::Range)?,
                )
                .ok_or(RepresentationError::Range)?;
            let start =
                start.max(i128::try_from(range.start).map_err(|_| RepresentationError::Range)?);
            let end = end.min(i128::try_from(range.end).map_err(|_| RepresentationError::Range)?);
            if start < end {
                reserve(&mut ranges, 1);
                ranges.push(
                    usize::try_from(start - range.start as i128)
                        .map_err(|_| RepresentationError::Range)?
                        ..usize::try_from(end - range.start as i128)
                            .map_err(|_| RepresentationError::Range)?,
                );
            }
        }
        ranges.sort_unstable_by_key(|range| (range.start, range.end));
        ranges.dedup();
        Ok(ranges)
    }

    /// Build detached facts directly in their final slots. Unlike a same-owner
    /// move, this projection cannot invalidate the iterator over the donor.
    fn project(&self, range: &Range<usize>) -> StorageRepresentation<R> {
        let mut fragments = Fragments::new();
        for fragment in self.fragments.projected(range) {
            fragments.reserve(1);
            fragments.insert(fragment);
        }
        StorageRepresentation {
            initialized: self.initialized.project(range),
            foreign: self.foreign.project(range),
            fragments,
        }
    }

    /// Read raw representation lanes into detached storage without observing
    /// any lane as initialized `u8`.
    ///
    /// # Safety
    /// `storage` is the physical region represented by these facts and the
    /// owner excludes conflicting accesses for the whole operation.
    pub unsafe fn load_repr(
        &self,
        storage: &crate::RawSpan<'_>,
        range: Range<usize>,
    ) -> Result<Representation<R>, RepresentationError> {
        check(&range, storage.len())?;
        let source = storage
            .subspan(range.clone())
            .map_err(RepresentationError::Memory)?;
        let mut value = Representation::uninitialized(range.len())?;
        value.facts = self.project(&range);
        // SAFETY: the caller supplies owner validity/exclusion. read_repr only
        // transfers MaybeUninit lanes and never observes their values.
        unsafe { source.read_repr(&mut value.lanes) }.map_err(RepresentationError::Memory)?;
        Ok(value)
    }

    /// Read physical bytes after native code may have changed their meaning.
    ///
    /// Native stores can replace initialized bytes with indeterminate padding,
    /// so neither initializedness nor reference interpretations survive.
    /// Declared data fields require a fresh typed initialization proof.
    ///
    /// # Safety
    /// The caller establishes the range's lifetime and excludes conflicting
    /// accesses according to the native synchronization contract.
    pub unsafe fn load_foreign_repr(
        &self,
        storage: &crate::RawSpan<'_>,
        range: Range<usize>,
    ) -> Result<Representation<R>, RepresentationError> {
        check(&range, storage.len())?;
        let source = storage
            .subspan(range.clone())
            .map_err(RepresentationError::Memory)?;
        let mut value = Representation::foreign_uninitialized(range.len())?;
        // SAFETY: the caller supplies validity and synchronization; this only
        // transfers lanes as MaybeUninit and retains no old pointer fragments.
        unsafe { source.read_repr(&mut value.lanes) }.map_err(RepresentationError::Memory)?;
        Ok(value)
    }

    /// Write initialized bytes and update only the intersecting facts.
    ///
    /// # Safety
    /// `storage` is the physical region represented by these facts, `range` is
    /// in its coordinate system, and `bytes` does not overlap the mapping.
    /// The owner excludes conflicting accesses for the whole operation.
    pub unsafe fn write_initialized_bytes(
        &mut self,
        storage: &crate::RawSpan<'_>,
        range: Range<usize>,
        bytes: &[u8],
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        check(&range, storage.len())?;
        if range.len() != bytes.len() {
            return Err(RepresentationError::Length);
        }
        if range.is_empty() {
            return Ok(RetiredRepresentationReferences {
                fragments: RetiredFragments::Edited(Vec::new()),
            });
        }
        let span = storage
            .subspan(range.clone())
            .map_err(RepresentationError::Memory)?;

        // SAFETY: the source is disjoint initialized host bytes and the owner
        // excludes conflicting access.
        unsafe { span.write_bytes(bytes) }.map_err(RepresentationError::Memory)?;
        Ok(self.record_plain(&range))
    }

    /// Bytes in this checked range were replaced by initialized, non-foreign
    /// lanes with no reference. Move displaced references into the receipt.
    fn record_plain(&mut self, range: &Range<usize>) -> RetiredRepresentationReferences<R> {
        self.initialized.include(range);
        self.foreign.erase(range);
        let retired = if self.fragments.is_empty() || range.is_empty() {
            Displaced::Range(Vec::new())
        } else {
            replace_fragments(&mut self.fragments, range, [])
        };
        RetiredRepresentationReferences {
            fragments: retired.into(),
        }
    }

    /// Fill a source-written range and mark precisely those lanes initialized.
    ///
    /// # Safety
    /// `storage` is the physical region represented by these facts. The owner
    /// excludes conflicting accesses for the whole operation.
    pub unsafe fn fill_initialized(
        &mut self,
        storage: &crate::RawSpan<'_>,
        range: Range<usize>,
        byte: u8,
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        // SAFETY: the owner supplies the same physical range and exclusion.
        unsafe { self.fill_initialized_with_origin(storage, range, byte, false) }
    }

    /// Fill initialized lanes and retain foreign origin when the destination
    /// is still writable by native code. No pointer identity survives a fill.
    ///
    /// # Safety
    /// `storage` backs these facts; the owner excludes conflicting accesses.
    pub unsafe fn fill_initialized_with_origin(
        &mut self,
        storage: &crate::RawSpan<'_>,
        range: Range<usize>,
        byte: u8,
        foreign: bool,
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        check(&range, storage.len())?;
        if range.is_empty() {
            return Ok(RetiredRepresentationReferences {
                fragments: RetiredFragments::Edited(Vec::new()),
            });
        }
        let span = storage
            .subspan(range.clone())
            .map_err(RepresentationError::Memory)?;

        // SAFETY: the range is bounded by storage and conflicting access is excluded.
        unsafe { span.fill(byte) };
        if !foreign {
            return Ok(self.record_plain(&range));
        }
        self.initialized.include(&range);
        self.foreign.include(&range);
        let retired = replace_fragments(&mut self.fragments, &range, []);
        Ok(RetiredRepresentationReferences {
            fragments: retired.into(),
        })
    }

    /// Physically fill without treating allocator/frame zeros as initialized
    /// source values.
    ///
    /// # Safety
    /// `storage` is the physical region represented by these facts. The owner
    /// excludes conflicting accesses for the whole operation.
    pub unsafe fn fill_unknown(
        &mut self,
        storage: &crate::RawSpan<'_>,
        range: Range<usize>,
        byte: u8,
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        check(&range, storage.len())?;
        if range.is_empty() {
            return Ok(RetiredRepresentationReferences {
                fragments: RetiredFragments::Edited(Vec::new()),
            });
        }
        let span = storage
            .subspan(range.clone())
            .map_err(RepresentationError::Memory)?;

        // SAFETY: the range is bounded by storage and conflicting access is excluded.
        unsafe { span.fill(byte) };
        self.initialized.erase(&range);
        self.foreign.erase(&range);
        let retired = replace_fragments(&mut self.fragments, &range, []);
        Ok(RetiredRepresentationReferences {
            fragments: retired.into(),
        })
    }

    /// Replace reference interpretations in a range with an unknown native
    /// pointer marker while preserving their slot locations.
    ///
    /// The allocation owner uses these slots for later typed capture; they no
    /// longer authorize the old target identities.
    pub fn mark_foreign_writable(
        &mut self,
        range: Range<usize>,
        extent: usize,
        marker: R,
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError>
    where
        R: Clone,
    {
        check(&range, extent)?;
        if range.is_empty() {
            return Ok(RetiredRepresentationReferences {
                fragments: RetiredFragments::Edited(Vec::new()),
            });
        }

        let retired = self.fragments.retag(&range, &marker);
        // Native aggregate assignments may replace formerly initialized bytes
        // with padding. Exposure invalidates that proof before native access.
        self.initialized.erase(&range);
        self.foreign.include(&range);
        Ok(RetiredRepresentationReferences {
            fragments: retired.into(),
        })
    }

    /// Store a VM value into foreign-writable storage without restoring its
    /// former target identities.
    ///
    /// # Safety
    /// `storage` is the physical region represented by these facts and the
    /// caller excludes conflicting accesses.
    pub unsafe fn write_foreign_repr(
        &mut self,
        storage: &crate::RawSpan<'_>,
        destination: Range<usize>,
        value: &Representation<R>,
        marker: R,
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError>
    where
        R: Clone,
    {
        check(&destination, storage.len())?;
        if destination.len() != value.len() {
            return Err(RepresentationError::Length);
        }
        if destination.is_empty() {
            return Ok(RetiredRepresentationReferences {
                fragments: RetiredFragments::Edited(Vec::new()),
            });
        }
        let span = storage
            .subspan(destination.clone())
            .map_err(RepresentationError::Memory)?;

        let donor = replace_reference_fragments(
            value.facts.fragments.iter(),
            value.facts.fragments.len(),
            &marker,
        );

        // SAFETY: detached lanes cannot overlap the live mapping and the owner
        // excludes conflicting accesses.
        unsafe { span.write_repr(&value.lanes) }.map_err(RepresentationError::Memory)?;
        self.initialized
            .replace(&destination, &value.facts.initialized);
        self.foreign.include(&destination);
        let retired = replace_fragments(&mut self.fragments, &destination, donor);
        Ok(RetiredRepresentationReferences {
            fragments: retired.into(),
        })
    }
}

impl<R> Representation<R> {
    pub fn opaque(lanes: &[MaybeUninit<u8>]) -> Result<Self, RepresentationError> {
        let mut value = Self::uninitialized(lanes.len())?;
        value.lanes.copy_from_slice(lanes);
        Ok(value)
    }

    /// Copy native representation lanes without observing padding or asserting
    /// initializedness. Foreign origin is not an initialization proof.
    pub fn foreign_opaque(lanes: &[MaybeUninit<u8>]) -> Result<Self, RepresentationError> {
        let mut value = Self::foreign_uninitialized(lanes.len())?;
        value.lanes.copy_from_slice(lanes);
        Ok(value)
    }

    /// Copy an external place into detached lanes without carrying initializedness
    /// or reference interpretations. An empty extent does not access the address.
    ///
    /// # Safety
    /// A nonempty range must remain live and readable for this copy, with no
    /// conflicting accesses. The bytes may include uninitialized padding.
    pub unsafe fn load_external_repr(
        address: u64,
        size: usize,
    ) -> Result<Self, RepresentationError> {
        let mut value = Self::foreign_uninitialized(size)?;
        // SAFETY: the caller owns the source access; the new lanes cannot overlap it.
        unsafe { crate::Arena::read_external_repr(address, &mut value.lanes) }
            .map_err(RepresentationError::Memory)?;
        Ok(value)
    }

    fn foreign_uninitialized(length: usize) -> Result<Self, RepresentationError> {
        let mut value = Self::uninitialized(length)?;
        if length != 0 {
            value.facts.foreign = Runs::Inline(0..length);
        }
        Ok(value)
    }

    /// Attach producer-owned interpretation without observing or initializing lanes.
    pub fn attach_interpretation(
        &mut self,
        range: Range<usize>,
        interpretation: R,
    ) -> Result<RetiredRepresentationReferences<R>, RefusedReferenceWrite<R>> {
        if let Err(error) = check(&range, self.len()) {
            return Err(RefusedReferenceWrite {
                interpretation,
                error,
            });
        }
        if range.is_empty() {
            return Err(RefusedReferenceWrite {
                interpretation,
                error: RepresentationError::Length,
            });
        }
        let donor = [Fragment {
            reference: Arc::new(Reference {
                interpretation,
                width: range.len(),
                origin: ReferenceOrigin::new(),
            }),
            source: 0..range.len(),
            destination: 0..range.len(),
        }];
        Ok(RetiredRepresentationReferences {
            fragments: replace_fragments(&mut self.facts.fragments, &range, donor).into(),
        })
    }

    pub fn interpretations(
        &self,
        range: Range<usize>,
    ) -> Result<impl Iterator<Item = (&R, Range<usize>)>, RepresentationError> {
        check(&range, self.len())?;
        Ok(self.facts.fragments.iter().filter_map(move |fragment| {
            intersect(&fragment.destination, &range)
                .map(|part| (&fragment.reference.interpretation, part))
        }))
    }

    /// Reference slots named by fragments, including split copies.
    /// Partial slots are clipped to this representation so callers can reject
    /// an incomplete symbolic reference without inventing a smaller pointer.
    pub fn reference_ranges(&self) -> Result<Vec<Range<usize>>, RepresentationError> {
        self.facts.reference_ranges(0..self.len(), self.len())
    }

    /// Surviving source lanes of each reference and their current placement.
    pub fn reference_slices(
        &self,
    ) -> impl Iterator<Item = (&R, Range<usize>, Range<usize>, usize)> {
        self.facts.fragments.iter().map(|fragment| {
            (
                &fragment.reference.interpretation,
                fragment.destination.clone(),
                fragment.source.clone(),
                fragment.reference.width,
            )
        })
    }

    /// Capture initialized lanes and their original producer-issued interpretation.
    pub fn from_reference<const N: usize>(bytes: [u8; N], interpretation: R) -> Self {
        Self::from_reference_with_origin(bytes, interpretation, ReferenceOrigin::new())
    }

    /// Materialize an existing logical reference without issuing a new identity.
    pub fn from_reference_with_origin<const N: usize>(
        bytes: [u8; N],
        interpretation: R,
        origin: ReferenceOrigin,
    ) -> Self {
        const { assert!(N != 0, "a reference must occupy at least one byte") };
        let mut lanes = Vec::new();
        reserve(&mut lanes, N);
        lanes.extend(bytes.map(MaybeUninit::new));
        let mut facts = StorageRepresentation::uninitialized();
        facts.initialized = Runs::Inline(0..N);
        facts.fragments.reserve(1);
        facts.fragments.insert(Fragment {
            reference: Arc::new(Reference {
                interpretation,
                width: N,
                origin,
            }),
            source: 0..N,
            destination: 0..N,
        });
        Self { lanes, facts }
    }

    /// Discard all lanes and their provenance, keeping the lane and fragment buffers for reuse.
    pub fn clear(&mut self) {
        self.lanes.clear();
        self.facts.initialized = Runs::empty();
        self.facts.foreign = Runs::empty();
        self.facts.fragments.clear();
    }

    pub fn uninitialized(length: usize) -> Result<Self, RepresentationError> {
        check_extent(length)?;
        let mut lanes = Vec::new();
        reserve(&mut lanes, length);
        lanes.resize_with(length, MaybeUninit::uninit);
        Ok(Self {
            lanes,
            facts: StorageRepresentation::uninitialized(),
        })
    }

    /// Reserve physically zeroed lanes without making their values readable.
    /// A pending global has zero backing even before its initializer publishes.
    pub fn zeroed_uninitialized(length: usize) -> Result<Self, RepresentationError> {
        let mut value = Self::uninitialized(length)?;
        value.lanes.fill(MaybeUninit::new(0));
        Ok(value)
    }

    /// Readable plain zeros, without reference or native-write provenance.
    pub fn zeroed(length: usize) -> Result<Self, RepresentationError> {
        let mut value = Self::zeroed_uninitialized(length)?;
        value.facts.initialized = Runs::Inline(0..length);
        Ok(value)
    }

    pub fn initialized(bytes: &[u8]) -> Result<Self, RepresentationError> {
        let mut value = Self::uninitialized(bytes.len())?;
        value.lanes.write_copy_of_slice(bytes);
        value.facts.initialized = Runs::Inline(0..bytes.len());
        Ok(value)
    }

    /// Native bytes are readable, but do not establish source numeric addresses.
    pub fn foreign_bytes(bytes: &[u8]) -> Result<Self, RepresentationError> {
        let mut value = Self::initialized(bytes)?;
        if !bytes.is_empty() {
            value.facts.foreign = Runs::Inline(0..bytes.len());
        }
        Ok(value)
    }

    /// Observe typed data without changing any shadow facts. Unknown private
    /// lanes are an error, even between two runs of native bytes.
    ///
    /// # Safety
    /// The producer's contract must independently guarantee initialization of
    /// every foreign lane in `range` and synchronization before the copy. A
    /// typed field supplies no such guarantee for padding or inactive members.
    pub unsafe fn typed_bytes(&self, range: Range<usize>) -> Result<&[u8], RepresentationError> {
        self.facts
            .check_private_initialized(range.clone(), self.len())?;
        // SAFETY: private lanes passed the shadow check; the caller proved
        // the native lanes. Nothing can mutate this detached value on loan.
        Ok(unsafe { self.observe_initialized(range) })
    }

    /// Establish a readable typed range, returning whether any byte needed the
    /// native proof. This never changes provenance or reference fragments.
    /// Unknown private lanes fail the operation before any fact changes.
    ///
    /// # Safety
    /// The caller must meet the native-lane contract of [`Self::typed_bytes`].
    pub unsafe fn initialize_typed_bytes(
        &mut self,
        range: Range<usize>,
    ) -> Result<bool, RepresentationError> {
        self.facts
            .check_private_initialized(range.clone(), self.len())?;
        let promoted = !self.facts.initialized.covers(&range);
        if promoted {
            // Every previously unknown lane in this range is native.
            self.facts.initialized.include(&range);
        }
        Ok(promoted)
    }

    /// Carry a typed load's native initialization proof without consuming the
    /// value. Private holes remain unknown until a subsequent write or use.
    ///
    /// # Safety
    /// The caller must meet the native-lane contract of [`Self::typed_bytes`].
    pub unsafe fn initialize_foreign_lanes(
        &mut self,
        range: Range<usize>,
    ) -> Result<(), RepresentationError> {
        check(&range, self.len())?;
        for native in self.facts.foreign.intersections(range) {
            self.facts.initialized.include(&native);
        }
        Ok(())
    }

    /// Overlay just the native lanes of a typed range. This extends an
    /// earlier copy of initialized storage with the additional bytes proved
    /// by this view. Unknown private lanes and the original facts are untouched.
    ///
    /// # Safety
    /// The caller must meet the native-lane contract of [`Self::typed_bytes`].
    pub unsafe fn copy_foreign_lanes(
        &self,
        range: Range<usize>,
        output: &mut [u8],
    ) -> Result<(), RepresentationError> {
        check(&range, self.len())?;
        if range.len() != output.len() {
            return Err(RepresentationError::Length);
        }
        for native in self.facts.foreign.intersections(range.clone()) {
            let dest = native.start - range.start..native.end - range.start;
            // SAFETY: this intersection contains only caller-proved lanes.
            output[dest].copy_from_slice(unsafe { self.observe_initialized(native) });
        }
        Ok(())
    }

    /// Record a native producer for every lane in the range. For a typed
    /// observation of existing origins, use [`Self::initialize_typed_bytes`].
    ///
    /// This is for typed fields whose native contract supplies a value even
    /// when VM shadow tracking did not previously observe their initialization.
    ///
    /// # Safety
    /// Every lane in `range` must actually be initialized. The caller must
    /// establish this from the producer's typed value or byte-buffer contract,
    /// not from foreign origin or the declared layout alone. Any native access
    /// must have completed under the source synchronization and lifetime contract
    /// before the lanes were copied. Padding is not covered by a typed value.
    ///
    /// ```compile_fail,E0133
    /// let mut value = jai_memory::Representation::<()>::uninitialized(8).unwrap();
    /// value.mark_foreign_initialized(0..8).unwrap();
    /// ```
    pub unsafe fn mark_foreign_initialized(
        &mut self,
        range: Range<usize>,
    ) -> Result<(), RepresentationError> {
        check(&range, self.len())?;
        if range.is_empty() {
            return Ok(());
        }

        self.facts.initialized.include(&range);
        self.facts.foreign.include(&range);
        // This proves existing lanes, rather than writing storage. In
        // particular, retain opaque native-pointer slot markers so typed
        // promotion cannot erase a later conservative export refusal.
        Ok(())
    }

    pub fn has_foreign_origin(&self, range: Range<usize>) -> Result<bool, RepresentationError> {
        self.facts.has_foreign_origin(range, self.len())
    }

    /// Whether every byte in `range` came from a native write or result.
    pub fn is_foreign_origin(&self, range: Range<usize>) -> Result<bool, RepresentationError> {
        check(&range, self.len())?;
        Ok(self.facts.foreign.covers(&range))
    }

    pub fn len(&self) -> usize {
        self.lanes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.lanes.is_empty()
    }

    pub fn lanes(&self) -> &[MaybeUninit<u8>] {
        &self.lanes
    }

    // Growing never displaces a reference, so an append-only caller need
    // not construct and immediately discard a retirement receipt.
    fn append_uninitialized(&mut self, additional: usize) -> Result<(), RepresentationError> {
        let length = self
            .len()
            .checked_add(additional)
            .ok_or(RepresentationError::Range)?;
        check_extent(length)?;
        reserve(&mut self.lanes, additional);
        self.lanes.resize_with(length, MaybeUninit::uninit);
        Ok(())
    }

    pub fn resize_uninitialized(
        &mut self,
        length: usize,
    ) -> Result<RetiredRepresentationReferences<R>, RepresentationError> {
        let old_length = self.len();
        if length < old_length {
            let retired = self.facts.forget(length..old_length, old_length)?;
            self.lanes.truncate(length);
            return Ok(retired);
        }
        self.append_uninitialized(length - old_length)?;
        Ok(RetiredRepresentationReferences {
            fragments: RetiredFragments::Edited(Vec::new()),
        })
    }

    pub fn initialization_state(
        &self,
        range: Range<usize>,
    ) -> Result<InitializationState, RepresentationError> {
        self.facts.initialization_state(range, self.len())
    }

    /// Observe a source-authorized unsafe payload without changing facts.
    ///
    /// # Safety
    /// Every lane in `range` must be initialized, valid for this typed use and
    /// synchronized under the source/native contract.
    pub unsafe fn observe_initialized(&self, range: Range<usize>) -> &[u8] {
        let lanes = &self.lanes[range];
        // SAFETY: exactly the requested lanes are initialized by the caller's
        // proof. No whole-buffer u8 slice is formed.
        unsafe { lanes.assume_init_ref() }
    }

    pub fn project(&self, range: Range<usize>) -> Result<Self, RepresentationError> {
        check(&range, self.len())?;
        let mut projected = Self::uninitialized(range.len())?;
        projected.lanes.copy_from_slice(&self.lanes[range.clone()]);
        projected.facts = self.facts.project(&range);
        Ok(projected)
    }

    /// Map each retained interpretation once while preserving lanes, initializedness
    /// and correlation classes. Equal mapped values never merge distinct objects.
    /// The mapping must be canonical for an original object across values that
    /// are subsequently combined.
    pub fn try_map_references<S, E>(
        &self,
        mut map: impl FnMut(&R) -> Result<S, E>,
    ) -> Result<Representation<S>, E> {
        let mut references = std::collections::BTreeMap::new();
        let mut fragments = Fragments::new();
        fragments.reserve(self.facts.fragments.len());
        for fragment in self.facts.fragments.iter() {
            let reference = match references.entry(Arc::as_ptr(&fragment.reference)) {
                std::collections::btree_map::Entry::Occupied(entry) => Arc::clone(entry.get()),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    Arc::clone(entry.insert(Arc::new(Reference {
                        interpretation: map(&fragment.reference.interpretation)?,
                        width: fragment.reference.width,
                        origin: ReferenceOrigin::of(&fragment.reference),
                    })))
                },
            };
            fragments.insert(Fragment {
                reference,
                source: fragment.source.clone(),
                destination: fragment.destination.clone(),
            });
        }
        Ok(Representation {
            lanes: self.lanes.clone(),
            facts: StorageRepresentation {
                initialized: self.facts.initialized.clone(),
                foreign: self.facts.foreign.clone(),
                fragments,
            },
        })
    }

    /// Capture the whole value's correlation partition before any member-wise
    /// interpretation. Equal interpretations do not merge reference objects.
    pub fn snapshot(&self) -> Result<RepresentationSnapshot<R>, RepresentationError>
    where
        R: Clone,
    {
        let mut boundaries = vec![0, self.len()];
        for range in self.facts.initialized.iter() {
            boundaries.extend([range.start, range.end]);
        }
        let mut fragments: Vec<_> = self.facts.fragments.iter().collect();
        fragments.sort_by_key(|fragment| fragment.destination.start);
        for fragment in &fragments {
            boundaries.extend([fragment.destination.start, fragment.destination.end]);
        }
        boundaries.sort_unstable();
        boundaries.dedup();

        let mut groups = std::collections::BTreeMap::new();
        let mut references = Vec::new();
        let mut runs = Vec::new();
        let mut initialized_runs = self.facts.initialized.iter().peekable();
        let mut fragment_index = 0;
        for &[start, end] in boundaries.array_windows() {
            let range = start..end;
            while initialized_runs
                .peek()
                .is_some_and(|run| run.end <= range.start)
            {
                initialized_runs.next();
            }
            let initialized = initialized_runs
                .peek()
                .is_some_and(|run| run.start <= range.start && range.end <= run.end);
            while fragments
                .get(fragment_index)
                .is_some_and(|fragment| fragment.destination.end <= range.start)
            {
                fragment_index += 1;
            }
            let fragment = fragments.get(fragment_index).filter(|fragment| {
                fragment.destination.start <= range.start && range.end <= fragment.destination.end
            });
            let bytes = if initialized {
                Some(self.initialized_bytes(range.clone())?.into())
            } else {
                None
            };
            if let Some(fragment) = fragment {
                // The pointer is only an alias lookup key. Group order follows
                // destination visits; it never follows pointer ordering.
                let group = *groups
                    .entry(reference_identity(&fragment.reference))
                    .or_insert_with(|| {
                        let group = references.len();
                        references.push(SnapshotReference {
                            interpretation: fragment.reference.interpretation.clone(),
                            width: fragment.reference.width,
                        });
                        group
                    });
                runs.push(RepresentationSnapshotRun::Reference {
                    group,
                    source: fragment.source.start + range.start - fragment.destination.start,
                    length: range.len(),
                    bytes,
                });
            } else if let Some(bytes) = bytes {
                runs.push(RepresentationSnapshotRun::Bytes(bytes));
            } else {
                runs.push(RepresentationSnapshotRun::Uninitialized(range.len()));
            }
        }
        Ok(RepresentationSnapshot {
            runs: runs.into_boxed_slice(),
            references: references.into_boxed_slice(),
        })
    }

    pub fn write_reference(
        &mut self,
        range: Range<usize>,
        bytes: &[u8],
        interpretation: R,
    ) -> Result<RetiredRepresentationReferences<R>, RefusedReferenceWrite<R>> {
        if let Err(error) = check(&range, self.len()) {
            return Err(RefusedReferenceWrite {
                interpretation,
                error,
            });
        }
        if range.len() != bytes.len() || range.is_empty() {
            return Err(RefusedReferenceWrite {
                interpretation,
                error: RepresentationError::Length,
            });
        }
        let donor = Reference::issue(interpretation, bytes.len());
        self.lanes[range.clone()].write_copy_of_slice(bytes);
        Ok(self.facts.record_reference(&range, donor))
    }

    pub fn reference(
        &self,
        range: Range<usize>,
    ) -> Result<ReferenceObservation<'_, R>, RepresentationError> {
        Ok(self.reference_object(range)?.interpretation())
    }

    /// Reconstruct a reference from initialized lanes. When combining donors,
    /// the domain sees the complete checked byte range and whether the donors
    /// share an original object. Neither implies equivalent interpretations.
    pub fn reference_with(
        &self,
        range: Range<usize>,
        mut equivalent: impl FnMut(&R, &R, bool, &[u8]) -> bool,
    ) -> Result<ReferenceObservation<'_, R>, RepresentationError> {
        let bytes = self.initialized_bytes(range.clone())?;
        Ok(self
            .reference_object_with(range, |left, right, same| {
                equivalent(left, right, same, bytes)
            })
            .interpretation())
    }

    pub fn reference_origin(
        &self,
        range: Range<usize>,
    ) -> Result<Option<ReferenceOrigin>, RepresentationError>
    where
        R: 'static,
    {
        Ok(self
            .complete_reference(range)?
            .map(|(_, origin)| origin.clone()))
    }

    /// Inspect the interpretation and original issuance together. Incomplete,
    /// mixed and absent references have no single original for this range.
    pub fn complete_reference(
        &self,
        range: Range<usize>,
    ) -> Result<Option<(&R, &ReferenceOrigin)>, RepresentationError>
    where
        R: 'static,
    {
        Ok(match self.reference_object(range)? {
            ReferenceObservation::Complete(reference) => {
                Some((&reference.interpretation, &reference.origin))
            },
            _ => None,
        })
    }

    fn reference_object(
        &self,
        range: Range<usize>,
    ) -> Result<ReferenceObservation<'_, Arc<Reference<R>>>, RepresentationError> {
        check(&range, self.len())?;
        Ok(self.reference_object_with(range, |_, _, same_original| same_original))
    }

    // Both entry points have checked the range. Only reference_with needs
    // initialized bytes; plain provenance inspection does not read the lanes.
    fn reference_object_with(
        &self,
        range: Range<usize>,
        mut equivalent: impl FnMut(&R, &R, bool) -> bool,
    ) -> ReferenceObservation<'_, Arc<Reference<R>>> {
        let fragments = self.facts.fragments.iter_from(range.start);
        let Some(first) = fragments.clone().next() else {
            return ReferenceObservation::Absent;
        };
        if first.destination.start >= range.end || range.is_empty() {
            return ReferenceObservation::Absent;
        }
        if first.destination == range
            && first.source == (0..range.len())
            && first.reference.width == range.len()
        {
            return ReferenceObservation::Complete(&first.reference);
        }
        let mut cursor = range.start;
        let mut selected: Option<&Arc<Reference<R>>> = None;
        let mut missing = false;
        for fragment in fragments {
            if fragment.destination.start >= range.end {
                break;
            }
            let Some(part) = intersect(&fragment.destination, &range) else {
                continue;
            };
            let source_start = fragment.source.start + part.start - fragment.destination.start;
            if source_start != part.start - range.start {
                return ReferenceObservation::Mixed;
            }
            if let Some(reference) = selected {
                if reference.width != fragment.reference.width
                    || !equivalent(
                        &reference.interpretation,
                        &fragment.reference.interpretation,
                        reference.origin == fragment.reference.origin,
                    )
                {
                    return ReferenceObservation::Mixed;
                }
            } else {
                selected = Some(&fragment.reference);
            }
            missing |= cursor != part.start;
            cursor = part.end;
        }
        match selected {
            None => ReferenceObservation::Absent,
            Some(reference) if missing || cursor != range.end || reference.width != range.len() => {
                ReferenceObservation::Incomplete
            },
            Some(reference) => ReferenceObservation::Complete(reference),
        }
    }
}

impl<R> fmt::Debug for Representation<R> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Representation")
            .field("length", &self.len())
            .field("initialized", &self.facts.initialized)
            .field("reference_fragments", &self.facts.fragments.len())
            .finish()
    }
}

fn reserve<T>(values: &mut Vec<T>, extra: usize) {
    crate::metadata_allocation(values.try_reserve(extra));
}

fn check(range: &Range<usize>, length: usize) -> Result<(), RepresentationError> {
    if range.start <= range.end && range.end <= length {
        Ok(())
    } else {
        Err(RepresentationError::Range)
    }
}

fn check_extent(length: usize) -> Result<(), RepresentationError> {
    if length <= isize::MAX as usize {
        Ok(())
    } else {
        Err(RepresentationError::Range)
    }
}

fn intersect(left: &Range<usize>, right: &Range<usize>) -> Option<Range<usize>> {
    let start = left.start.max(right.start);
    let end = left.end.min(right.end);
    (start < end).then_some(start..end)
}

/// Keep the displaced slot inline on a whole-reference replacement. A single
/// edit can retire its owner directly; compound moves gather all edits before
/// any reference may be released.
enum Displaced<R> {
    One(Fragment<R>),
    Range(Vec<Fragment<R>>),
}

impl<R> Displaced<R> {
    #[cfg(test)]
    fn len(&self) -> usize {
        match self {
            Self::One(_) => 1,
            Self::Range(fragments) => fragments.len(),
        }
    }

    fn append_to(self, retired: &mut Vec<Fragment<R>>) {
        match self {
            Self::One(f) => {
                reserve(retired, 1);
                retired.push(f);
            },
            Self::Range(mut fragments) => {
                if retired.is_empty() {
                    *retired = fragments;
                } else {
                    reserve(retired, fragments.len());
                    retired.append(&mut fragments);
                }
            },
        }
    }
}

impl<R> From<Displaced<R>> for RetiredFragments<R> {
    fn from(edit: Displaced<R>) -> Self {
        match edit {
            Displaced::One(f) => Self::Single {
                _reference: f.reference,
            },
            Displaced::Range(fragments) => Self::Edited(fragments),
        }
    }
}

/// Consume non-overlapping donor fragments relative to the destination. The
/// source may be either a lazy projection or a staged snapshot for aliasing moves.
fn replace_fragments<R>(
    current: &mut Fragments<R>,
    destination: &Range<usize>,
    donor: impl IntoIterator<Item = Fragment<R>>,
) -> Displaced<R> {
    let mut donor = donor.into_iter();
    let mut first = donor.next();
    // A whole pointer spanning the destination is necessarily the only donor.
    // It cannot coalesce with either neighbor: its source lanes already cover
    // the entire reference. Keep an existing index entry in place if possible.
    if let Some(f) = first
        .take_if(|f| f.destination == (0..destination.len()) && f.source == (0..f.reference.width))
    {
        match current.first_after(destination.start) {
            Some(id) if current.at(id).destination == *destination => {
                let slot = current.at_mut(id);
                if Arc::ptr_eq(&slot.reference, &f.reference) && slot.source == f.source {
                    return Displaced::Range(Vec::new());
                }
                return Displaced::One(std::mem::replace(slot, Fragment {
                    destination: destination.clone(),
                    ..f
                }));
            },
            id if id.is_none_or(|id| current.at(id).destination.start >= destination.end) => {
                current.reserve(1);
                current.insert(Fragment {
                    destination: destination.clone(),
                    ..f
                });
                return Displaced::Range(Vec::new());
            },
            _ => first = Some(f),
        }
    }
    let retired = current.drain(destination, first.is_some() || destination.is_empty());
    // A plain overwrite leaves a gap. If neither edge cuts a fragment there
    // is nothing to reinsert, even when retiring an entire stack frame.
    if first.is_none()
        && retired
            .first()
            .is_none_or(|f| f.destination.start >= destination.start)
        && retired
            .last()
            .is_none_or(|f| f.destination.end <= destination.end)
    {
        return Displaced::Range(retired);
    }
    let mut replacement = Vec::new();
    // The disjoint retired fragments can leave at most a prefix and suffix.
    reserve(&mut replacement, donor.size_hint().0.saturating_add(3));
    for fragment in &retired {
        if fragment.destination.start < destination.start {
            let length = destination.start - fragment.destination.start;
            replacement.push(Fragment {
                reference: Arc::clone(&fragment.reference),
                source: fragment.source.start..fragment.source.start + length,
                destination: fragment.destination.start..destination.start,
            });
        }
        if fragment.destination.end > destination.end {
            let length = fragment.destination.end - destination.end;
            replacement.push(Fragment {
                reference: Arc::clone(&fragment.reference),
                source: fragment.source.end - length..fragment.source.end,
                destination: destination.end..fragment.destination.end,
            });
        }
    }
    for mut fragment in first.into_iter().chain(donor) {
        debug_assert!(check(&fragment.destination, destination.len()).is_ok());
        if fragment.destination.is_empty() {
            continue;
        }
        fragment.destination.start += destination.start;
        fragment.destination.end += destination.start;
        reserve(&mut replacement, 1);
        replacement.push(fragment);
    }
    replacement.sort_unstable_by_key(|fragment| fragment.destination.start);
    coalesce_fragments(&mut replacement);
    current.reserve(replacement.len());
    for fragment in replacement {
        current.insert(fragment);
    }
    Displaced::Range(retired)
}

fn coalesce_fragments<R>(fragments: &mut Vec<Fragment<R>>) {
    let mut index = 1;
    while index < fragments.len() {
        let (joins, destination_end, source_end) = {
            let left = &fragments[index - 1];
            let right = &fragments[index];
            (
                left.destination.end == right.destination.start
                    && left.source.end == right.source.start
                    && Arc::ptr_eq(&left.reference, &right.reference),
                right.destination.end,
                right.source.end,
            )
        };
        if joins {
            fragments[index - 1].destination.end = destination_end;
            fragments[index - 1].source.end = source_end;
            fragments.remove(index);
        } else {
            index += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reference_ranges_find_clipped_slots_across_overwritten_lanes() {
        let mut value = Representation::uninitialized(1024).unwrap();
        for start in (0..256).step_by(4) {
            drop(
                value
                    .write_reference(start..start + 4, &[0; 4], ())
                    .unwrap(),
            );
        }
        for start in [400, 416, 432] {
            drop(
                value
                    .write_reference(start..start + 16, &[0; 16], ())
                    .unwrap(),
            );
        }
        // Only the two outside bytes survive. Both slots still intersect
        // 415..433, despite neither surviving fragment lying in the query.
        drop(value.fill_initialized(401..447, 0).unwrap());
        assert_eq!(
            value
                .facts
                .fragments
                .slot_candidates(&(415..433), 16)
                .count(),
            2
        );
        let query = |range| {
            value
                .facts
                .reference_ranges_up_to(range, value.len(), 16)
                .unwrap()
        };
        assert_eq!(query(415..433), [0..1, 17..18]);
        assert_eq!(
            value.facts.reference_ranges(415..433, value.len()).unwrap(),
            query(415..433)
        );
        assert!(
            value
                .facts
                .reference_ranges_up_to(400..448, value.len(), 8)
                .unwrap()
                .is_empty()
        );
        assert!(query(416..432).is_empty());
        assert!(query(415..415).is_empty());
        assert_eq!(query(398..450), [2..18, 34..50]);
        assert_eq!(value.reference_ranges().unwrap().len(), 66);
    }

    #[test]
    fn sparse_end_edits_keep_order_and_reference_identity_across_index_growth() {
        let mut slots = Representation::uninitialized(4096).unwrap();
        drop(slots.write_reference(4088..4096, &[7; 8], 7).unwrap());
        drop(slots.write_reference(4080..4088, &[6; 8], 6).unwrap());
        let donor = slots.project(4080..4096).unwrap();
        drop(slots.fill_initialized(4083..4092, 1).unwrap());
        assert!(matches!(
            slots.reference(4080..4088).unwrap(),
            ReferenceObservation::Incomplete
        ));
        drop(slots.replace(4083..4092, &donor, 3..12).unwrap());
        for start in (0..FLAT_LIMIT).rev() {
            drop(
                slots
                    .write_reference(start..start + 1, &[1], start)
                    .unwrap(),
            );
        }
        drop(slots.fill_initialized(1..FLAT_LIMIT, 0).unwrap());
        assert_eq!(
            slots
                .reference_slices()
                .map(|(&id, ..)| id)
                .collect::<Vec<_>>(),
            [0, 6, 7]
        );
        assert!(matches!(
            slots.reference(4088..4096).unwrap(),
            ReferenceObservation::Complete(&7)
        ));
    }

    #[test]
    fn copying_a_physical_prefix_uses_only_its_byte_facts() {
        let arena = crate::Arena::reserve(64).unwrap();
        let span = arena.commit(0, 16).unwrap();
        let prefix = span.subspan(0..4).unwrap();
        let mut physical = StorageRepresentation::uninitialized();
        let mut src = Representation::initialized(&[4; 16]).unwrap();
        drop(src.write_reference(8..16, &[1; 8], 7).unwrap());
        let mut dst = Representation::uninitialized(16).unwrap();
        // SAFETY: the prefix shares its origin with the full physical span;
        // both are exclusively held, disjoint from the detached values.
        unsafe {
            drop(physical.write_repr(&span, 0..16, &src).unwrap());
            drop(
                physical
                    .read_repr_into(&prefix, 0..4, &mut dst, 0..4)
                    .unwrap(),
            );
        }
        assert_eq!(dst.plain_bytes(0..4).unwrap(), Some(&[4; 4][..]));
        assert_eq!(
            dst.initialization_state(4..16).unwrap(),
            InitializationState::Uninitialized
        );
        assert!(matches!(
            dst.reference(8..16).unwrap(),
            ReferenceObservation::Absent
        ));
    }

    #[test]
    fn disjoint_transfer_clips_both_outer_references_and_keeps_each_inner_one() {
        let mut donor = Representation::uninitialized(24).unwrap();
        for id in 0..6u8 {
            let start = usize::from(id) * 4;
            drop(
                donor
                    .write_reference(start..start + 4, &[id; 4], id)
                    .unwrap(),
            );
        }
        let mut target = Representation::uninitialized(24).unwrap();
        drop(target.replace(1..21, &donor, 2..22).unwrap());
        let expected = [
            (&0, 1..3, 2..4, 4),
            (&1, 3..7, 0..4, 4),
            (&2, 7..11, 0..4, 4),
            (&3, 11..15, 0..4, 4),
            (&4, 15..19, 0..4, 4),
            (&5, 19..21, 0..2, 4),
        ];
        assert_eq!(target.reference_slices().collect::<Vec<_>>(), expected);
        let detached = target.project(0..21).unwrap();
        drop(target);
        drop(donor);
        assert_eq!(detached.reference_slices().collect::<Vec<_>>(), expected);
    }

    #[test]
    fn plain_copy_joins_runs_without_losing_neighboring_provenance() {
        let mut dst = Representation::<u8>::uninitialized(16).unwrap();
        drop(dst.write_reference(0..4, &[1; 4], 42).unwrap());
        drop(dst.write_initialized(6..7, &[2]).unwrap());
        let foreign = Representation::foreign_bytes(&[3; 4]).unwrap();
        drop(dst.replace(10..14, &foreign, 0..4).unwrap());

        let plain = Representation::initialized(&[4; 12]).unwrap();
        assert!(!dst.replace(2..12, &plain, 1..11).unwrap().is_empty());
        assert_eq!(dst.plain_bytes(2..12).unwrap(), Some(&[4; 10][..]));
        assert!(dst.initialized_bytes(0..14).is_ok());
        assert!(dst.initialized_bytes(14..15).is_err());
        assert!(dst.is_foreign_origin(12..14).unwrap());
        assert!(matches!(
            dst.reference(0..4).unwrap(),
            ReferenceObservation::Incomplete
        ));
        assert!(dst.replace(2..12, &plain, 1..11).unwrap().is_empty());
    }

    #[test]
    fn detached_fill_retires_only_intersecting_facts() {
        let mut value = Representation::<u8>::uninitialized(16).unwrap();
        drop(value.write_reference(0..8, &[1; 8], 7).unwrap());
        assert!(!value.fill_initialized(4..12, 0xAB).unwrap().is_empty());
        assert_eq!(value.initialized_bytes(4..12).unwrap(), &[0xAB; 8]);
        assert!(matches!(
            value.reference(0..8).unwrap(),
            ReferenceObservation::Incomplete
        ));
        assert!(value.initialized_bytes(12..13).is_err());
        assert!(value.fill_initialized(6..6, 0).unwrap().is_empty());
        assert!(value.fill_initialized(12..17, 0).is_err());
        assert!(value.initialized_bytes(12..13).is_err());
    }

    #[test]
    fn physical_range_transfer_preserves_partial_reference_unknown_and_foreign_lanes() {
        let arena = crate::Arena::reserve(64).unwrap();
        let span = arena.commit(0, 64).unwrap();
        let mut partitioned = ArenaRepresentation::default();
        // Split the reference between indexes, then rejoin it on a later write.
        partitioned.prefer_dense_prefix(32..32 + 64 * 1024);
        exercise_transfer(&span, StorageRepresentation::uninitialized());
        exercise_transfer(&span, partitioned);
    }

    fn exercise_transfer(
        span: &crate::RawSpan<'_>,
        mut physical: StorageRepresentation<&'static str, impl ByteFacts>,
    ) {
        let mut src = Representation::uninitialized(24).unwrap();
        drop(src.write_reference(4..12, &[7; 8], "ref").unwrap());
        drop(
            src.replace(
                14..16,
                &Representation::foreign_bytes(&[8; 2]).unwrap(),
                0..2,
            )
            .unwrap(),
        );
        drop(src.write_initialized(16..18, &[9; 2]).unwrap());
        // SAFETY: the test exclusively owns the mapping and its shadow; source
        // and projected bytes live in disjoint detached allocations.
        unsafe {
            drop(
                physical
                    .write_repr_range(span, 30..42, &src, 6..18)
                    .unwrap(),
            );
            let mut dst = Representation::initialized(&[0; 12]).unwrap();
            drop(
                physical
                    .read_repr_into(span, 30..42, &mut dst, 0..12)
                    .unwrap(),
            );
            assert!(dst.plain_bytes(0..6).unwrap().is_none());
            assert_eq!(dst.reference_slices().next().unwrap().1, 0..6);
            assert_eq!(
                dst.initialization_state(6..8).unwrap(),
                InitializationState::Uninitialized
            );
            assert!(dst.is_foreign_origin(8..10).unwrap());
            assert!(dst.plain_bytes(8..10).unwrap().is_none());
            assert_eq!(dst.plain_bytes(10..12).unwrap(), Some(&[9; 2][..]));
            drop(physical.write_repr_range(span, 28..30, &src, 4..6).unwrap());
            let joined = physical.load_repr(span, 28..36).unwrap();
            assert!(matches!(
                joined.reference(0..8).unwrap(),
                ReferenceObservation::Complete(&"ref")
            ));
        }
    }

    #[test]
    fn foreign_byte_origin_survives_projection_overlap_and_source_replacement() {
        let foreign = Representation::<()>::foreign_bytes(&[0x31; 8]).unwrap();
        let mut value = Representation::initialized(&[0x72; 24]).unwrap();
        drop(value.replace(8..16, &foreign, 0..8).unwrap());
        drop(value.copy_within(8..16, 12..20).unwrap());
        assert!(!value.has_foreign_origin(0..8).unwrap());
        assert!(value.has_foreign_origin(8..12).unwrap());
        assert!(
            value
                .project(12..20)
                .unwrap()
                .has_foreign_origin(0..8)
                .unwrap()
        );
        drop(value.write_initialized(12..16, &[0x31; 4]).unwrap());
        assert!(!value.has_foreign_origin(12..16).unwrap());
        assert!(value.has_foreign_origin(12..20).unwrap());
        drop(value.write_initialized(16..20, &[0x31; 4]).unwrap());
        assert!(!value.has_foreign_origin(12..20).unwrap());
    }

    #[test]
    fn prepared_replacement_and_cyclic_moves_transfer_foreign_origin_together() {
        let foreign = Representation::<()>::foreign_bytes(&[0x31; 8]).unwrap();
        let plain = Representation::initialized(&[0x72; 8]).unwrap();
        let mut value = Representation::initialized(&[0x14; 16]).unwrap();
        let edit = value
            .prepare_replace_and_parallel_move(&[(0..8, &foreign), (8..16, &plain)], &[
                (0..8, 8..16),
                (8..16, 0..8),
            ])
            .unwrap();
        drop(edit.commit());
        assert_eq!(value.initialized_bytes(0..16).unwrap(), &[
            0x72, 0x72, 0x72, 0x72, 0x72, 0x72, 0x72, 0x72, 0x31, 0x31, 0x31, 0x31, 0x31, 0x31,
            0x31, 0x31
        ]);
        assert!(!value.has_foreign_origin(0..8).unwrap());
        assert!(value.has_foreign_origin(8..16).unwrap());
    }

    #[test]
    fn copied_foreign_origin_survives_later_source_replacement() {
        let mut source = Representation::<()>::foreign_bytes(&[0x31; 8]).unwrap();
        let mut destination = Representation::initialized(&[0x72; 8]).unwrap();
        drop(destination.replace(0..8, &source, 0..8).unwrap());
        assert!(destination.has_foreign_origin(0..8).unwrap());

        drop(source.write_initialized(0..8, &[0x31; 8]).unwrap());
        assert!(!source.has_foreign_origin(0..8).unwrap());
        assert!(destination.has_foreign_origin(0..8).unwrap());
    }

    fn fragment_keys_and_values(fragments: &Fragments<usize>) -> Vec<(usize, usize)> {
        fragments
            .iter()
            .map(|fragment| {
                (
                    fragment.destination.start,
                    fragment.reference.interpretation,
                )
            })
            .collect()
    }

    #[test]
    fn ordered_fragment_edits_keep_destination_order_and_reuse_vacant_slots() {
        for order in [
            (0..64).collect::<Vec<_>>(),
            (0..64).rev().collect(),
            (0..32).flat_map(|index| [index, 63 - index]).collect(),
        ] {
            let mut fragments = Fragments::new();
            fragments.reserve(64);
            for key in order {
                fragments.insert(Fragment {
                    reference: Arc::new(Reference {
                        interpretation: key,
                        width: 4,
                        origin: ReferenceOrigin::new(),
                    }),
                    source: 0..4,
                    destination: key * 8..key * 8 + 4,
                });
            }
            assert_eq!(
                fragment_keys_and_values(&fragments),
                (0..64).map(|key| (key * 8, key)).collect::<Vec<_>>()
            );
            let capacity = fragments.slots.capacity();
            for key in (0..64).step_by(2) {
                let removed = fragments.drain(&(key * 8..key * 8 + 4), false);
                assert_eq!(removed.len(), 1);
                assert_eq!(removed[0].reference.interpretation, key);
                assert_eq!(
                    fragment_keys_and_values(&fragments),
                    (0..64)
                        .filter(|candidate| candidate % 2 == 1 || *candidate > key)
                        .map(|candidate| (candidate * 8, candidate))
                        .collect::<Vec<_>>()
                );
            }
            for key in (0..64).step_by(2) {
                fragments.insert(Fragment {
                    reference: Arc::new(Reference {
                        interpretation: key + 100,
                        width: 4,
                        origin: ReferenceOrigin::new(),
                    }),
                    source: 0..4,
                    destination: key * 8..key * 8 + 4,
                });
                assert_eq!(
                    fragment_keys_and_values(&fragments),
                    (0..64)
                        .filter(|candidate| candidate % 2 == 1 || *candidate <= key)
                        .map(|candidate| {
                            let value = if candidate % 2 == 0 && candidate <= key {
                                candidate + 100
                            } else {
                                candidate
                            };
                            (candidate * 8, value)
                        })
                        .collect::<Vec<_>>()
                );
            }
            assert_eq!(fragments.slots.capacity(), capacity);
            assert_eq!(
                fragments
                    .iter_from(8 * 47 + 5)
                    .take(3)
                    .map(|fragment| fragment.destination.start)
                    .collect::<Vec<_>>(),
                [8 * 48, 8 * 49, 8 * 50]
            );
        }
    }

    #[test]
    fn whole_reference_overwrite_holds_the_displaced_owner_inline() {
        let old = Arc::new(());
        let mut value = Representation::uninitialized(16).unwrap();
        drop(
            value
                .write_reference(4..12, &[1; 8], Arc::clone(&old))
                .unwrap(),
        );
        let retired = value.write_reference(4..12, &[1; 8], Arc::new(())).unwrap();
        assert!(matches!(
            &retired.fragments,
            RetiredFragments::Single { .. }
        ));
        assert_eq!(Arc::strong_count(&old), 2);
        drop(retired);
        assert_eq!(Arc::strong_count(&old), 1);
        let retired = value.attach_interpretation(4..12, old).unwrap();
        assert!(matches!(retired.fragments, RetiredFragments::Single { .. }));
    }

    #[test]
    fn plain_overwrite_drains_multiple_leaves_preserving_only_the_cut_edges() {
        let mut value = Representation::uninitialized(512).unwrap();
        for start in (0..512).step_by(8) {
            drop(
                value
                    .write_reference(start..start + 8, &[1; 8], start)
                    .unwrap(),
            );
        }
        let retired = value.fill_initialized(12..501, 0).unwrap();
        assert!(!retired.is_empty());
        let ranges = value
            .reference_slices()
            .map(|(owner, dest, source, _)| (*owner, source, dest))
            .collect::<Vec<_>>();
        assert_eq!(ranges, [
            (0, 0..8, 0..8),
            (8, 0..4, 8..12),
            (496, 5..8, 501..504),
            (504, 0..8, 504..512)
        ]);
        assert_eq!(value.plain_bytes(12..501).unwrap().unwrap(), &[0; 489]);
        assert!(value.plain_bytes(12..502).unwrap().is_none());

        // Drain the clone down to one fragment, then reuse a slot for its
        // touching right neighbor. The survivor must not link into the free list.
        let mut copy = value.facts.fragments.clone_store();
        let mut removed = copy.drain(&(8..512), false).into_iter();
        assert_eq!(removed.len(), 3);
        assert_eq!(fragment_keys_and_values(&copy), [(0, 0)]);
        copy.insert(removed.next().unwrap());
        assert_eq!(fragment_keys_and_values(&copy), [(0, 0), (8, 8)]);

        // The now-empty index must accept a new head before a reused tail.
        let pair = copy.drain(&(0..12), false);
        assert_eq!(pair.len(), 2);
        assert!(copy.is_empty());
        assert!(copy.iter().next().is_none());
        for fragment in pair.into_iter().rev() {
            copy.insert(fragment);
        }
        assert_eq!(fragment_keys_and_values(&copy), [(0, 0), (8, 8)]);
        assert_eq!(copy.iter_from(8).next().unwrap().source, 0..4);
        assert!(copy.iter_from(12).next().is_none());
        assert_eq!(fragment_keys_and_values(&value.facts.fragments), [
            (0, 0),
            (8, 8),
            (501, 496),
            (504, 504)
        ]);
    }

    #[test]
    fn replacing_a_fragment_range_keeps_unrelated_slots_stable_within_reserved_capacity() {
        let mut fragments = Fragments::new();
        fragments.reserve(8);
        for destination in [0..8, 16..24, 48..56] {
            fragments.insert(Fragment {
                reference: Arc::new(Reference {
                    interpretation: destination.start,
                    width: destination.len(),
                    origin: ReferenceOrigin::new(),
                }),
                source: 0..destination.len(),
                destination,
            });
        }
        let unrelated = fragments.get(48).unwrap() as *const Fragment<usize>;
        // The reserved slot vector cannot move during this edit.
        let slots = fragments.slots.as_ptr();
        let retired = replace_fragments(&mut fragments, &(18..22), []);
        assert_eq!(fragments.slots.as_ptr(), slots);
        assert_eq!(fragments.get(48).unwrap() as *const _, unrelated);
        assert_eq!(
            fragments
                .iter()
                .map(|fragment| fragment.destination.clone())
                .collect::<Vec<_>>(),
            [0..8, 16..18, 22..24, 48..56]
        );
        assert_eq!(retired.len(), 1);
    }

    #[test]
    fn replacement_includes_adjacent_fragments_for_reference_coalescing() {
        let mut fragments = Fragments::new();
        fragments.reserve(4);
        let reference = Arc::new(Reference {
            interpretation: 73,
            width: 12,
            origin: ReferenceOrigin::new(),
        });
        for (source, destination) in [(0..4, 0..4), (4..8, 4..8), (8..12, 8..12)] {
            fragments.insert(Fragment {
                reference: Arc::clone(&reference),
                source,
                destination,
            });
        }

        let retired = replace_fragments(&mut fragments, &(4..8), [Fragment {
            reference: Arc::clone(&reference),
            source: 4..8,
            destination: 0..4,
        }]);

        assert_eq!(retired.len(), 3);
        assert_eq!(
            fragments
                .iter()
                .map(|fragment| (fragment.destination.clone(), fragment.source.clone()))
                .collect::<Vec<_>>(),
            [(0..12, 0..12)]
        );
        assert!(Arc::ptr_eq(
            &fragments.get(0).unwrap().reference,
            &reference
        ));
    }

    #[test]
    fn empty_replacement_preserves_boundary_coalescing() {
        let mut fragments = Fragments::new();
        fragments.reserve(2);
        let reference = Arc::new(Reference {
            interpretation: 73,
            width: 8,
            origin: ReferenceOrigin::new(),
        });
        for (source, destination) in [(0..4, 0..4), (4..8, 4..8)] {
            fragments.insert(Fragment {
                reference: Arc::clone(&reference),
                source,
                destination,
            });
        }

        let retired = replace_fragments(&mut fragments, &(4..4), []);

        assert_eq!(retired.len(), 2);
        assert_eq!(
            fragments
                .iter()
                .map(|fragment| (fragment.destination.clone(), fragment.source.clone()))
                .collect::<Vec<_>>(),
            [(0..8, 0..8)]
        );
    }

    #[test]
    fn replaced_reference_owners_are_retained_until_the_edit_is_released() {
        struct Tracked(Arc<std::sync::atomic::AtomicUsize>);

        impl Drop for Tracked {
            fn drop(&mut self) {
                self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }

        let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut fragments = Fragments::new();
        fragments.reserve(8);
        for destination in [0..8, 16..24, 48..56] {
            fragments.insert(Fragment {
                reference: Arc::new(Reference {
                    interpretation: Tracked(Arc::clone(&drops)),
                    width: 8,
                    origin: ReferenceOrigin::new(),
                }),
                source: 0..8,
                destination,
            });
        }

        let retired = replace_fragments(&mut fragments, &(18..22), []);
        assert_eq!(drops.load(std::sync::atomic::Ordering::Relaxed), 0);
        drop(retired);
        assert_eq!(drops.load(std::sync::atomic::Ordering::Relaxed), 0);

        let retired = replace_fragments(&mut fragments, &(16..24), []);
        assert_eq!(drops.load(std::sync::atomic::Ordering::Relaxed), 0);
        drop(retired);
        assert_eq!(drops.load(std::sync::atomic::Ordering::Relaxed), 1);
        drop(fragments);
        assert_eq!(drops.load(std::sync::atomic::Ordering::Relaxed), 3);
    }

    #[test]
    fn oversized_representation_extent_returns_a_range_error() {
        assert!(matches!(
            Representation::<()>::uninitialized(usize::MAX),
            Err(RepresentationError::Range)
        ));
        let mut value = Representation::<()>::initialized(&[31, 73]).unwrap();
        assert!(matches!(
            value.resize_uninitialized(usize::MAX),
            Err(RepresentationError::Range)
        ));
        assert_eq!(value.initialized_bytes(0..2).unwrap(), &[31, 73]);
    }

    #[test]
    fn independent_projections_keep_one_original_reference_when_fragments_rejoin() {
        let mut original = Representation::uninitialized(8).unwrap();
        drop(
            original
                .write_reference(0..8, &[0x37; 8], "original")
                .unwrap(),
        );
        let first = original.try_map_references(|_| Ok::<_, ()>(91)).unwrap();
        let second = original.try_map_references(|_| Ok::<_, ()>(91)).unwrap();
        drop(original);
        let mut joined = Representation::uninitialized(8).unwrap();
        drop(joined.replace(0..4, &first, 0..4).unwrap());
        drop(joined.replace(4..8, &second, 4..8).unwrap());
        assert!(matches!(
            joined.reference(0..8).unwrap(),
            ReferenceObservation::Complete(&91)
        ));
        assert_eq!(joined.snapshot().unwrap().references().len(), 1);
    }

    #[test]
    fn projections_of_distinct_equal_references_still_form_a_mixed_value() {
        let mut original = Representation::uninitialized(8).unwrap();
        drop(
            original
                .write_reference(0..8, &[0x37; 8], "original")
                .unwrap(),
        );
        let mut separate = Representation::uninitialized(8).unwrap();
        drop(
            separate
                .write_reference(0..8, &[0x37; 8], "original")
                .unwrap(),
        );
        let first = original.try_map_references(|_| Ok::<_, ()>(91)).unwrap();
        let second = separate.try_map_references(|_| Ok::<_, ()>(91)).unwrap();
        let mut joined = Representation::uninitialized(8).unwrap();
        drop(joined.replace(0..4, &first, 0..4).unwrap());
        drop(joined.replace(4..8, &second, 4..8).unwrap());
        assert!(matches!(
            joined.reference(0..8).unwrap(),
            ReferenceObservation::Mixed
        ));
        assert_eq!(joined.snapshot().unwrap().references().len(), 2);
    }

    #[test]
    fn materialized_reference_keeps_its_logical_origin_during_interpretation_projection() {
        let logical = Representation::from_reference([0; 8], 91);
        let origin = logical.reference_origin(0..8).unwrap().unwrap();
        let physical = Representation::from_reference_with_origin([0x73; 8], "physical", origin);
        let projected = physical.try_map_references(|_| Ok::<_, ()>(91)).unwrap();
        let mut joined = Representation::uninitialized(8).unwrap();
        drop(joined.replace(0..4, &logical, 0..4).unwrap());
        drop(joined.replace(4..8, &projected, 4..8).unwrap());
        assert!(matches!(
            joined.reference(0..8).unwrap(),
            ReferenceObservation::Complete(&91)
        ));
        assert_eq!(joined.snapshot().unwrap().references().len(), 1);
    }

    #[test]
    fn mapping_references_preserves_alias_partitions_and_uninitialized_lanes() {
        let mut first = Representation::uninitialized(8).unwrap();
        drop(first.write_reference(0..8, &[0x37; 8], "first").unwrap());
        let mut second = Representation::uninitialized(8).unwrap();
        drop(second.write_reference(0..8, &[0x79; 8], "second").unwrap());
        let mut value = Representation::uninitialized(24).unwrap();
        drop(value.replace(0..4, &first, 0..4).unwrap());
        drop(value.replace(12..16, &first, 4..8).unwrap());
        drop(value.replace(16..24, &second, 0..8).unwrap());
        let mut calls = 0;
        let mapped = value
            .try_map_references(|_| {
                calls += 1;
                Ok::<_, ()>(41)
            })
            .unwrap();
        assert_eq!(
            calls, 2,
            "one mapping per original reference, not per fragment"
        );
        let snapshot = mapped.snapshot().unwrap();
        assert_eq!(snapshot.references().len(), 2);
        assert!(
            snapshot
                .references()
                .iter()
                .all(|reference| reference.interpretation == 41)
        );
        assert_eq!(snapshot.runs(), value.snapshot().unwrap().runs());
        assert!(matches!(
            snapshot.runs()[1],
            RepresentationSnapshotRun::Uninitialized(8)
        ));
    }

    #[test]
    fn snapshot_preserves_padding_bytes_and_uninitialized_gaps() {
        let mut value = Representation::<()>::uninitialized(16).unwrap();
        drop(value.write_initialized(0..1, &[0x23]).unwrap());
        drop(value.write_initialized(2..4, &[0x79, 0xAB]).unwrap());
        drop(value.write_initialized(8..16, &[0x51; 8]).unwrap());
        let copied = value.project(0..16).unwrap();
        drop(value.write_initialized(0..16, &[0; 16]).unwrap());

        assert_eq!(copied.snapshot().unwrap().runs(), &[
            RepresentationSnapshotRun::Bytes(vec![0x23].into_boxed_slice()),
            RepresentationSnapshotRun::Uninitialized(1),
            RepresentationSnapshotRun::Bytes(vec![0x79, 0xAB].into_boxed_slice()),
            RepresentationSnapshotRun::Uninitialized(4),
            RepresentationSnapshotRun::Bytes(vec![0x51; 8].into_boxed_slice()),
        ]);
    }

    #[test]
    fn snapshot_keeps_equal_reference_interpretations_in_distinct_correlation_groups() {
        let mut first = Representation::uninitialized(8).unwrap();
        drop(first.write_reference(0..8, &[0x37; 8], "same").unwrap());
        let mut second = Representation::uninitialized(8).unwrap();
        drop(second.write_reference(0..8, &[0x37; 8], "same").unwrap());
        let mut mixed = Representation::uninitialized(8).unwrap();
        drop(mixed.replace(0..4, &first, 0..4).unwrap());
        drop(mixed.replace(4..8, &second, 4..8).unwrap());
        assert!(matches!(
            mixed.reference(0..8).unwrap(),
            ReferenceObservation::Mixed
        ));

        let snapshot = mixed.snapshot().unwrap();
        assert_eq!(snapshot.references().len(), 2);
        assert_eq!(snapshot.references()[0].interpretation, "same");
        assert_eq!(snapshot.references()[1].interpretation, "same");
        assert_eq!(snapshot.runs(), &[
            RepresentationSnapshotRun::Reference {
                group: 0,
                source: 0,
                length: 4,
                bytes: Some(vec![0x37; 4].into_boxed_slice()),
            },
            RepresentationSnapshotRun::Reference {
                group: 1,
                source: 4,
                length: 4,
                bytes: Some(vec![0x37; 4].into_boxed_slice()),
            },
        ]);
    }

    #[test]
    fn snapshot_numbers_aliases_across_the_whole_value_before_member_projection() {
        let mut donor = Representation::uninitialized(8).unwrap();
        drop(donor.write_reference(0..8, &[0x69; 8], "donor").unwrap());
        let mut value = Representation::uninitialized(16).unwrap();
        drop(value.replace(0..4, &donor, 0..4).unwrap());
        drop(value.replace(12..16, &donor, 4..8).unwrap());

        let snapshot = value.snapshot().unwrap();
        assert_eq!(snapshot.references().len(), 1);
        assert_eq!(snapshot.runs(), &[
            RepresentationSnapshotRun::Reference {
                group: 0,
                source: 0,
                length: 4,
                bytes: Some(vec![0x69; 4].into_boxed_slice()),
            },
            RepresentationSnapshotRun::Uninitialized(8),
            RepresentationSnapshotRun::Reference {
                group: 0,
                source: 4,
                length: 4,
                bytes: Some(vec![0x69; 4].into_boxed_slice()),
            },
        ]);
    }

    #[test]
    fn native_reachability_does_not_follow_fragments_across_an_empty_range() {
        let mut value = Representation::uninitialized(8).unwrap();
        drop(
            value
                .write_reference(0..8, &11_u64.to_le_bytes(), "pointer")
                .unwrap(),
        );
        assert_eq!(value.facts.interpretations(4..4, 8).unwrap().count(), 0);
        assert_eq!(value.facts.interpretations(0..8, 8).unwrap().count(), 1);
    }

    #[test]
    fn native_reachability_keeps_split_and_reused_slots_in_destination_order() {
        let mut value = Representation::uninitialized(40).unwrap();
        for start in [16, 0, 32, 8, 24] {
            drop(
                value
                    .write_reference(start..start + 8, &[0; 8], start)
                    .unwrap(),
            );
        }
        drop(value.fill_initialized(8..16, 0).unwrap());
        drop(value.fill_initialized(20..22, 0).unwrap());
        drop(
            value
                .replace_and_parallel_move(&[], &[(0..8, 8..16)])
                .unwrap(),
        );
        let edges = |facts: &StorageRepresentation<usize>| {
            facts
                .interpretations(15..25, 40)
                .unwrap()
                .copied()
                .collect::<Vec<_>>()
        };
        assert_eq!(edges(&value.facts), [0, 16, 16, 24]);
        drop(value.facts.mark_foreign_writable(16..24, 40, 99).unwrap());
        assert_eq!(edges(&value.facts), [0, 99, 99, 24]);
    }

    #[test]
    fn initialization_state_distinguishes_absent_partial_and_complete_ranges() {
        let mut value = Representation::<()>::uninitialized(8).unwrap();
        assert_eq!(
            value.initialization_state(0..8).unwrap(),
            InitializationState::Uninitialized
        );
        drop(value.write_initialized(2..4, &[3, 5]).unwrap());
        assert_eq!(
            value.initialization_state(0..8).unwrap(),
            InitializationState::PartiallyInitialized
        );
        assert_eq!(
            value.initialization_state(2..4).unwrap(),
            InitializationState::Initialized
        );
        drop(value.write_initialized(0..2, &[7, 9]).unwrap());
        drop(value.write_initialized(4..8, &[11, 13, 17, 19]).unwrap());
        assert_eq!(
            value.initialization_state(0..8).unwrap(),
            InitializationState::Initialized
        );
    }

    #[test]
    fn foreign_load_uses_fresh_lanes_without_old_reference_fragments() {
        let arena = crate::Arena::reserve(16).unwrap();
        let storage = arena.commit(0, 16).unwrap();
        let mut facts = StorageRepresentation::uninitialized();
        let pointer = 0x1234_u64;
        let mut old = Representation::uninitialized(8).unwrap();
        drop(
            old.write_reference(0..8, &pointer.to_ne_bytes(), "old")
                .unwrap(),
        );
        // SAFETY: this test exclusively owns the mapping and shadow facts.
        unsafe {
            storage.fill(0);
            drop(facts.write_repr(&storage, 0..8, &old).unwrap());
            storage
                .subspan(0..8)
                .unwrap()
                .write_bytes(&0x5678_u64.to_ne_bytes())
                .unwrap();

            let mut fresh = facts.load_foreign_repr(&storage, 0..8).unwrap();
            assert!(fresh.initialized_bytes(0..8).is_err());
            // The exact scalar above was initialized by the native write.
            fresh.mark_foreign_initialized(0..8).unwrap();
            assert_eq!(
                fresh.initialized_bytes(0..8).unwrap(),
                &0x5678_u64.to_ne_bytes()
            );
            assert!(fresh.has_foreign_origin(0..8).unwrap());
            assert!(matches!(
                fresh.reference(0..8).unwrap(),
                ReferenceObservation::Absent
            ));

            let unknown = facts.load_foreign_repr(&storage, 8..16).unwrap();
            assert!(unknown.has_foreign_origin(0..8).unwrap());
            assert!(matches!(
                unknown.initialized_bytes(0..8),
                Err(RepresentationError::Uninitialized(_))
            ));
        }
    }

    #[test]
    fn adjacent_reference_is_neither_selected_nor_exposed() {
        let mut bytes = Representation::<&str>::initialized(&[0; 16]).unwrap();
        drop(
            bytes
                .write_reference(0..8, &7_u64.to_le_bytes(), "left")
                .unwrap(),
        );
        let facts = &mut bytes.facts;
        assert_eq!(facts.interpretations(8..16, 16).unwrap().next(), None);
        assert!(facts.is_plain_initialized(8..16, 16).unwrap());
        assert!(!facts.is_plain_initialized(7..9, 16).unwrap());
        drop(facts.mark_foreign_writable(8..16, 16, "foreign").unwrap());
        assert_eq!(
            facts.interpretations(0..8, 16).unwrap().next(),
            Some(&"left")
        );
        assert!(!facts.is_plain_initialized(8..16, 16).unwrap());
    }

    #[test]
    fn foreign_exposure_expires_initializedness_without_observing_lanes() {
        let original = Representation::from_reference(0x1234_u64.to_le_bytes(), "old target");
        let mut facts = original.facts;
        assert!(facts.check_initialized(0..8, 8).is_ok());
        drop(
            facts
                .mark_foreign_writable(0..8, 8, "unknown target")
                .unwrap(),
        );
        assert!(matches!(
            facts.check_initialized(0..8, 8),
            Err(RepresentationError::Uninitialized(_))
        ));
        assert_eq!(
            facts
                .interpretations(0..8, 8)
                .unwrap()
                .copied()
                .collect::<Vec<_>>(),
            ["unknown target"]
        );
    }

    #[test]
    fn external_representation_is_detached_without_observing_padding() {
        let mut source = [
            MaybeUninit::new(7_u8),
            MaybeUninit::uninit(),
            MaybeUninit::new(3),
        ];
        let address = source.as_ptr() as u64;
        // SAFETY: this test owns the full readable source for the copy, including
        // the uninitialized middle lane, and no other thread uses it.
        let value =
            unsafe { Representation::<()>::load_external_repr(address, source.len()) }.unwrap();
        source[0].write(9);
        assert!(value.is_foreign_origin(0..3).unwrap());
        assert!(value.initialized_bytes(0..1).is_err());
        assert!(value.initialized_bytes(1..2).is_err());
        assert!(
            value
                .facts
                .interpretations(0..3, 3)
                .unwrap()
                .next()
                .is_none()
        );
        // SAFETY: only the two initialized lanes are observed, never the gap.
        unsafe {
            assert_eq!(value.typed_bytes(0..1).unwrap(), [7]);
            assert_eq!(value.typed_bytes(2..3).unwrap(), [3]);
        }
        // SAFETY: an empty extent requires no live source.
        let empty = unsafe { Representation::<()>::load_external_repr(0, 0) }.unwrap();
        assert_eq!(empty.len(), 0);
        assert!(!empty.has_foreign_origin(0..0).unwrap());
    }

    #[test]
    fn typed_bytes_require_private_lanes_and_preserve_fragmented_origins() {
        let mut value = Representation::from_reference([1; 8], "issued");
        let native = Representation::foreign_opaque(&[MaybeUninit::new(2); 4]).unwrap();
        drop(value.replace(4..8, &native, 0..4).unwrap());
        drop(
            value
                .replace(3..4, &Representation::uninitialized(1).unwrap(), 0..1)
                .unwrap(),
        );
        // SAFETY: exactly the native suffix is promised initialized; the
        // private gap must be checked without forming a slice over it.
        unsafe {
            assert!(matches!(
                value.typed_bytes(0..8),
                Err(RepresentationError::Uninitialized(_))
            ));
            let mut output = [0; 5];
            value.copy_foreign_lanes(2..7, &mut output).unwrap();
            assert_eq!(output, [0, 0, 2, 2, 2]);
            assert!(value.initialize_typed_bytes(0..8).is_err());
            assert!(value.initialized_bytes(4..8).is_err());
            drop(value.write_initialized(3..4, &[1]).unwrap());
            assert_eq!(value.typed_bytes(0..8).unwrap(), &[1, 1, 1, 1, 2, 2, 2, 2]);
            assert!(value.initialized_bytes(0..8).is_err());
            assert!(value.initialize_typed_bytes(0..8).unwrap());
            assert!(!value.initialize_typed_bytes(0..8).unwrap());
        }
        assert!(!value.has_foreign_origin(0..4).unwrap());
        assert!(value.is_foreign_origin(4..8).unwrap());
        assert!(matches!(
            value.reference(0..8).unwrap(),
            ReferenceObservation::Incomplete
        ));
    }

    #[test]
    fn foreign_origin_does_not_prove_initialization() {
        let mut value = Representation::<()>::foreign_opaque(&[
            MaybeUninit::new(0x63),
            MaybeUninit::uninit(),
            MaybeUninit::new(0xA7),
        ])
        .unwrap();
        assert!(value.is_foreign_origin(0..3).unwrap());
        assert!(value.initialized_bytes(0..1).is_err());
        // SAFETY: these two lanes were explicitly initialized in the producer.
        // The intervening unknown lane is deliberately excluded.
        unsafe {
            value.mark_foreign_initialized(0..1).unwrap();
            value.mark_foreign_initialized(2..3).unwrap();
        }
        let mut copied = value.project(0..3).unwrap();
        assert_eq!(copied.initialized_bytes(0..1).unwrap(), &[0x63]);
        assert_eq!(copied.initialized_bytes(2..3).unwrap(), &[0xA7]);
        assert!(copied.initialized_bytes(1..2).is_err());
        // memmove over the source preserves the unknown lane's position.
        drop(copied.copy_within(0..2, 1..3).unwrap());
        assert_eq!(copied.initialized_bytes(1..2).unwrap(), &[0x63]);
        assert!(copied.initialized_bytes(2..3).is_err());
        assert!(copied.is_foreign_origin(0..3).unwrap());
    }

    #[test]
    fn plain_zeros_are_readable_but_pending_global_zeros_are_not() {
        let plain = Representation::<()>::zeroed(9).unwrap();
        assert_eq!(plain.plain_bytes(0..9).unwrap(), Some([0; 9].as_slice()));
        let pending = Representation::<()>::zeroed_uninitialized(9).unwrap();
        assert!(matches!(
            pending.initialized_bytes(0..9),
            Err(RepresentationError::Uninitialized(_))
        ));
        assert!(Representation::<()>::zeroed(0).unwrap().is_empty());
        assert!(matches!(
            Representation::<()>::zeroed(usize::MAX),
            Err(RepresentationError::Range)
        ));
    }

    #[test]
    fn unknown_lanes_transfer_but_checked_observation_rejects_them() {
        let mut source = Representation::<()>::uninitialized(16).unwrap();
        drop(source.write_initialized(0..1, &[7]).unwrap());
        drop(
            source
                .write_initialized(8..16, &41u64.to_le_bytes())
                .unwrap(),
        );
        let mut copied = source.project(0..16).unwrap();
        assert_eq!(copied.initialized_bytes(0..1).unwrap(), &[7]);
        assert!(
            matches!(copied.initialized_bytes(1..8), Err(RepresentationError::Uninitialized(range)) if range == (1..8))
        );
        drop(copied.copy_within(0..9, 7..16).unwrap());
        assert_eq!(copied.initialized_bytes(7..8).unwrap(), &[7]);
        assert!(matches!(
            copied.initialized_bytes(8..15),
            Err(RepresentationError::Uninitialized(_))
        ));
        assert_eq!(
            source.initialized_bytes(8..16).unwrap(),
            &41u64.to_le_bytes()
        );
    }

    #[test]
    fn copying_initialized_bytes_leaves_unknown_output_lanes_untouched() {
        let mut value = Representation::<()>::uninitialized(8).unwrap();
        drop(value.write_initialized(1..3, &[0x11, 0x22]).unwrap());
        drop(value.write_initialized(5..7, &[0x44, 0x55]).unwrap());
        let mut output = [0xAA; 8];

        value.copy_initialized_bytes(0..8, &mut output).unwrap();

        assert_eq!(output, [0xAA, 0x11, 0x22, 0xAA, 0xAA, 0x44, 0x55, 0xAA]);
        assert!(matches!(
            value.copy_initialized_bytes(0..8, &mut output[..7]),
            Err(RepresentationError::Length)
        ));
    }

    #[test]
    fn overlay_preserves_unwritten_lanes_and_reference_interpretations() {
        let mut base = Representation::initialized(&[1; 16]).unwrap();
        drop(
            base.write_reference(8..16, &3u64.to_le_bytes(), "base")
                .unwrap(),
        );
        let mut overlay = Representation::uninitialized(16).unwrap();
        drop(
            overlay
                .write_reference(0..8, &9u64.to_le_bytes(), "overlay")
                .unwrap(),
        );

        base.overlay_initialized(&overlay).unwrap();

        assert_eq!(base.initialized_bytes(0..8).unwrap(), &9u64.to_le_bytes());
        assert!(matches!(
            base.reference(0..8).unwrap(),
            ReferenceObservation::Complete(&"overlay")
        ));
        assert!(matches!(
            base.reference(8..16).unwrap(),
            ReferenceObservation::Complete(&"base")
        ));
    }

    #[test]
    fn split_reference_transport_rejoins_only_one_coherent_donor() {
        let mut donor = Representation::uninitialized(8).unwrap();
        drop(
            donor
                .write_reference(0..8, &123u64.to_le_bytes(), "first")
                .unwrap(),
        );
        let mut receiver = Representation::uninitialized(8).unwrap();
        drop(receiver.replace(0..4, &donor, 0..4).unwrap());
        assert!(matches!(
            receiver.reference(0..8).unwrap(),
            ReferenceObservation::Incomplete
        ));
        drop(receiver.replace(4..8, &donor, 4..8).unwrap());
        assert!(matches!(
            receiver.reference(0..8).unwrap(),
            ReferenceObservation::Complete(&"first")
        ));
        let mut other = Representation::uninitialized(8).unwrap();
        drop(
            other
                .write_reference(0..8, &123u64.to_le_bytes(), "other")
                .unwrap(),
        );
        drop(receiver.replace(4..8, &other, 4..8).unwrap());
        assert!(matches!(
            receiver.reference(0..8).unwrap(),
            ReferenceObservation::Mixed
        ));
    }

    #[test]
    fn cyclic_moves_stage_all_values_and_reference_lanes_before_writing() {
        let mut value = Representation::uninitialized(24).unwrap();
        drop(
            value
                .write_reference(0..8, &11u64.to_le_bytes(), "first")
                .unwrap(),
        );
        drop(
            value
                .write_reference(8..16, &22u64.to_le_bytes(), "second")
                .unwrap(),
        );
        drop(
            value
                .write_reference(16..24, &33u64.to_le_bytes(), "third")
                .unwrap(),
        );
        drop(
            value
                .parallel_move(&[(0..8, 8..16), (8..16, 16..24), (16..24, 0..8)])
                .unwrap(),
        );
        for (range, number, meaning) in [
            (0..8, 33u64, "third"),
            (8..16, 11, "first"),
            (16..24, 22, "second"),
        ] {
            assert_eq!(
                value.initialized_bytes(range.clone()).unwrap(),
                &number.to_le_bytes()
            );
            let ReferenceObservation::Complete(actual) = value.reference(range).unwrap() else {
                panic!("cyclic move lost its donor interpretation");
            };
            assert_eq!(*actual, meaning);
        }
    }

    #[test]
    fn replacement_and_parallel_move_commit_bytes_and_references_together() {
        let mut value = Representation::uninitialized(24).unwrap();
        drop(
            value
                .write_reference(0..8, &1_u64.to_le_bytes(), "old")
                .unwrap(),
        );
        let mut replacement = Representation::uninitialized(8).unwrap();
        drop(
            replacement
                .write_reference(0..8, &9_u64.to_le_bytes(), "reply")
                .unwrap(),
        );

        let retired = value
            .replace_and_parallel_move(&[(8..16, &replacement)], &[(8..16, 16..24)])
            .unwrap();
        drop(retired);
        for range in [8..16, 16..24] {
            assert_eq!(
                value.initialized_bytes(range.clone()).unwrap(),
                &9_u64.to_le_bytes()
            );
            assert!(matches!(
                value.reference(range).unwrap(),
                ReferenceObservation::Complete(&"reply")
            ));
        }
        assert!(matches!(
            value.reference(0..8).unwrap(),
            ReferenceObservation::Complete(&"old")
        ));
    }

    #[test]
    fn refused_replacement_and_parallel_move_preserves_original_representation() {
        let mut value = Representation::uninitialized(16).unwrap();
        drop(
            value
                .write_reference(0..8, &1_u64.to_le_bytes(), "original")
                .unwrap(),
        );
        let replacement = Representation::initialized(&[2; 8]).unwrap();
        let Err(error) =
            value.replace_and_parallel_move(&[(0..8, &replacement)], &[(0..8, 12..20)])
        else {
            panic!("an out-of-range move must refuse before commit");
        };
        assert!(matches!(error, RepresentationError::Range));
        assert_eq!(value.initialized_bytes(0..8).unwrap(), &1_u64.to_le_bytes());
        assert!(matches!(
            value.reference(0..8).unwrap(),
            ReferenceObservation::Complete(&"original")
        ));
        assert!(matches!(
            value.initialized_bytes(8..16),
            Err(RepresentationError::Uninitialized(_))
        ));
    }

    #[test]
    fn parallel_move_rejects_overlapping_destinations_before_mutation() {
        let mut value = Representation::<()>::initialized(&[
            1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16,
        ])
        .unwrap();

        assert!(matches!(
            value.parallel_move(&[(0..8, 4..12), (8..16, 8..16)]),
            Err(RepresentationError::OverlappingDestinations)
        ));
        assert_eq!(value.initialized_bytes(0..16).unwrap(), &[
            1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16
        ]);
    }

    #[test]
    fn refused_reference_write_preserves_interpretation_and_destination() {
        let mut value = Representation::<Box<str>>::initialized(&[7]).unwrap();
        let interpretation: Box<str> = "original".into();
        let address = interpretation.as_ptr();
        let Err(refused) = value.write_reference(0..2, &[1, 2], interpretation) else {
            panic!("out-of-range reference write must refuse");
        };
        assert!(matches!(refused.error, RepresentationError::Range));
        assert_eq!(refused.interpretation.as_ptr(), address);
        assert_eq!(value.initialized_bytes(0..1).unwrap(), &[7]);
        assert!(matches!(
            value.reference(0..1).unwrap(),
            ReferenceObservation::Absent
        ));
    }

    #[test]
    fn initialized_range_edits_do_not_replace_unaffected_runs() {
        let mut facts = StorageRepresentation::<()>::uninitialized();
        let arena = crate::Arena::reserve(4096).unwrap();
        let span = arena.commit(0, 128).unwrap();
        // SAFETY: this test exclusively owns the live span and its facts;
        // each range is within the span.
        unsafe {
            drop(facts.fill_initialized(&span, 0..8, 1).unwrap());
            drop(facts.fill_initialized(&span, 64..72, 2).unwrap());
            drop(facts.fill_unknown(&span, 16..24, 0).unwrap());
        }
        facts.check_initialized(0..8, 128).unwrap();
        facts.check_initialized(64..72, 128).unwrap();
        assert!(matches!(
            facts.check_initialized(16..24, 128),
            Err(RepresentationError::Uninitialized(_))
        ));
    }

    #[test]
    fn copy_and_forget_moves_references_and_expires_the_source() {
        let arena = crate::Arena::reserve(4096).unwrap();
        let storage = arena.commit(0, 128).unwrap();
        let mut facts = StorageRepresentation::<Box<str>>::uninitialized();

        let untouched_owner: Box<str> = "untouched owner".into();
        let untouched_owner_address = untouched_owner.as_ptr();
        let untouched_pointer = 0x1357_9BDF_2468_ACE0u64.to_le_bytes();
        let mut untouched_value = Representation::uninitialized(8).unwrap();
        drop(
            untouched_value
                .write_reference(0..8, &untouched_pointer, untouched_owner)
                .unwrap(),
        );
        // SAFETY: the exclusively owned live range fits the storage and the
        // facts describe that same storage.
        drop(unsafe { facts.write_repr(&storage, 8..16, &untouched_value) }.unwrap());

        let source_owner: Box<str> = "source owner".into();
        let source_owner_address = source_owner.as_ptr();
        let source_pointer = 0x1122_3344_5566_7788u64.to_le_bytes();
        let source_tail = [0xA5; 8];
        let mut source_value = Representation::uninitialized(16).unwrap();
        drop(
            source_value
                .write_reference(0..8, &source_pointer, source_owner)
                .unwrap(),
        );
        drop(source_value.write_initialized(8..16, &source_tail).unwrap());
        // SAFETY: this bounded source range belongs to the exclusively held storage.
        drop(unsafe { facts.write_repr(&storage, 16..32, &source_value) }.unwrap());

        let destination_owner: Box<str> = "destination owner".into();
        let destination_pointer = 0x8877_6655_4433_2211u64.to_le_bytes();
        let destination_tail = [0x5B; 8];
        let mut destination_value = Representation::uninitialized(16).unwrap();
        drop(
            destination_value
                .write_reference(0..8, &destination_pointer, destination_owner)
                .unwrap(),
        );
        drop(
            destination_value
                .write_initialized(8..16, &destination_tail)
                .unwrap(),
        );
        // SAFETY: this bounded destination belongs to the exclusively held storage.
        drop(unsafe { facts.write_repr(&storage, 64..80, &destination_value) }.unwrap());

        // SAFETY: source and destination are disjoint live ranges in the
        // exclusively held storage, and facts correspond to that storage.
        let retired = unsafe { facts.copy_and_forget(&storage, 16..32, 64..80, 16..32) }.unwrap();
        assert!(
            !retired.is_empty(),
            "old source and destination handles retire"
        );

        // SAFETY: the live destination and its facts remain exclusively held.
        let moved = unsafe { facts.load_repr(&storage, 64..80) }.unwrap();
        assert_eq!(
            moved.initialized_bytes(0..16).unwrap(),
            &[&source_pointer[..], &source_tail[..]].concat()
        );
        let ReferenceObservation::Complete(owner) = moved.reference(0..8).unwrap() else {
            panic!("the destination must receive the source reference fragment");
        };
        assert_eq!(owner.as_ptr(), source_owner_address);
        // SAFETY: the live disjoint range and its facts remain exclusively held.
        let untouched_after_move = unsafe { facts.load_repr(&storage, 8..16) }.unwrap();
        let ReferenceObservation::Complete(owner) = untouched_after_move.reference(0..8).unwrap()
        else {
            panic!("the combined edit must preserve facts outside both ranges");
        };
        assert_eq!(owner.as_ptr(), untouched_owner_address);

        // SAFETY: the range remains mapped and exclusive; load_repr preserves
        // its unknown-lane facts instead of reading them as initialized bytes.
        let expired = unsafe { facts.load_repr(&storage, 16..32) }.unwrap();
        assert!(matches!(
            expired.initialized_bytes(0..16),
            Err(RepresentationError::Uninitialized(_))
        ));
        assert!(matches!(
            expired.reference(0..8).unwrap(),
            ReferenceObservation::Absent
        ));
        drop(retired);
    }

    #[test]
    fn copy_and_forget_rejects_invalid_geometry_before_touching_storage() {
        let arena = crate::Arena::reserve(4096).unwrap();
        let storage = arena.commit(0, 64).unwrap();
        let mut facts = StorageRepresentation::<()>::uninitialized();
        // SAFETY: the live storage and its facts are exclusive to this test.
        unsafe {
            drop(facts.fill_initialized(&storage, 0..8, 0x52).unwrap());
        }

        assert!(matches!(
            // SAFETY: storage is live and exclusive; invalid lengths are
            // rejected before any memory operation.
            unsafe { facts.copy_and_forget(&storage, 16..24, 32..39, 16..24) },
            Err(RepresentationError::Length)
        ));
        assert!(matches!(
            // SAFETY: storage is live and exclusive; invalid geometry is
            // rejected before any memory operation.
            unsafe { facts.copy_and_forget(&storage, 16..24, 32..40, 20..24) },
            Err(RepresentationError::Range)
        ));
        assert!(matches!(
            // SAFETY: storage is live and exclusive; overlapping geometry is
            // rejected before any memory operation.
            unsafe { facts.copy_and_forget(&storage, 16..24, 20..28, 16..24) },
            Err(RepresentationError::Range)
        ));
        assert!(matches!(
            // SAFETY: storage is live and exclusive; the out-of-range request
            // is rejected before any memory operation.
            unsafe { facts.copy_and_forget(&storage, 56..65, 24..33, 56..65) },
            Err(RepresentationError::Range)
        ));

        // SAFETY: this live range and its facts are still exclusive to the test.
        let preserved = unsafe { facts.load_repr(&storage, 0..8) }.unwrap();
        assert_eq!(preserved.initialized_bytes(0..8).unwrap(), &[0x52; 8]);
        assert!(matches!(
            facts.check_initialized(8..16, 64),
            Err(RepresentationError::Uninitialized(_))
        ));
    }

    #[test]
    fn copy_and_forget_preserves_facts_between_disjoint_source_and_destination() {
        let arena = crate::Arena::reserve(4096).unwrap();
        let storage = arena.commit(0, 128).unwrap();
        let mut facts = StorageRepresentation::<Box<str>>::uninitialized();

        let first_owner: Box<str> = "first source".into();
        let second_owner: Box<str> = "second source".into();
        let mut source = Representation::uninitialized(8).unwrap();
        drop(
            source
                .write_reference(0..2, &[0x11, 0x12], first_owner)
                .unwrap(),
        );
        drop(
            source
                .write_reference(6..8, &[0x17, 0x18], second_owner)
                .unwrap(),
        );
        // SAFETY: the live source range and its facts are exclusively held.
        drop(unsafe { facts.write_repr(&storage, 0..8, &source) }.unwrap());

        let middle_owner: Box<str> = "middle fact".into();
        let middle_owner_address = middle_owner.as_ptr();
        let mut middle = Representation::uninitialized(8).unwrap();
        drop(
            middle
                .write_reference(0..8, &[0x3C; 8], middle_owner)
                .unwrap(),
        );
        // SAFETY: the live middle range and its facts are exclusively held.
        drop(unsafe { facts.write_repr(&storage, 32..40, &middle) }.unwrap());

        let old_destination: Box<str> = "old destination".into();
        let mut destination = Representation::uninitialized(8).unwrap();
        drop(
            destination
                .write_reference(0..8, &[0x91; 8], old_destination)
                .unwrap(),
        );
        // SAFETY: the live destination range and its facts are exclusively held.
        drop(unsafe { facts.write_repr(&storage, 96..104, &destination) }.unwrap());

        // SAFETY: source and destination are disjoint bounded ranges of the
        // exclusively held storage and the facts belong to that storage.
        let retired = unsafe { facts.copy_and_forget(&storage, 0..8, 96..104, 0..16) }.unwrap();
        assert!(!retired.is_empty());

        // SAFETY: the live destination and its facts remain exclusively held.
        let moved = unsafe { facts.load_repr(&storage, 96..104) }.unwrap();
        assert_eq!(moved.initialized_bytes(0..2).unwrap(), &[0x11, 0x12]);
        assert!(matches!(
            moved.initialized_bytes(2..6),
            Err(RepresentationError::Uninitialized(_))
        ));
        assert_eq!(moved.initialized_bytes(6..8).unwrap(), &[0x17, 0x18]);
        assert!(matches!(
            moved.reference(0..8).unwrap(),
            ReferenceObservation::Mixed
        ));

        // SAFETY: the disjoint live range and its facts remain exclusively held.
        let middle_after = unsafe { facts.load_repr(&storage, 32..40) }.unwrap();
        assert_eq!(middle_after.initialized_bytes(0..8).unwrap(), &[0x3C; 8]);
        let ReferenceObservation::Complete(owner) = middle_after.reference(0..8).unwrap() else {
            panic!("the disjoint middle fact must remain unchanged");
        };
        assert_eq!(owner.as_ptr(), middle_owner_address);

        // SAFETY: the range stays mapped and exclusive; unknown lanes remain
        // represented as such rather than being read as initialized bytes.
        let expired = unsafe { facts.load_repr(&storage, 0..16) }.unwrap();
        assert!(matches!(
            expired.initialized_bytes(0..8),
            Err(RepresentationError::Uninitialized(_))
        ));
        assert!(matches!(
            expired.reference(0..8).unwrap(),
            ReferenceObservation::Absent
        ));
        drop(retired);
    }

    #[test]
    fn reference_construction_retains_the_original_issued_owner() {
        let owner: Box<str> = "producer-owned storage".into();
        let identity = owner.as_ptr();
        let value = Representation::from_reference(0x1234_5678_u64.to_le_bytes(), owner);
        assert_eq!(
            value.initialized_bytes(0..8).unwrap(),
            &0x1234_5678_u64.to_le_bytes()
        );
        let ReferenceObservation::Complete(actual) = value.reference(0..8).unwrap() else {
            panic!("the prepared result must carry its issuer");
        };
        assert_eq!(actual.as_ptr(), identity);
    }

    #[test]
    fn attached_interpretations_do_not_initialize_opaque_lanes() {
        let mut value =
            Representation::<&str>::opaque(&[MaybeUninit::new(0x31), MaybeUninit::uninit()])
                .unwrap();
        drop(value.attach_interpretation(0..1, "issued").unwrap());
        let interpretations = value.interpretations(0..2).unwrap().collect::<Vec<_>>();
        assert_eq!(interpretations.len(), 1);
        assert_eq!(
            (*interpretations[0].0, interpretations[0].1.clone()),
            ("issued", 0..1)
        );
        assert!(matches!(
            value.initialized_bytes(0..1),
            Err(RepresentationError::Uninitialized(range)) if range == (0..1)
        ));
        // SAFETY: only lane zero was initialized by the opaque producer.
        unsafe { value.mark_foreign_initialized(0..1).unwrap() };
        assert!(matches!(
            value.reference(0..1).unwrap(),
            ReferenceObservation::Complete(&"issued")
        ));
        assert!(value.initialized_bytes(1..2).is_err());
        let Err(refused) = value.attach_interpretation(2..3, "retry") else {
            panic!("an out-of-range interpretation must be refused");
        };
        assert!(matches!(refused.error, RepresentationError::Range));
        assert_eq!(refused.interpretation, "retry");
    }

    #[test]
    fn shrinking_a_representation_expires_only_removed_lanes_and_fragments() {
        let mut value = Representation::uninitialized(16).unwrap();
        drop(
            value
                .write_reference(0..8, &19_u64.to_le_bytes(), "retained")
                .unwrap(),
        );
        drop(
            value
                .write_reference(8..16, &73_u64.to_le_bytes(), "removed")
                .unwrap(),
        );
        let retired = value.resize_uninitialized(8).unwrap();
        assert!(!retired.is_empty());
        drop(retired);
        drop(value.resize_uninitialized(16).unwrap());
        let ReferenceObservation::Complete(actual) = value.reference(0..8).unwrap() else {
            panic!("shrinking must retain the original prefix");
        };
        assert_eq!(*actual, "retained");
        assert!(matches!(
            value.reference(8..16).unwrap(),
            ReferenceObservation::Absent
        ));
        assert!(matches!(
            value.initialized_bytes(8..16),
            Err(RepresentationError::Uninitialized(_))
        ));
    }
}
mod initialized;
mod moves;
mod runs;
